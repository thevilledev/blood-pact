package gopact

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"sort"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/thevilledev/blood-pact/interop/go/kvsm"
)

// Config is the settings of a node: those of pact.runtime's Config and
// pactd's command line, with the same defaults.
type Config struct {
	Cluster        uint64
	ID             uint64
	TickMs         uint64
	ElectionTicks  uint64
	HeartbeatTicks uint64
	PreVote        bool
	CheckQuorum    bool
	SnapshotEvery  uint64
	KeepEntries    uint64
	Limits         kvsm.Limits
	// Members of a new cluster (Start New), or peers to answer to until the
	// log has told the real list (Start Join). Empty: a restart.
	First []kvsm.Member
	Join  []kvsm.Member
	// Log receives the node's log lines; nil drops them.
	Log *Log
}

const (
	maxBatch            = 1024
	maxAppendBytes      = 1_048_576
	maxInflight         = 256
	maxUncommittedBytes = 67_108_864
	maxMembers          = 12
	lingerTicks         = 10
	readRetryTicks      = 5
	maxTicksPerTurn     = 2
	maxGuests           = 4
	callQueue           = 4096
)

// Refusal says why a request was refused before it was started.
type Refusal int

const (
	Overloaded Refusal = iota
	Busy
	Removed
	InvalidRequest
	TooLargeRequest
	ChangeRefused
	LearnerNotReady
)

// AnswerKind is the kind of an Answer.
type AnswerKind int

const (
	// Applied: the entry was applied; Result is the state machine's answer.
	Applied AnswerKind = iota
	// Read: Result is what the query returned, Index the read index.
	Read
	NotLeader
	// Lost: another entry was applied at the proposal's index.
	Lost
	// Unknown: the proposal left this node's log, or a snapshot covered
	// it, or the node stopped: it may or may not have been applied.
	Unknown
	TimedOut
	ShuttingDown
	Refused
	StatusAnswer
	Done
)

// Answer is what a request is answered with.
type Answer struct {
	Kind    AnswerKind
	Index   uint64
	Term    uint64
	Result  []byte
	Value   any
	Leader  uint64
	Address string
	Why     Refusal
	Status  *Status
}

// ChangeKind is the kind of a membership change.
type ChangeKind int

const (
	AddLearner ChangeKind = iota
	Promote
	Remove
)

// RequestKind is the kind of a Request.
type RequestKind int

const (
	Propose RequestKind = iota
	Change
	// ReadQuery is a linearizable read: Query runs against the store once
	// the node has applied up to a read index.
	ReadQuery
	// Peek runs Query against the state as it is here.
	Peek
	LocalRead
	Transfer
	GetStatus
	TakeSnapshot
)

// Request is what the API asks of the node's loop.
type Request struct {
	Kind    RequestKind
	Data    []byte
	Change  ChangeKind
	ID      uint64
	Address string
	Query   func(*kvsm.Store) any
}

type call struct {
	req      Request
	deadline time.Time
	reply    chan Answer
}

type waitKind int

const (
	waitProposal waitKind = iota
	waitRead
	waitTransfer
)

type waiter struct {
	kind     waitKind
	deadline time.Time
	reply    chan Answer
	// Proposal: the place in the log, once known.
	placed      bool
	index, term uint64
	change      bool
	// Read: its number, the tick it last asked at, the read index.
	seq       uint64
	asked     uint64
	hasIndex  bool
	readIndex uint64
	query     func(*kvsm.Store) any
	// Transfer.
	to   uint64
	done bool
}

// Progress is a leader's view of one member.
type Progress struct {
	ID      uint64
	Matched uint64
	Learner bool
	Active  bool
}

// Status is a node as its loop sees it.
type Status struct {
	Role          string
	IsLeader      bool
	Leader        uint64
	LeaderAddress string
	Term          uint64
	Commit        uint64
	Applied       uint64
	Snapshot      uint64
	First         uint64
	Last          uint64
	Removed       bool
	Boots         uint64
	Waiting       uint64
	Voters        []uint64
	Learners      []uint64
	Progress      []Progress
	Members       []kvsm.Member
	Peers         []kvsm.Member
	Writes        uint64
	Snapshots     uint64
	Installs      uint64
	TicksSkipped  uint64
}

// Node is one node's event loop state. Only the loop's goroutine touches
// raft, the log and the state machine.
type Node struct {
	cfg   Config
	rn    *raft.RawNode
	disk  *Disk
	sm    *kvsm.Machine
	tr    *Transport
	log   *Log
	boots uint64

	applied     uint64
	appliedTerm uint64
	snapIndex   uint64
	conf        *pb.ConfState

	calls   chan *call
	stop    chan struct{}
	stopped chan struct{}
	failed  error

	ticks    uint64
	nextTick time.Time
	waiting  []*waiter
	// Proposals made in this turn, in order: the next Ready's entries end
	// with them.
	fresh []*waiter
	// Proposals by their place in the log.
	pending map[uint64][]*waiter
	reads   []raft.ReadState
	readSeq uint64
	outbox  []*pb.Message
	changed bool

	peers      []kvsm.Member
	seeds      []kvsm.Member
	guests     []kvsm.Member
	leaving    map[uint64]uint64
	resync     bool
	advertised string
	removed    bool

	writes, snapshots, installs, ticksSkipped uint64
	role                                      raft.StateType
	lead, term                                uint64
}

func sortedMembers(ms []kvsm.Member) []kvsm.Member {
	out := append([]kvsm.Member{}, ms...)
	sort.SliceStable(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func checkMembers(ms []kvsm.Member) error {
	for i, m := range ms {
		if m.ID == 0 || raft.IsLocalMsgTarget(m.ID) {
			return errors.New("a member has a zero or reserved id")
		}
		if !ValidAddress(m.Address) {
			return fmt.Errorf("'%s' is not host:port", m.Address)
		}
		if i > 0 && ms[i-1].ID == m.ID {
			return fmt.Errorf("id %d is named twice", m.ID)
		}
	}
	return nil
}

// ConfigError is settings or a member list that make no sense.
type ConfigError struct{ What string }

func (e *ConfigError) Error() string { return e.What }

// ErrNoData is a restart on a directory that holds no node.
var ErrNoData = errors.New("the data directory holds no node")

// Open opens the node in dir and makes its loop. Nothing runs yet.
func Open(dir string, cfg Config, tr *Transport) (*Node, error) {
	if cfg.ID == 0 || raft.IsLocalMsgTarget(cfg.ID) {
		return nil, &ConfigError{"id must be nonzero and unreserved"}
	}
	if cfg.TickMs == 0 {
		return nil, &ConfigError{"tick_ms must not be zero"}
	}
	if cfg.HeartbeatTicks == 0 || cfg.ElectionTicks <= cfg.HeartbeatTicks {
		return nil, &ConfigError{"election_ticks must be greater than heartbeat_ticks, and neither zero"}
	}
	first := sortedMembers(cfg.First)
	seeds := first
	if len(first) == 0 {
		seeds = sortedMembers(cfg.Join)
	}
	if err := checkMembers(seeds); err != nil {
		return nil, &ConfigError{"start: " + err.Error()}
	}
	if len(first) > 0 {
		if len(first) > maxMembers {
			return nil, &ConfigError{"more first members than max_members"}
		}
		me := false
		for _, m := range first {
			me = me || m.ID == cfg.ID
		}
		if !me {
			return nil, &ConfigError{"this node is not among the first members"}
		}
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	who, there, err := ReadIdentity(dir)
	if err != nil {
		return nil, err
	}
	boots := uint64(1)
	if there {
		if who.Cluster != cfg.Cluster || who.ID != cfg.ID {
			return nil, fmt.Errorf("%w: it is node %d of cluster %d", ErrWrongIdentity, who.ID, who.Cluster)
		}
		boots = who.Boots + 1
	} else {
		if len(first) == 0 && len(cfg.Join) == 0 {
			return nil, ErrNoData
		}
		if err := writeIdentity(dir, Identity{Cluster: cfg.Cluster, ID: cfg.ID, Boots: 0}); err != nil {
			return nil, err
		}
	}
	disk, snap, err := OpenDisk(dir)
	if err != nil {
		return nil, err
	}
	n := &Node{
		cfg: cfg, disk: disk, sm: kvsm.NewMachine(cfg.Limits), tr: tr, log: cfg.Log, boots: boots,
		conf:  &pb.ConfState{},
		calls: make(chan *call, callQueue), stop: make(chan struct{}), stopped: make(chan struct{}),
		pending: map[uint64][]*waiter{}, leaving: map[uint64]uint64{}, seeds: seeds, resync: true,
	}
	if snap != nil {
		md := snap.GetMetadata()
		if !n.sm.Restore(md.GetIndex(), md.GetTerm(), snap.GetData()) {
			disk.Close()
			return nil, errors.New("the stored snapshot does not restore")
		}
		n.applied, n.appliedTerm, n.snapIndex = md.GetIndex(), md.GetTerm(), md.GetIndex()
		if md.GetConfState() != nil {
			n.conf = md.GetConfState()
		}
	}
	last, _ := disk.Mem.LastIndex()
	hard, _, _ := disk.Mem.InitialState()
	empty := last == 0 && raft.IsEmptyHardState(hard)
	n.rn, err = raft.NewRawNode(&raft.Config{
		ID:                        cfg.ID,
		ElectionTick:              int(cfg.ElectionTicks),
		HeartbeatTick:             int(cfg.HeartbeatTicks),
		Storage:                   disk.Mem,
		Applied:                   n.applied,
		MaxSizePerMsg:             maxAppendBytes,
		MaxInflightMsgs:           maxInflight,
		MaxUncommittedEntriesSize: maxUncommittedBytes,
		CheckQuorum:               cfg.CheckQuorum,
		PreVote:                   cfg.PreVote,
		// A follower answers "not leader"; it does not pass a proposal on
		// and leave its caller without an answer.
		DisableProposalForwarding: true,
		// A leader that applies its own removal steps down at once.
		StepDownOnRemoval: true,
		Logger:            raftLogger{n.log},
	})
	if err != nil {
		disk.Close()
		return nil, &ConfigError{err.Error()}
	}
	if empty && len(first) > 0 {
		// As pactd does, and etcd's StartNode: one committed
		// ConfChangeAddNode entry per first member at term 1, each with the
		// member's address as its context.
		peers := make([]raft.Peer, len(first))
		for i, m := range first {
			peers[i] = raft.Peer{ID: m.ID, Context: kvsm.EncodeContext([]kvsm.Member{m})}
		}
		if err := n.rn.Bootstrap(peers); err != nil {
			disk.Close()
			return nil, &ConfigError{err.Error()}
		}
	}
	// The store is open: this start counts.
	if err := writeIdentity(dir, Identity{Cluster: cfg.Cluster, ID: cfg.ID, Boots: boots}); err != nil {
		disk.Close()
		return nil, err
	}
	// What the log already holds as committed is applied before anything
	// else happens: the node starts with the configuration it had.
	if err := n.advanceReady(); err != nil {
		disk.Close()
		return nil, err
	}
	n.syncPeers()
	n.send()
	st := n.rn.BasicStatus()
	n.role, n.lead, n.term = st.RaftState, st.Lead, st.GetTerm()
	return n, nil
}

// Boots is how many times this node has been started on its directory.
func (n *Node) Boots() uint64 { return n.boots }

// Do hands the loop a request and waits for its answer, at most until the
// deadline (the loop answers TimedOut then; a little longer is waited for
// that answer).
func (n *Node) Do(req Request, deadline time.Time) Answer {
	c := &call{req: req, deadline: deadline, reply: make(chan Answer, 1)}
	select {
	case n.calls <- c:
	case <-n.stopped:
		return Answer{Kind: ShuttingDown}
	default:
		return Answer{Kind: Refused, Why: Overloaded}
	}
	timer := time.NewTimer(time.Until(deadline) + time.Second)
	defer timer.Stop()
	select {
	case a := <-c.reply:
		return a
	case <-n.stopped:
		select {
		case a := <-c.reply:
			return a
		default:
			return Answer{Kind: ShuttingDown}
		}
	case <-timer.C:
		return Answer{Kind: TimedOut}
	}
}

// Stop ends the loop: it answers what is unanswered and closes the log.
// It returns once that is done.
func (n *Node) Stop() {
	select {
	case <-n.stop:
	default:
		close(n.stop)
	}
	<-n.stopped
}

// Failed is why the loop ended by itself; nil after a Stop.
func (n *Node) Failed() error { return n.failed }

// Stopped is closed once the loop has ended.
func (n *Node) Stopped() <-chan struct{} { return n.stopped }

func answer(w *waiter, a Answer) {
	if w.done {
		return
	}
	w.done = true
	w.reply <- a
}

func (n *Node) isLeader() bool { return n.rn.BasicStatus().RaftState == raft.StateLeader }
func (n *Node) leader() uint64 { return n.rn.BasicStatus().Lead }

// outside says whether this node is outside the configuration it holds: it
// applied its own removal, or it has not been added yet.
func (n *Node) outside() bool { return !kvsm.ConfNames(n.conf, n.cfg.ID) }

func (n *Node) notLeader() Answer {
	lead := n.leader()
	return Answer{Kind: NotLeader, Leader: lead, Address: n.sm.Book.Address(lead)}
}

// readCtx is the name of read request seq: this node, this life of it, the
// number.
func (n *Node) readCtx(seq uint64) []byte {
	ctx := binary.BigEndian.AppendUint64(nil, n.cfg.ID)
	ctx = binary.BigEndian.AppendUint64(ctx, n.boots)
	return binary.BigEndian.AppendUint64(ctx, seq)
}

func (n *Node) onEvent(ev Event) {
	switch ev.Kind {
	case Received:
		m := ev.Msg
		// The transport does not know who is a member. A node that was
		// removed, and has not heard of it, still stands for election with
		// ever higher terms: it gets no hearing.
		if n.sm.Book.WasRemoved(m.GetFrom()) {
			return
		}
		// What cannot have come from a peer is dropped.
		if raft.IsLocalMsg(m.GetType()) || raft.IsLocalMsgTarget(m.GetFrom()) || m.GetTo() != n.cfg.ID {
			return
		}
		// A node outside its own configuration answers no read requests:
		// see interop/go/findings, the singleton read of a removed leader.
		if m.GetType() == pb.MsgReadIndex && n.outside() {
			return
		}
		_ = n.rn.Step(m)
	case Unreachable:
		n.rn.ReportUnreachable(ev.ID)
	case SnapshotStatus:
		if ev.OK {
			n.rn.ReportSnapshot(ev.ID, raft.SnapshotFinish)
		} else {
			n.rn.ReportSnapshot(ev.ID, raft.SnapshotFailure)
		}
	case Introduced:
		n.meet(ev.ID, ev.Address)
	}
}

func hasAddress(ms []kvsm.Member, id uint64) bool {
	for _, m := range ms {
		if m.ID == id && m.Address != "" {
			return true
		}
	}
	return false
}

func memberIndex(ms []kvsm.Member, id uint64) int {
	for i, m := range ms {
		if m.ID == id {
			return i
		}
	}
	return -1
}

// meet: a node the transport has no entry for says that it is node id and
// listens at address. It is taken as a peer on its word until the book has
// an address for it (runtime.blood, Runtime.meet).
func (n *Node) meet(id uint64, address string) {
	book := &n.sm.Book
	if id == 0 || id == n.cfg.ID || !ValidAddress(address) || book.WasRemoved(id) {
		return
	}
	if hasAddress(book.Members, id) {
		return
	}
	gi := memberIndex(n.guests, id)
	if gi < 0 && memberIndex(n.peers, id) >= 0 {
		return
	}
	if gi >= 0 {
		if n.guests[gi].Address == address {
			return
		}
		n.guests[gi].Address = address
	} else {
		if len(n.guests) >= maxGuests {
			n.guests = n.guests[1:]
		}
		n.guests = append(n.guests, kvsm.Member{ID: id, Address: address})
	}
	n.resync = true
}

// desired is the peers the transport should know: every member with an
// address but this node; until the book names this node, the addresses
// given at start; and the guests.
func (n *Node) desired() []kvsm.Member {
	book := &n.sm.Book
	var out []kvsm.Member
	for _, m := range book.Members {
		if m.ID != n.cfg.ID && m.Address != "" {
			out = append(out, m)
		}
	}
	if !book.Contains(n.cfg.ID) && !book.WasRemoved(n.cfg.ID) {
		for _, s := range n.seeds {
			if s.ID != n.cfg.ID && memberIndex(out, s.ID) < 0 && !book.WasRemoved(s.ID) {
				out = append(out, s)
			}
		}
	}
	for _, g := range n.guests {
		if memberIndex(out, g.ID) < 0 && !book.WasRemoved(g.ID) {
			out = append(out, g)
		}
	}
	return out
}

func (n *Node) ownAddress() string {
	for _, m := range n.sm.Book.Members {
		if m.ID == n.cfg.ID && m.Address != "" {
			return m.Address
		}
	}
	for _, s := range n.seeds {
		if s.ID == n.cfg.ID {
			return s.Address
		}
	}
	return ""
}

// syncPeers brings the transport's peer table in step with the book: new
// peers are added and moved ones re-addressed now; dropped ones are
// forgotten lingerTicks later.
func (n *Node) syncPeers() {
	n.resync = false
	book := &n.sm.Book
	n.removed = book.WasRemoved(n.cfg.ID)
	if own := n.ownAddress(); own != "" && own != n.advertised {
		n.tr.Advertise(own)
		n.advertised = own
	}
	var guests []kvsm.Member
	for _, g := range n.guests {
		if !book.WasRemoved(g.ID) && !hasAddress(book.Members, g.ID) {
			guests = append(guests, g)
		}
	}
	n.guests = guests
	want := n.desired()
	for _, m := range want {
		if i := memberIndex(n.peers, m.ID); i < 0 {
			n.tr.AddPeer(m.ID, m.Address)
			n.peers = append(n.peers, m)
		} else if n.peers[i].Address != m.Address {
			n.tr.UpdatePeer(m.ID, m.Address)
			n.peers[i].Address = m.Address
		}
	}
	for id := range n.leaving {
		if memberIndex(want, id) >= 0 {
			delete(n.leaving, id)
		}
	}
	for _, p := range n.peers {
		if memberIndex(want, p.ID) >= 0 {
			continue
		}
		if _, noted := n.leaving[p.ID]; !noted {
			n.leaving[p.ID] = n.ticks + lingerTicks
		}
	}
}

// reap forgets the peers whose time to linger is over.
func (n *Node) reap() {
	for id, at := range n.leaving {
		if at > n.ticks {
			continue
		}
		n.tr.RemovePeer(id)
		delete(n.leaving, id)
		if i := memberIndex(n.peers, id); i >= 0 {
			n.peers = append(n.peers[:i], n.peers[i+1:]...)
		}
	}
}

func hasID(ids []uint64, id uint64) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

// buildChange is the configuration change a request asks for; ok is false
// if it is refused as invalid (runtime.blood, build_change).
func (n *Node) buildChange(r Request) (*pb.ConfChange, bool) {
	book := &n.sm.Book
	switch r.Change {
	case AddLearner:
		// Adding a voter as a learner would demote it.
		if r.ID == 0 || raft.IsLocalMsgTarget(r.ID) || book.WasRemoved(r.ID) || !ValidAddress(r.Address) || hasID(n.conf.GetVoters(), r.ID) {
			return nil, false
		}
		if !book.Contains(r.ID) && len(book.Members) >= maxMembers {
			return nil, false
		}
		return &pb.ConfChange{Type: pb.ConfChangeAddLearnerNode.Enum(), NodeId: proto.Uint64(r.ID), Context: kvsm.EncodeContext([]kvsm.Member{{ID: r.ID, Address: r.Address}})}, true
	case Promote:
		if !hasID(n.conf.GetLearners(), r.ID) {
			return nil, false
		}
		return &pb.ConfChange{Type: pb.ConfChangeAddNode.Enum(), NodeId: proto.Uint64(r.ID)}, true
	case Remove:
		if !book.Contains(r.ID) {
			return nil, false
		}
		return &pb.ConfChange{Type: pb.ConfChangeRemoveNode.Enum(), NodeId: proto.Uint64(r.ID)}, true
	}
	return nil, false
}

// onCall starts one request: answers it at once, or notes what it waits
// for (runtime.blood, on_call).
func (n *Node) onCall(c *call, now time.Time) {
	reply := func(a Answer) { c.reply <- a }
	refuse := func(why Refusal) { reply(Answer{Kind: Refused, Why: why}) }
	if !c.deadline.After(now) {
		reply(Answer{Kind: TimedOut})
		return
	}
	r := c.req
	switch r.Kind {
	case GetStatus:
		ans := Answer{Kind: StatusAnswer, Status: n.status()}
		if r.Query != nil {
			ans.Value = r.Query(n.sm.Store)
		}
		reply(ans)
	case TakeSnapshot:
		if err := n.snapshotNow(); err != nil {
			n.failed = err
			reply(Answer{Kind: ShuttingDown})
			return
		}
		reply(Answer{Kind: Done})
	case Propose, Change:
		switch {
		case n.removed:
			refuse(Removed)
			return
		case r.Kind == Propose && len(r.Data) == 0:
			refuse(InvalidRequest)
			return
		case r.Kind == Propose && uint64(len(r.Data)) > 2*n.cfg.Limits.MaxValueBytes+n.cfg.Limits.MaxKeyBytes+128:
			refuse(TooLargeRequest)
			return
		case !n.isLeader():
			reply(n.notLeader())
			return
		}
		var err error
		if r.Kind == Propose {
			err = n.rn.Propose(r.Data)
		} else {
			cc, ok := n.buildChange(r)
			if !ok {
				refuse(InvalidRequest)
				return
			}
			if r.Change == Promote {
				st := n.status()
				ready := false
				for _, p := range st.Progress {
					if p.ID == r.ID {
						ready = readyToPromote(p.Matched, st.Last, uint64(len(n.fresh)))
						break
					}
				}
				if !ready {
					refuse(LearnerNotReady)
					return
				}
			}
			err = n.rn.ProposeConfChange(cc)
		}
		if err != nil {
			// Not appended, and with forwarding off not sent anywhere either.
			if n.isLeader() {
				refuse(Busy)
			} else {
				reply(n.notLeader())
			}
			return
		}
		w := &waiter{kind: waitProposal, deadline: c.deadline, reply: c.reply, change: r.Kind == Change}
		n.fresh = append(n.fresh, w)
		n.waiting = append(n.waiting, w)
	case ReadQuery:
		switch {
		case n.removed:
			refuse(Removed)
		case n.leader() == 0 || n.outside():
			// No leader, or not a member yet: nobody to ask.
			reply(n.notLeader())
		default:
			n.readSeq++
			n.rn.ReadIndex(n.readCtx(n.readSeq))
			n.waiting = append(n.waiting, &waiter{kind: waitRead, deadline: c.deadline, reply: c.reply, seq: n.readSeq, asked: n.ticks, query: r.Query})
		}
	case Peek, LocalRead:
		if r.Kind == LocalRead && n.removed {
			refuse(Removed)
			return
		}
		// The state as it is here: no read index, no leader needed.
		reply(Answer{Kind: Read, Index: n.applied, Value: r.Query(n.sm.Store)})
	case Transfer:
		switch {
		case n.removed:
			refuse(Removed)
		case !n.isLeader():
			reply(n.notLeader())
		case r.ID == n.cfg.ID:
			reply(Answer{Kind: Done})
		case !hasID(n.conf.GetVoters(), r.ID):
			refuse(InvalidRequest)
		default:
			n.rn.TransferLeader(r.ID)
			n.waiting = append(n.waiting, &waiter{kind: waitTransfer, deadline: c.deadline, reply: c.reply, to: r.ID})
		}
	}
}

// retryReads asks again for the read index of every read that has waited
// readRetryTicks for one. The name of the request is the same, so
// whichever answer comes first serves.
func (n *Node) retryReads() {
	if len(n.waiting) == 0 || n.removed || n.outside() || n.leader() == 0 {
		return
	}
	for _, w := range n.waiting {
		if w.kind == waitRead && !w.done && !w.hasIndex && n.ticks >= w.asked+readRetryTicks {
			w.asked = n.ticks
			n.rn.ReadIndex(n.readCtx(w.seq))
		}
	}
}

// settle answers every waiting request whose outcome is known now.
func (n *Node) settle(now time.Time) {
	if len(n.waiting) == 0 {
		return
	}
	var lead uint64
	var leading bool
	looked := false
	kept := n.waiting[:0]
	for _, w := range n.waiting {
		if w.done {
			continue
		}
		switch w.kind {
		case waitRead:
			if w.hasIndex && w.readIndex <= n.applied {
				answer(w, Answer{Kind: Read, Index: w.readIndex, Value: w.query(n.sm.Store)})
			} else if n.removed {
				answer(w, Answer{Kind: Refused, Why: Removed})
			}
		case waitTransfer:
			if !looked {
				st := n.rn.BasicStatus()
				lead, leading, looked = st.Lead, st.RaftState == raft.StateLeader, true
			}
			if lead == w.to && !leading {
				answer(w, Answer{Kind: Done})
			} else if n.removed {
				answer(w, Answer{Kind: Refused, Why: Removed})
			}
		}
		if !w.done && !w.deadline.After(now) {
			answer(w, Answer{Kind: TimedOut})
		}
		if !w.done {
			kept = append(kept, w)
		}
	}
	for i := len(kept); i < len(n.waiting); i++ {
		n.waiting[i] = nil
	}
	n.waiting = kept
}

// place gives the proposals of this turn their place in the log: they are
// the last entries of the first Ready after them.
func (n *Node) place(entries []*pb.Entry) {
	fresh := n.fresh
	n.fresh = nil
	if len(entries) < len(fresh) {
		// Cannot happen; if it does, nothing is claimed about them.
		for _, w := range fresh {
			answer(w, Answer{Kind: Unknown})
		}
		return
	}
	tail := entries[len(entries)-len(fresh):]
	for i, w := range fresh {
		e := tail[i]
		if w.change && e.GetType() == pb.EntryNormal {
			// A change the leader refuses is replaced by an empty entry.
			answer(w, Answer{Kind: Refused, Why: ChangeRefused})
			continue
		}
		w.placed, w.index, w.term = true, e.GetIndex(), e.GetTerm()
		n.pending[w.index] = append(n.pending[w.index], w)
	}
}

// displaced: the log now ends at last. Proposals made here beyond it are no
// longer in the log, and nothing may ever be applied at their index to
// settle them: they are unknown.
func (n *Node) displaced(last uint64) {
	for index, ws := range n.pending {
		if index > last {
			for _, w := range ws {
				answer(w, Answer{Kind: Unknown})
			}
			delete(n.pending, index)
		}
	}
}

func (n *Node) applyEntry(e *pb.Entry) error {
	index, term := e.GetIndex(), e.GetTerm()
	if index != n.applied+1 {
		return fmt.Errorf("entry %d handed out after %d", index, n.applied)
	}
	var result []byte
	switch e.GetType() {
	case pb.EntryConfChange:
		cc := &pb.ConfChange{}
		if err := proto.Unmarshal(e.GetData(), cc); err != nil {
			return fmt.Errorf("the configuration change at %d does not decode", index)
		}
		n.conf = n.rn.ApplyConfChange(cc)
		n.sm.ConfChange(index, term, cc.GetContext(), n.conf)
		n.resync, n.changed = true, true
	case pb.EntryConfChangeV2:
		cc := &pb.ConfChangeV2{}
		if err := proto.Unmarshal(e.GetData(), cc); err != nil {
			return fmt.Errorf("the configuration change at %d does not decode", index)
		}
		n.conf = n.rn.ApplyConfChange(cc)
		n.sm.ConfChange(index, term, cc.GetContext(), n.conf)
		n.resync, n.changed = true, true
	default:
		if len(e.GetData()) == 0 {
			n.sm.Skip(index, term)
		} else {
			result = n.sm.Apply(index, term, e.GetData())
		}
	}
	n.applied, n.appliedTerm = index, term
	if ws := n.pending[index]; ws != nil {
		for _, w := range ws {
			if w.term == term {
				answer(w, Answer{Kind: Applied, Index: index, Term: term, Result: result})
			} else {
				answer(w, Answer{Kind: Lost})
			}
		}
		delete(n.pending, index)
	}
	return nil
}

// freshSnapshot is a MsgSnap as it leaves: the state machine as it is now,
// in place of the snapshot in the store, which may be older than the
// change that added the receiver (node.blood, fresh_snapshot; etcd's
// server does the same in createMergedSnapshotMessage).
func (n *Node) freshSnapshot(m *pb.Message) *pb.Message {
	if n.applied <= m.GetSnapshot().GetMetadata().GetIndex() {
		return m
	}
	out := proto.Clone(m).(*pb.Message)
	out.Snapshot = &pb.Snapshot{
		Data:     n.sm.Snapshot(),
		Metadata: &pb.SnapshotMetadata{ConfState: proto.Clone(n.conf).(*pb.ConfState), Index: proto.Uint64(n.applied), Term: proto.Uint64(n.appliedTerm)},
	}
	return out
}

// advanceReady handles everything pending, one Ready at a time, each in
// etcd's order: persist, send, apply, advance. The messages of a Ready are
// put in the outbox only after its hard state, entries and snapshot are
// durable.
func (n *Node) advanceReady() error {
	for n.rn.HasReady() {
		rd := n.rn.Ready()
		installing := rd.Snapshot != nil && !raft.IsEmptySnap(rd.Snapshot)
		// 1. Persist.
		if err := n.disk.Save(rd); err != nil {
			return fmt.Errorf("save: %w", err)
		}
		if rd.MustSync || installing {
			n.writes++
		}
		if len(n.fresh) > 0 {
			n.place(rd.Entries)
		}
		if len(rd.Entries) > 0 && len(n.pending) > 0 {
			n.displaced(rd.Entries[len(rd.Entries)-1].GetIndex())
		}
		// 2. Send.
		for _, m := range rd.Messages {
			if m.GetType() == pb.MsgSnap {
				m = n.freshSnapshot(m)
			}
			n.outbox = append(n.outbox, m)
		}
		// 3. Apply: the snapshot, then the committed entries.
		if installing {
			md := rd.Snapshot.GetMetadata()
			if !n.sm.Restore(md.GetIndex(), md.GetTerm(), rd.Snapshot.GetData()) {
				return errors.New("restore: the snapshot from the leader does not restore")
			}
			n.applied, n.appliedTerm, n.snapIndex = md.GetIndex(), md.GetTerm(), md.GetIndex()
			n.conf = &pb.ConfState{}
			if md.GetConfState() != nil {
				n.conf = md.GetConfState()
			}
			n.installs++
			n.resync = true
			n.log.Info("snapshot installed", fmt.Sprintf(" index=%d term=%d bytes=%d", n.applied, n.appliedTerm, len(rd.Snapshot.GetData())))
			// Proposals the snapshot covers: their fate is not known here.
			for index, ws := range n.pending {
				if index <= n.applied {
					for _, w := range ws {
						answer(w, Answer{Kind: Unknown})
					}
					delete(n.pending, index)
				}
			}
		}
		for _, e := range rd.CommittedEntries {
			if err := n.applyEntry(e); err != nil {
				return fmt.Errorf("apply: %w", err)
			}
		}
		// The reads whose index is known now.
		for _, rs := range rd.ReadStates {
			ctx := rs.RequestCtx
			if len(ctx) != 24 || binary.BigEndian.Uint64(ctx) != n.cfg.ID || binary.BigEndian.Uint64(ctx[8:]) != n.boots {
				continue
			}
			seq := binary.BigEndian.Uint64(ctx[16:])
			for _, w := range n.waiting {
				if w.kind == waitRead && w.seq == seq && !w.hasIndex {
					w.hasIndex, w.readIndex = true, rs.Index
				}
			}
		}
		// 4. Advance.
		n.rn.Advance(rd)
		if n.cfg.SnapshotEvery > 0 && n.applied >= n.snapIndex+n.cfg.SnapshotEvery {
			if err := n.snapshotNow(); err != nil {
				return err
			}
		}
	}
	// Proposals that no Ready carried: nothing is claimed about them.
	if len(n.fresh) > 0 {
		n.place(nil)
	}
	return nil
}

// snapshotNow takes a snapshot of the state machine as it is and compacts
// the log behind it, keeping KeepEntries (node.blood, snapshot_now).
func (n *Node) snapshotNow() error {
	if n.applied > n.snapIndex {
		if err := n.disk.CreateSnapshot(n.applied, n.conf, n.sm.Snapshot()); err != nil {
			return fmt.Errorf("create-snapshot: %w", err)
		}
		n.snapIndex = n.applied
		n.snapshots++
	}
	first, _ := n.disk.Mem.FirstIndex()
	if n.snapIndex > n.cfg.KeepEntries && n.snapIndex-n.cfg.KeepEntries > first-1 {
		if err := n.disk.Compact(n.snapIndex - n.cfg.KeepEntries); err != nil {
			return fmt.Errorf("compact: %w", err)
		}
	}
	return nil
}

func (n *Node) send() {
	if len(n.outbox) == 0 {
		return
	}
	n.tr.Send(n.outbox)
	n.outbox = nil
}

// advance persists and applies what the inputs of this turn produced,
// sends the messages, and answers what can be answered.
func (n *Node) advance(now time.Time) error {
	n.changed = false
	if err := n.advanceReady(); err != nil {
		return err
	}
	// Members first: a change applied in this turn may have added the peer
	// that some of these messages are for.
	if n.resync {
		n.syncPeers()
	}
	n.send()
	// A membership change is made durable at once.
	if n.changed {
		if err := n.disk.Sync(); err != nil {
			return fmt.Errorf("sync: %w", err)
		}
	}
	n.settle(now)
	return nil
}

func roleName(s raft.StateType) string {
	switch s {
	case raft.StateLeader:
		return "leader"
	case raft.StateCandidate:
		return "candidate"
	case raft.StatePreCandidate:
		return "pre-candidate"
	}
	return "follower"
}

func (n *Node) status() *Status {
	bs := n.rn.BasicStatus()
	first, _ := n.disk.Mem.FirstIndex()
	last, _ := n.disk.Mem.LastIndex()
	// Raft may have received new entries earlier in this turn. Report
	// commit from the same storage view as last until advance saves them.
	hard, _, _ := n.disk.Mem.InitialState()
	st := &Status{
		Role: roleName(bs.RaftState), IsLeader: bs.RaftState == raft.StateLeader, Leader: bs.Lead, LeaderAddress: n.sm.Book.Address(bs.Lead),
		Term: bs.GetTerm(), Commit: hard.GetCommit(), Applied: n.applied, Snapshot: n.snapIndex, First: first, Last: last,
		Removed: n.removed, Boots: n.boots, Waiting: uint64(len(n.waiting)),
		Voters: append([]uint64{}, n.conf.GetVoters()...), Learners: append([]uint64{}, n.conf.GetLearners()...),
		Members: append([]kvsm.Member{}, n.sm.Book.Members...), Peers: append([]kvsm.Member{}, n.peers...),
		Writes: n.writes, Snapshots: n.snapshots, Installs: n.installs, TicksSkipped: n.ticksSkipped,
	}
	if st.IsLeader {
		for id, pr := range n.rn.Status().Progress {
			st.Progress = append(st.Progress, Progress{ID: id, Matched: pr.Match, Learner: pr.IsLearner, Active: pr.RecentActive})
		}
		sort.Slice(st.Progress, func(i, j int) bool { return st.Progress[i].ID < st.Progress[j].ID })
	}
	return st
}

// turn is one turn of the loop: takes what has arrived (transport events,
// clock ticks, requests), handles it as one batch, and answers what can be
// answered.
func (n *Node) turn(first *Event, firstCall *call) error {
	now := time.Now()
	// 1. What the transport brought.
	if first != nil {
		n.onEvent(*first)
	}
events:
	for i := 0; i < inboxCap; i++ {
		select {
		case ev := <-n.tr.Events:
			n.onEvent(ev)
		default:
			break events
		}
	}
	if n.resync {
		n.syncPeers()
	}
	// 2. The clock. After the messages: a heartbeat that was waiting is
	//    seen before the ticks that would have missed it.
	tick := time.Duration(n.cfg.TickMs) * time.Millisecond
	due := 0
	for !now.Before(n.nextTick) && due < maxTicksPerTurn {
		n.rn.Tick()
		n.ticks++
		n.nextTick = n.nextTick.Add(tick)
		due++
	}
	if !now.Before(n.nextTick) {
		missed := uint64(now.Sub(n.nextTick)/tick) + 1
		n.ticksSkipped += missed
		n.nextTick = n.nextTick.Add(time.Duration(missed) * tick)
	}
	if due > 0 {
		n.reap()
		n.retryReads()
	}
	// 3. Requests: everything taken here shares the write below.
	taken := 0
	if firstCall != nil {
		n.onCall(firstCall, now)
		taken++
	}
calls:
	for taken < maxBatch {
		select {
		case c := <-n.calls:
			n.onCall(c, now)
			taken++
		default:
			break calls
		}
	}
	if n.failed != nil {
		return n.failed
	}
	// 4 to 6. Persist, send, apply, answer.
	return n.advance(now)
}

// Run is the loop, until Stop or a failure of the log or the state
// machine. It answers what is unanswered and closes the log before it
// returns.
func (n *Node) Run() error {
	tick := time.Duration(n.cfg.TickMs) * time.Millisecond
	n.nextTick = time.Now().Add(tick)
	timer := time.NewTimer(tick)
	defer timer.Stop()
	var err error
loop:
	for {
		timer.Reset(max(time.Until(n.nextTick), 0))
		var ev *Event
		var c *call
		select {
		case <-n.stop:
			break loop
		case e := <-n.tr.Events:
			ev = &e
		case c = <-n.calls:
		case <-timer.C:
		}
		if err = n.turn(ev, c); err != nil {
			break
		}
		st := n.rn.BasicStatus()
		if st.RaftState != n.role || st.Lead != n.lead || st.GetTerm() != n.term {
			n.role, n.lead, n.term = st.RaftState, st.Lead, st.GetTerm()
			n.log.Info("raft state", fmt.Sprintf(" role=%s leader=%d term=%d applied=%d", st.RaftState, st.Lead, st.GetTerm(), n.applied))
		}
	}
	n.failed = err
	// A proposal that was appended is unknown (it may still be committed
	// by the others); everything else is told that the node shuts down.
	for _, w := range n.waiting {
		if w.kind == waitProposal {
			answer(w, Answer{Kind: Unknown})
		} else {
			answer(w, Answer{Kind: ShuttingDown})
		}
	}
	n.waiting = nil
	close(n.stopped)
drain:
	for {
		select {
		case c := <-n.calls:
			c.reply <- Answer{Kind: ShuttingDown}
		default:
			break drain
		}
	}
	if cerr := n.disk.Close(); err == nil && cerr != nil {
		err = fmt.Errorf("close: %w", cerr)
		n.failed = err
	}
	return err
}
