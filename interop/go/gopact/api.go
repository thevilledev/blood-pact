package gopact

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"time"

	"go.etcd.io/raft/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"

	"github.com/thevilledev/blood-pact/interop/go/kvpb"
	"github.com/thevilledev/blood-pact/interop/go/kvsm"
)

// Version is what a status call answers as the server's version: pactd's.
const Version = "0.1.0"

// promoteLag is how many entries a learner may be behind the leader's log
// and still be promoted.
const promoteLag = 64

func readyToPromote(matched, last, pending uint64) bool {
	// Each proposal accepted earlier in this batch adds one entry.
	return matched > 0 && pending <= promoteLag && (matched >= last || last-matched <= promoteLag-pending)
}

// API is the client API of proto/pact/v1/kv.proto on a Go node: every call
// answers what pactd answers (pkg/pact/kv/exchange.blood), in the same
// words.
type API struct {
	kvpb.UnimplementedKVServer
	node    *Node
	cluster uint64
	id      uint64
	limits  kvsm.Limits
	// The time a request may take at this server, whatever the client
	// asked for.
	Timeout time.Duration

	server   *grpc.Server
	open     atomic.Int64
	Requests atomic.Uint64
	Faults   atomic.Uint64
	Accepted atomic.Uint64
}

// NewAPI makes the API of a node.
func NewAPI(n *Node, timeout time.Duration) *API {
	return &API{node: n, cluster: n.cfg.Cluster, id: n.cfg.ID, limits: n.cfg.Limits, Timeout: timeout}
}

// connCounter counts the open connections, for the status call.
type connCounter struct{ api *API }

func (connCounter) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context { return ctx }
func (connCounter) HandleRPC(context.Context, stats.RPCStats)                       {}
func (connCounter) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}
func (c connCounter) HandleConn(_ context.Context, s stats.ConnStats) {
	switch s.(type) {
	case *stats.ConnBegin:
		c.api.open.Add(1)
		c.api.Accepted.Add(1)
	case *stats.ConnEnd:
		c.api.open.Add(-1)
	}
}

// Serve answers clients on l until Stop.
func (a *API) Serve(l net.Listener) error {
	most := max(a.limits.MaxRangeBytes, 2*a.limits.MaxValueBytes) + a.limits.MaxKeyBytes*4 + 65_536
	most = min(most, 4_000_000)
	a.server = grpc.NewServer(
		grpc.MaxRecvMsgSize(int(most)), grpc.MaxSendMsgSize(int(most)),
		grpc.InitialWindowSize(streamWindow), grpc.InitialConnWindowSize(connWindow),
		grpc.StatsHandler(connCounter{a}),
	)
	kvpb.RegisterKVServer(a.server, a)
	return a.server.Serve(l)
}

// Stop takes no new connections and waits for the requests in hand, at
// most for the given time.
func (a *API) Stop(wait time.Duration) {
	if a.server == nil {
		return
	}
	done := make(chan struct{})
	go func() {
		a.server.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(wait):
		a.server.Stop()
	}
}

// fault is why a call failed.
type fault struct {
	code    kvpb.ErrorCode
	message string
	leader  uint64
}

// exchange is one call on its way through the server.
type exchange struct {
	a        *API
	deadline time.Time
}

// begin starts a call. deadline is the client's own, if it sent one: the
// server stops a little before the client stops listening.
func (a *API) begin(ctx context.Context) *exchange {
	a.Requests.Add(1)
	timeout := a.Timeout
	if d, ok := ctx.Deadline(); ok {
		left := max(time.Until(d), 0)
		ours := left / 2
		if left > 20*time.Millisecond {
			ours = left - 10*time.Millisecond
		}
		timeout = min(timeout, ours)
	}
	return &exchange{a: a, deadline: time.Now().Add(timeout)}
}

func (x *exchange) ask(r Request) Answer { return x.a.node.Do(r, x.deadline) }

func (x *exchange) header(index, term uint64) *kvpb.ResponseHeader {
	return &kvpb.ResponseHeader{ClusterId: x.a.cluster, MemberId: x.a.id, RaftTerm: term, Revision: index}
}

type stamp struct {
	index, term uint64
	value       any
}

// stamped wraps a query so that its answer carries the index and term of
// the state it was read from.
func stamped(q func(*kvsm.Store) any) func(*kvsm.Store) any {
	return func(s *kvsm.Store) any {
		index, term := s.Applied()
		return stamp{index: index, term: term, value: q(s)}
	}
}

// close ends the call with a fault: a peek tells the applied index and
// term for the header, and where a leader serves clients.
func (x *exchange) close(f *fault) (*kvpb.ResponseHeader, *kvpb.Error) {
	var leader uint64
	if f != nil {
		leader = f.leader
	}
	header := x.header(0, 0)
	address := ""
	a := x.ask(Request{Kind: Peek, Query: stamped(func(s *kvsm.Store) any { return s.ClientAddress(leader) })})
	if a.Kind == Read {
		st := a.Value.(stamp)
		header = x.header(st.index, st.term)
		address = st.value.(string)
	}
	if f == nil {
		return header, nil
	}
	x.a.Faults.Add(1)
	e := &kvpb.Error{Code: f.code, Message: f.message, LeaderId: f.leader}
	if f.code == kvpb.ErrorCode_ERROR_NOT_LEADER {
		e.LeaderAddress = address
	}
	return header, e
}

func no(code kvpb.ErrorCode, message string) *fault { return &fault{code: code, message: message} }

// refused is the fault for an answer that was not the one waited for.
func refused(a Answer) *fault {
	switch a.Kind {
	case NotLeader:
		if a.Leader == 0 {
			return &fault{code: kvpb.ErrorCode_ERROR_NOT_LEADER, message: "this member knows no leader"}
		}
		return &fault{code: kvpb.ErrorCode_ERROR_NOT_LEADER, message: fmt.Sprintf("this member does not lead; member %d does", a.Leader), leader: a.Leader}
	case Lost:
		return no(kvpb.ErrorCode_ERROR_UNAVAILABLE, "the proposal was dropped by a change of leader; nothing was done")
	case Unknown:
		return no(kvpb.ErrorCode_ERROR_UNKNOWN_OUTCOME, "the member stopped or fell behind before it saw the proposal's fate")
	case TimedOut:
		return no(kvpb.ErrorCode_ERROR_TIMED_OUT, "the deadline passed at the server")
	case ShuttingDown:
		return no(kvpb.ErrorCode_ERROR_UNAVAILABLE, "the member is shutting down")
	case Refused:
		switch a.Why {
		case Overloaded:
			return no(kvpb.ErrorCode_ERROR_UNAVAILABLE, "the member's request queue is full")
		case Busy:
			return no(kvpb.ErrorCode_ERROR_UNAVAILABLE, "the leader takes no proposals right now")
		case Removed:
			return no(kvpb.ErrorCode_ERROR_REMOVED, "this member has been removed from the cluster")
		case LearnerNotReady:
			return no(kvpb.ErrorCode_ERROR_NOT_READY, "the learner has not caught up")
		case InvalidRequest:
			return no(kvpb.ErrorCode_ERROR_INVALID, "the request makes no sense to the cluster: a bad address, an id that is zero, unknown or was used before")
		case TooLargeRequest:
			return no(kvpb.ErrorCode_ERROR_TOO_LARGE, "the command is larger than the server takes")
		default:
			return no(kvpb.ErrorCode_ERROR_UNAVAILABLE, "the leader would not take the membership change now: an earlier one is not applied yet, or it does not fit")
		}
	}
	return no(kvpb.ErrorCode_ERROR_UNAVAILABLE, "the member gave an answer of the wrong kind")
}

func verdictFault(v kvsm.Verdict) *fault {
	switch v {
	case kvsm.NoSession:
		return no(kvpb.ErrorCode_ERROR_SESSION_NOT_FOUND, "no such session: it was never opened, was closed, or was evicted")
	case kvsm.Stale:
		return no(kvpb.ErrorCode_ERROR_STALE_SEQUENCE, "the session has applied a later sequence number")
	case kvsm.Invalid:
		return no(kvpb.ErrorCode_ERROR_INVALID, "the state machine refused the command")
	case kvsm.TooLarge:
		return no(kvpb.ErrorCode_ERROR_TOO_LARGE, "the key or the value is over the store's limit")
	case kvsm.Full:
		return no(kvpb.ErrorCode_ERROR_STORE_FULL, "the store is full")
	}
	return nil
}

// checkWrite checks a write before it is proposed: what the state machine
// would refuse anyway is refused here, without a log entry.
func (x *exchange) checkWrite(session, seq uint64, key, value []byte) *fault {
	l := x.a.limits
	switch l.KeyOK(key) {
	case kvsm.Invalid:
		return no(kvpb.ErrorCode_ERROR_INVALID, "the key is empty")
	case kvsm.TooLarge:
		return no(kvpb.ErrorCode_ERROR_TOO_LARGE, fmt.Sprintf("the key is longer than %d bytes", l.MaxKeyBytes))
	}
	if uint64(len(value)) > l.MaxValueBytes {
		return no(kvpb.ErrorCode_ERROR_TOO_LARGE, fmt.Sprintf("the value is longer than %d bytes", l.MaxValueBytes))
	}
	if session != 0 && seq == 0 {
		return no(kvpb.ErrorCode_ERROR_INVALID, "a write in a session needs a sequence number above zero")
	}
	return nil
}

// propose proposes a command and waits for the state machine's outcome.
// The header is that of the entry that carried the command out.
func (x *exchange) propose(c kvsm.Command) (kvsm.Outcome, *kvpb.ResponseHeader, *kvpb.Error) {
	a := x.ask(Request{Kind: Propose, Data: c.Encode()})
	if a.Kind != Applied {
		h, e := x.close(refused(a))
		return kvsm.Outcome{}, h, e
	}
	o, err := kvsm.DecodeOutcome(a.Result)
	if err != nil {
		h, e := x.close(no(kvpb.ErrorCode_ERROR_UNKNOWN_OUTCOME, "the state machine's answer could not be read"))
		return kvsm.Outcome{}, h, e
	}
	if f := verdictFault(o.Verdict); f != nil {
		x.a.Faults.Add(1)
		return o, x.header(o.Index, o.Term), &kvpb.Error{Code: f.code, Message: f.message}
	}
	return o, x.header(o.Index, o.Term), nil
}

// read asks a question: of the state as it is here (local), or
// linearizably. The header is the index and term of the state read.
func (x *exchange) read(local bool, q func(*kvsm.Store) any) (any, *kvpb.ResponseHeader, *kvpb.Error) {
	kind := ReadQuery
	if local {
		kind = LocalRead
	}
	a := x.ask(Request{Kind: kind, Query: stamped(q)})
	if a.Kind != Read {
		h, e := x.close(refused(a))
		return nil, h, e
	}
	st := a.Value.(stamp)
	return st.value, x.header(st.index, st.term), nil
}

func pairOut(p kvsm.Pair) *kvpb.KeyValue {
	return &kvpb.KeyValue{Key: p.Key, Value: p.Value, Version: p.Version, CreateRevision: p.CreateRevision, ModRevision: p.ModRevision}
}

func membersOut(ms []kvsm.MemberInfo) []*kvpb.Member {
	out := make([]*kvpb.Member, len(ms))
	for i, m := range ms {
		out[i] = &kvpb.Member{Id: m.ID, PeerAddress: m.Peer, ClientAddress: m.Client, Learner: m.Learner}
	}
	return out
}

func members(s *kvsm.Store) any { return s.Members() }

func (a *API) OpenSession(ctx context.Context, _ *kvpb.OpenSessionRequest) (*kvpb.OpenSessionResponse, error) {
	x := a.begin(ctx)
	o, h, e := x.propose(kvsm.Command{Kind: kvsm.OpenSession})
	if e != nil {
		return &kvpb.OpenSessionResponse{Header: h, Error: e}, nil
	}
	return &kvpb.OpenSessionResponse{Header: h, SessionId: o.A}, nil
}

func (a *API) CloseSession(ctx context.Context, req *kvpb.CloseSessionRequest) (*kvpb.CloseSessionResponse, error) {
	x := a.begin(ctx)
	_, h, e := x.propose(kvsm.Command{Kind: kvsm.CloseSession, Session: req.GetSessionId()})
	return &kvpb.CloseSessionResponse{Header: h, Error: e}, nil
}

func (a *API) Put(ctx context.Context, req *kvpb.PutRequest) (*kvpb.PutResponse, error) {
	x := a.begin(ctx)
	if f := x.checkWrite(req.GetSessionId(), req.GetSequence(), req.GetKey(), req.GetValue()); f != nil {
		h, e := x.close(f)
		return &kvpb.PutResponse{Header: h, Error: e}, nil
	}
	o, h, e := x.propose(kvsm.Command{Kind: kvsm.Put, Session: req.GetSessionId(), Seq: req.GetSequence(), Key: req.GetKey(), Value: req.GetValue()})
	if e != nil {
		return &kvpb.PutResponse{Header: h, Error: e}, nil
	}
	return &kvpb.PutResponse{Header: h, Version: o.A}, nil
}

func (a *API) Delete(ctx context.Context, req *kvpb.DeleteRequest) (*kvpb.DeleteResponse, error) {
	x := a.begin(ctx)
	if f := x.checkWrite(req.GetSessionId(), req.GetSequence(), req.GetKey(), nil); f != nil {
		h, e := x.close(f)
		return &kvpb.DeleteResponse{Header: h, Error: e}, nil
	}
	o, h, e := x.propose(kvsm.Command{Kind: kvsm.Delete, Session: req.GetSessionId(), Seq: req.GetSequence(), Key: req.GetKey()})
	if e != nil {
		return &kvpb.DeleteResponse{Header: h, Error: e}, nil
	}
	return &kvpb.DeleteResponse{Header: h, Deleted: o.Flag}, nil
}

func (a *API) CompareAndSwap(ctx context.Context, req *kvpb.CompareAndSwapRequest) (*kvpb.CompareAndSwapResponse, error) {
	var compare kvsm.Test
	switch req.GetCompare() {
	case kvpb.Compare_COMPARE_VERSION:
		compare = kvsm.TestVersion
	case kvpb.Compare_COMPARE_VALUE:
		compare = kvsm.TestValue
	case kvpb.Compare_COMPARE_MOD_REVISION:
		compare = kvsm.TestModRevision
	default:
		return nil, status.Error(codes.InvalidArgument, "unknown kind of comparison")
	}
	x := a.begin(ctx)
	f := (*fault)(nil)
	if uint64(len(req.GetExpectValue())) > a.limits.MaxValueBytes {
		f = no(kvpb.ErrorCode_ERROR_TOO_LARGE, fmt.Sprintf("the expected value is longer than %d bytes", a.limits.MaxValueBytes))
	} else {
		f = x.checkWrite(req.GetSessionId(), req.GetSequence(), req.GetKey(), req.GetValue())
	}
	if f != nil {
		h, e := x.close(f)
		return &kvpb.CompareAndSwapResponse{Header: h, Error: e}, nil
	}
	o, h, e := x.propose(kvsm.Command{
		Kind: kvsm.Cas, Session: req.GetSessionId(), Seq: req.GetSequence(), Key: req.GetKey(), Compare: compare, Version: req.GetExpectVersion(),
		Expect: req.GetExpectValue(), Revision: req.GetExpectModRevision(), Value: req.GetValue(), Delete: req.GetDelete(),
	})
	if e != nil {
		return &kvpb.CompareAndSwapResponse{Header: h, Error: e}, nil
	}
	return &kvpb.CompareAndSwapResponse{Header: h, Succeeded: o.Flag, Version: o.A, ModRevision: o.B}, nil
}

func (a *API) Get(ctx context.Context, req *kvpb.GetRequest) (*kvpb.GetResponse, error) {
	x := a.begin(ctx)
	key := req.GetKey()
	var f *fault
	if len(key) == 0 {
		f = no(kvpb.ErrorCode_ERROR_INVALID, "the key is empty")
	} else if uint64(len(key)) > a.limits.MaxKeyBytes {
		f = no(kvpb.ErrorCode_ERROR_TOO_LARGE, fmt.Sprintf("the key is longer than %d bytes", a.limits.MaxKeyBytes))
	}
	if f != nil {
		h, e := x.close(f)
		return &kvpb.GetResponse{Header: h, Error: e}, nil
	}
	type got struct {
		pair  kvsm.Pair
		found bool
	}
	v, h, e := x.read(req.GetSerializable(), func(s *kvsm.Store) any {
		p, ok := s.Get(key)
		if ok {
			p.Value = append([]byte{}, p.Value...)
		}
		return got{p, ok}
	})
	if e != nil {
		return &kvpb.GetResponse{Header: h, Error: e}, nil
	}
	g := v.(got)
	if !g.found {
		return &kvpb.GetResponse{Header: h}, nil
	}
	return &kvpb.GetResponse{Header: h, Found: true, Kv: pairOut(g.pair)}, nil
}

func (a *API) Range(ctx context.Context, req *kvpb.RangeRequest) (*kvpb.RangeResponse, error) {
	x := a.begin(ctx)
	max := a.limits.MaxKeyBytes
	if uint64(len(req.GetStart())) > max || uint64(len(req.GetEnd())) > max || uint64(len(req.GetPrefix())) > max {
		h, e := x.close(no(kvpb.ErrorCode_ERROR_TOO_LARGE, fmt.Sprintf("a bound of the range is longer than %d bytes", max)))
		return &kvpb.RangeResponse{Header: h, Error: e}, nil
	}
	type ranged struct {
		pairs []kvsm.Pair
		more  bool
		next  []byte
	}
	v, h, e := x.read(req.GetSerializable(), func(s *kvsm.Store) any {
		pairs, more, next := s.Range(req.GetStart(), req.GetEnd(), req.GetPrefix(), uint64(req.GetLimit()), req.GetKeysOnly())
		for i := range pairs {
			pairs[i].Value = append([]byte{}, pairs[i].Value...)
		}
		return ranged{pairs, more, next}
	})
	if e != nil {
		return &kvpb.RangeResponse{Header: h, Error: e}, nil
	}
	r := v.(ranged)
	out := &kvpb.RangeResponse{Header: h, More: r.more, Next: r.next}
	for _, p := range r.pairs {
		out.Kvs = append(out.Kvs, pairOut(p))
	}
	return out, nil
}

func (a *API) Status(ctx context.Context, req *kvpb.StatusRequest) (*kvpb.StatusResponse, error) {
	x := a.begin(ctx)
	connections := uint64(max(a.open.Load(), 0))
	failed := func(f *fault) (*kvpb.StatusResponse, error) {
		h, e := x.close(f)
		return &kvpb.StatusResponse{Header: h, Error: e, Version: Version, Connections: connections}, nil
	}
	type size struct{ keys, bytes, sessions, digest uint64 }
	ans := x.ask(Request{Kind: GetStatus, Query: stamped(func(s *kvsm.Store) any {
		out := size{keys: s.Len(), bytes: s.Bytes(), sessions: s.Sessions()}
		if req.GetDigest() {
			out.digest = s.Digest()
		}
		return out
	})})
	if ans.Kind != StatusAnswer {
		return failed(refused(ans))
	}
	st := ans.Status
	at := ans.Value.(stamp)
	sz := at.value.(size)
	out := &kvpb.StatusResponse{
		Header: x.header(at.index, at.term), Version: Version, Role: st.Role, LeaderId: st.Leader, Term: st.Term,
		CommitIndex: st.Commit, AppliedIndex: st.Applied, SnapshotIndex: st.Snapshot, FirstIndex: st.First, LastIndex: st.Last,
		Removed: st.Removed, Boots: st.Boots, Keys: sz.keys, StoreBytes: sz.bytes, Sessions: sz.sessions, Pending: st.Waiting,
		Voters: st.Voters, Learners: st.Learners, StoreWrites: st.Writes, Snapshots: st.Snapshots, Installs: st.Installs,
		TicksSkipped: st.TicksSkipped, Connections: connections, StateDigest: sz.digest,
	}
	for _, p := range st.Progress {
		out.Progress = append(out.Progress, &kvpb.PeerProgress{Id: p.ID, Matched: p.Matched, Learner: p.Learner, Active: p.Active})
	}
	return out, nil
}

func (a *API) MemberList(ctx context.Context, req *kvpb.MemberListRequest) (*kvpb.MemberListResponse, error) {
	x := a.begin(ctx)
	v, h, e := x.read(req.GetSerializable(), members)
	if e != nil {
		return &kvpb.MemberListResponse{Header: h, Error: e}, nil
	}
	return &kvpb.MemberListResponse{Header: h, Members: membersOut(v.([]kvsm.MemberInfo))}, nil
}

func incompleteChange() *kvpb.Error {
	return &kvpb.Error{Code: kvpb.ErrorCode_ERROR_UNKNOWN_OUTCOME, Message: "membership change applied but follow-up failed; check member list"}
}

// changed ends a membership call whose change is applied, or whose client
// address is stored: the members are the reply.
func (x *exchange) changed(ans Answer) (*kvpb.ResponseHeader, *kvpb.Error, []*kvpb.Member) {
	if ans.Kind != Applied {
		h, e := x.close(refused(ans))
		return h, e, nil
	}
	v, h, e := x.read(false, members)
	if e != nil {
		return h, incompleteChange(), nil
	}
	return h, nil, membersOut(v.([]kvsm.MemberInfo))
}

func (a *API) MemberAdd(ctx context.Context, req *kvpb.MemberAddRequest) (*kvpb.MemberAddResponse, error) {
	x := a.begin(ctx)
	id, peer, client := req.GetId(), req.GetPeerAddress(), req.GetClientAddress()
	var f *fault
	switch {
	case id == 0 || raft.IsLocalMsgTarget(id):
		f = no(kvpb.ErrorCode_ERROR_INVALID, "a member needs a nonzero, unreserved id")
	case len(peer) == 0 || len(client) == 0:
		f = no(kvpb.ErrorCode_ERROR_INVALID, "a member needs a peer address and a client address")
	case len(peer) > kvsm.MaxAddressBytes || len(client) > kvsm.MaxAddressBytes:
		f = no(kvpb.ErrorCode_ERROR_TOO_LARGE, fmt.Sprintf("an address is longer than %d bytes", kvsm.MaxAddressBytes))
	}
	if f != nil {
		h, e := x.close(f)
		return &kvpb.MemberAddResponse{Header: h, Error: e}, nil
	}
	// The members, to see whether an earlier attempt got part of the way.
	v, h, e := x.read(false, members)
	if e != nil {
		return &kvpb.MemberAddResponse{Header: h, Error: e}, nil
	}
	setClient := kvsm.Command{Kind: kvsm.SetClientAddress, ID: id, Address: client}
	for _, m := range v.([]kvsm.MemberInfo) {
		if m.ID != id {
			continue
		}
		if m.Peer != peer {
			h, e := x.close(no(kvpb.ErrorCode_ERROR_INVALID, fmt.Sprintf("member %d exists with another peer address", id)))
			return &kvpb.MemberAddResponse{Header: h, Error: e}, nil
		}
		if m.Client == client {
			return &kvpb.MemberAddResponse{Header: h, Members: membersOut(v.([]kvsm.MemberInfo))}, nil
		}
		h, e, ms := x.changed(x.ask(Request{Kind: Propose, Data: setClient.Encode()}))
		return &kvpb.MemberAddResponse{Header: h, Error: e, Members: ms}, nil
	}
	ans := x.ask(Request{Kind: Change, Change: AddLearner, ID: id, Address: peer})
	if ans.Kind != Applied {
		h, e := x.close(refused(ans))
		return &kvpb.MemberAddResponse{Header: h, Error: e}, nil
	}
	h, e, ms := x.changed(x.ask(Request{Kind: Propose, Data: setClient.Encode()}))
	if e != nil {
		e = incompleteChange()
	}
	return &kvpb.MemberAddResponse{Header: h, Error: e, Members: ms}, nil
}

func (a *API) MemberPromote(ctx context.Context, req *kvpb.MemberPromoteRequest) (*kvpb.MemberPromoteResponse, error) {
	x := a.begin(ctx)
	id := req.GetId()
	failed := func(f *fault) (*kvpb.MemberPromoteResponse, error) {
		h, e := x.close(f)
		return &kvpb.MemberPromoteResponse{Header: h, Error: e}, nil
	}
	ans := x.ask(Request{Kind: GetStatus})
	if ans.Kind != StatusAnswer {
		return failed(refused(ans))
	}
	st := ans.Status
	if st.Removed {
		return failed(no(kvpb.ErrorCode_ERROR_REMOVED, "this member has been removed from the cluster"))
	}
	if !st.IsLeader {
		return failed(refused(Answer{Kind: NotLeader, Leader: st.Leader}))
	}
	if hasID(st.Voters, id) {
		// Promoted before: the same answer as then.
		v, h, e := x.read(false, members)
		if e != nil {
			return &kvpb.MemberPromoteResponse{Header: h, Error: e}, nil
		}
		return &kvpb.MemberPromoteResponse{Header: h, Members: membersOut(v.([]kvsm.MemberInfo))}, nil
	}
	for _, p := range st.Progress {
		if p.ID != id {
			continue
		}
		if !p.Learner {
			break
		}
		if !readyToPromote(p.Matched, st.Last, 0) {
			return failed(no(kvpb.ErrorCode_ERROR_NOT_READY, fmt.Sprintf("learner %d has %d of %d entries; it must acknowledge replication and be within %d", id, p.Matched, st.Last, promoteLag)))
		}
		h, e, ms := x.changed(x.ask(Request{Kind: Change, Change: Promote, ID: id}))
		return &kvpb.MemberPromoteResponse{Header: h, Error: e, Members: ms}, nil
	}
	return failed(no(kvpb.ErrorCode_ERROR_INVALID, fmt.Sprintf("member %d is not a learner of this cluster", id)))
}

func (a *API) MemberRemove(ctx context.Context, req *kvpb.MemberRemoveRequest) (*kvpb.MemberRemoveResponse, error) {
	x := a.begin(ctx)
	id := req.GetId()
	if id == a.id {
		ans := x.ask(Request{Kind: GetStatus})
		if ans.Kind != StatusAnswer || ans.Status.IsLeader {
			f := no(kvpb.ErrorCode_ERROR_INVALID, fmt.Sprintf("member %d leads: move the leadership away before removing it", a.id))
			if ans.Kind != StatusAnswer {
				f = refused(ans)
			}
			h, e := x.close(f)
			return &kvpb.MemberRemoveResponse{Header: h, Error: e}, nil
		}
	}
	h, e, ms := x.changed(x.ask(Request{Kind: Change, Change: Remove, ID: id}))
	return &kvpb.MemberRemoveResponse{Header: h, Error: e, Members: ms}, nil
}

func (a *API) TransferLeadership(ctx context.Context, req *kvpb.TransferLeadershipRequest) (*kvpb.TransferLeadershipResponse, error) {
	x := a.begin(ctx)
	ans := x.ask(Request{Kind: Transfer, ID: req.GetTargetId()})
	var f *fault
	if ans.Kind != Done {
		f = refused(ans)
	}
	h, e := x.close(f)
	return &kvpb.TransferLeadershipResponse{Header: h, Error: e}, nil
}

func (a *API) Snapshot(ctx context.Context, _ *kvpb.SnapshotRequest) (*kvpb.SnapshotResponse, error) {
	x := a.begin(ctx)
	ans := x.ask(Request{Kind: TakeSnapshot})
	if ans.Kind != Done {
		h, e := x.close(refused(ans))
		return &kvpb.SnapshotResponse{Header: h, Error: e}, nil
	}
	ans = x.ask(Request{Kind: GetStatus})
	if ans.Kind != StatusAnswer {
		h, e := x.close(refused(ans))
		return &kvpb.SnapshotResponse{Header: h, Error: e}, nil
	}
	h, _ := x.close(nil)
	return &kvpb.SnapshotResponse{Header: h, SnapshotIndex: ans.Status.Snapshot}, nil
}
