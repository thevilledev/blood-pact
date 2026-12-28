package gopact

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/thevilledev/blood-pact/interop/go/kvpb"
	"github.com/thevilledev/blood-pact/interop/go/kvsm"
)

func entry(index, term uint64, data string) *pb.Entry {
	return &pb.Entry{Index: proto.Uint64(index), Term: proto.Uint64(term), Type: pb.EntryNormal.Enum(), Data: []byte(data)}
}

func hard(term, vote, commit uint64) *pb.HardState {
	return &pb.HardState{Term: proto.Uint64(term), Vote: proto.Uint64(vote), Commit: proto.Uint64(commit)}
}

func TestPromotionCountsEarlierProposals(t *testing.T) {
	if !readyToPromote(1, 65, 0) || readyToPromote(1, 65, 1) || readyToPromote(65, 65, 65) {
		t.Fatal("promotion must include accepted writes awaiting persistence")
	}
}

// The log survives a restart, a torn last record, an overwritten tail, a
// snapshot and a compaction.
func TestDiskRestart(t *testing.T) {
	dir := t.TempDir()
	d, snap, err := OpenDisk(dir)
	if err != nil || snap != nil {
		t.Fatal(err, snap)
	}
	var es []*pb.Entry
	for i := uint64(1); i <= 10; i++ {
		es = append(es, entry(i, 1, fmt.Sprintf("entry-%d", i)))
	}
	if err := d.Save(raft.Ready{Entries: es, HardState: hard(1, 2, 7), MustSync: true}); err != nil {
		t.Fatal(err)
	}
	// Entries 8 to 10 are replaced by two of term 2.
	if err := d.Save(raft.Ready{Entries: []*pb.Entry{entry(8, 2, "new-8"), entry(9, 2, "new-9")}, HardState: hard(2, 3, 8), MustSync: true}); err != nil {
		t.Fatal(err)
	}
	check := func(d *Disk, first, last uint64, what string) {
		t.Helper()
		lo, _ := d.Mem.FirstIndex()
		hi, _ := d.Mem.LastIndex()
		hs, _, _ := d.Mem.InitialState()
		if lo != first || hi != last || hs.GetTerm() != 2 || hs.GetVote() != 3 || hs.GetCommit() != 8 {
			t.Fatalf("%s: first %d last %d hard state %v", what, lo, hi, hs)
		}
		got, err := d.Mem.Entries(max(first, 8), 10, 1<<20)
		if err != nil || len(got) != int(10-max(first, 8)) || string(got[len(got)-1].GetData()) != "new-9" || got[len(got)-1].GetTerm() != 2 {
			t.Fatalf("%s: entries %v, %v", what, got, err)
		}
	}
	check(d, 1, 9, "before the restart")
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	// A record that was being written when the process died.
	wal := filepath.Join(dir, "wal")
	whole, _ := os.ReadFile(wal)
	torn := record(nil, recEntry, bytes.Repeat([]byte{7}, 40))
	if err := os.WriteFile(wal, append(append([]byte{}, whole...), torn[:len(torn)-9]...), 0o644); err != nil {
		t.Fatal(err)
	}
	d, snap, err = OpenDisk(dir)
	if err != nil || snap != nil {
		t.Fatal(err, snap)
	}
	check(d, 1, 9, "after a restart with a torn record")
	if now, _ := os.ReadFile(wal); !bytes.Equal(now, whole) {
		t.Fatalf("the torn record was not cut off: %d bytes, %d before", len(now), len(whole))
	}
	// A snapshot at 8 and a compaction to 6: the log starts at 7.
	conf := &pb.ConfState{Voters: []uint64{1, 2, 3}}
	if err := d.CreateSnapshot(8, conf, []byte("state at 8")); err != nil {
		t.Fatal(err)
	}
	if err := d.Compact(6); err != nil {
		t.Fatal(err)
	}
	check(d, 7, 9, "after the compaction")
	d.Close()
	d, snap, err = OpenDisk(dir)
	if err != nil {
		t.Fatal(err)
	}
	if snap == nil || snap.GetMetadata().GetIndex() != 8 || string(snap.GetData()) != "state at 8" || len(snap.GetMetadata().GetConfState().GetVoters()) != 3 {
		t.Fatalf("the snapshot after a restart: %v", snap)
	}
	check(d, 7, 9, "after a restart behind a snapshot")
	d.Close()
	// A byte changed in the middle of the log is not a torn tail.
	whole, _ = os.ReadFile(wal)
	whole[len(whole)/2] ^= 0x40
	os.WriteFile(wal, whole, 0o644)
	if d, _, err := OpenDisk(dir); err == nil {
		lo, _ := d.Mem.FirstIndex()
		hi, _ := d.Mem.LastIndex()
		hs, _, _ := d.Mem.InitialState()
		if hi == 9 && lo == 7 && hs.GetCommit() == 8 {
			t.Fatal("a changed byte in the log went unnoticed")
		}
		d.Close()
	}
}

// The identity file refuses another node's directory, and counts starts.
func TestIdentity(t *testing.T) {
	dir := t.TempDir()
	if _, ok, err := ReadIdentity(dir); ok || err != nil {
		t.Fatal(ok, err)
	}
	if err := writeIdentity(dir, Identity{Cluster: 7, ID: 3, Boots: 4}); err != nil {
		t.Fatal(err)
	}
	who, ok, err := ReadIdentity(dir)
	if !ok || err != nil || who != (Identity{Cluster: 7, ID: 3, Boots: 4}) {
		t.Fatal(who, ok, err)
	}
	raw, _ := os.ReadFile(filepath.Join(dir, "identity"))
	raw[len(raw)-1] ^= 1
	os.WriteFile(filepath.Join(dir, "identity"), raw, 0o644)
	if _, _, err := ReadIdentity(dir); err == nil {
		t.Fatal("a changed identity file was read")
	}
}

type testNode struct {
	id           uint64
	dir          string
	peer, client string
	server       *Server
	conn         *grpc.ClientConn
	kv           kvpb.KVClient
	peerL, cliL  net.Listener
	log          *bytes.Buffer
}

// listen takes the node's two ports: any free ones the first time, the
// same ones after a restart. The listeners stay open until the node has
// them, so nobody else gets the ports in between.
func (n *testNode) listen(t *testing.T) {
	t.Helper()
	var err error
	if n.peerL, err = net.Listen("tcp", n.peer); err != nil {
		t.Fatal(err)
	}
	if n.cliL, err = net.Listen("tcp", n.client); err != nil {
		t.Fatal(err)
	}
	n.peer, n.client = n.peerL.Addr().String(), n.cliL.Addr().String()
}

func (n *testNode) start(t *testing.T, cfg Config, clients []kvsm.Member) {
	t.Helper()
	if n.peerL == nil {
		n.listen(t)
	}
	var err error
	cfg.ID = n.id
	n.server, err = Start(cfg, Options{Dir: n.dir, Clients: append([]kvsm.Member{{ID: n.id, Address: n.client}}, clients...), RequestTimeout: 3 * time.Second}, n.peerL, n.cliL)
	if err != nil {
		t.Fatal(err)
	}
	n.peerL, n.cliL = nil, nil
	n.conn, err = grpc.NewClient("passthrough:///"+n.client, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	n.kv = kvpb.NewKVClient(n.conn)
}

func (n *testNode) stop(t *testing.T) {
	t.Helper()
	n.conn.Close()
	if err := n.server.Stop(); err != nil {
		t.Fatalf("node %d stopped with %v", n.id, err)
	}
}

// ctx is a deadline of five seconds; its timer is left to run out.
func ctx() context.Context {
	c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	time.AfterFunc(6*time.Second, cancel)
	return c
}

// Three Go nodes in one process: the client API's answers, a redirect, a
// membership change, a snapshot, a restart.
func TestClusterInProcess(t *testing.T) {
	base := Config{Cluster: 9, TickMs: 20, ElectionTicks: 10, HeartbeatTicks: 1, PreVote: true, CheckQuorum: true, SnapshotEvery: 50, KeepEntries: 10, Limits: kvsm.DefaultLimits()}
	nodes := make([]*testNode, 4)
	// Addresses first: every first member is told all of them.
	var first, clients []kvsm.Member
	for i := range nodes {
		nodes[i] = &testNode{id: uint64(i + 1), dir: filepath.Join(t.TempDir(), "n"), peer: "127.0.0.1:0", client: "127.0.0.1:0"}
		nodes[i].listen(t)
		if i < 3 {
			first = append(first, kvsm.Member{ID: uint64(i + 1), Address: nodes[i].peer})
			clients = append(clients, kvsm.Member{ID: uint64(i + 1), Address: nodes[i].client})
		}
	}
	for _, n := range nodes[:3] {
		cfg := base
		cfg.First = first
		n.start(t, cfg, clients)
	}
	status := func(n *testNode) *kvpb.StatusResponse {
		r, err := n.kv.Status(ctx(), &kvpb.StatusRequest{Digest: true})
		if err != nil {
			t.Fatalf("status of %d: %v", n.id, err)
		}
		if r.GetHeader().GetRevision() != r.GetAppliedIndex() || r.GetAppliedIndex() > r.GetCommitIndex() || r.GetCommitIndex() > r.GetLastIndex() {
			t.Fatalf("inconsistent status: %v", r)
		}
		return r
	}
	leader := func(among []*testNode) *testNode {
		t.Helper()
		for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
			lead := uint64(0)
			agreed := true
			for _, n := range among {
				s := status(n)
				if s.GetLeaderId() == 0 || (lead != 0 && s.GetLeaderId() != lead) {
					agreed = false
				}
				lead = s.GetLeaderId()
			}
			if agreed {
				return nodes[lead-1]
			}
		}
		t.Fatal("no leader")
		return nil
	}
	lead := leader(nodes[:3])
	var follower *testNode
	for _, n := range nodes[:3] {
		if n != lead {
			follower = n
		}
	}
	// The member table gets every client address from the leader's upkeep.
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		r, err := lead.kv.MemberList(ctx(), &kvpb.MemberListRequest{})
		if err != nil {
			t.Fatal(err)
		}
		known := 0
		for _, m := range r.GetMembers() {
			if m.GetClientAddress() != "" {
				known++
			}
		}
		if known == 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("client addresses: %v", r.GetMembers())
		}
	}
	// A write at a follower is refused with the leader's client address.
	p, err := follower.kv.Put(ctx(), &kvpb.PutRequest{Key: []byte("k"), Value: []byte("v")})
	if err != nil || p.GetError().GetCode() != kvpb.ErrorCode_ERROR_NOT_LEADER || p.GetError().GetLeaderId() != lead.id || p.GetError().GetLeaderAddress() != lead.client ||
		p.GetError().GetMessage() != fmt.Sprintf("this member does not lead; member %d does", lead.id) {
		t.Fatalf("a put at a follower: %v, %v", p, err)
	}
	for _, id := range []uint64{^uint64(0), ^uint64(1)} {
		add, err := lead.kv.MemberAdd(ctx(), &kvpb.MemberAddRequest{Id: id, PeerAddress: "127.0.0.1:1", ClientAddress: "127.0.0.1:2"})
		if err != nil || add.GetError().GetCode() != kvpb.ErrorCode_ERROR_INVALID {
			t.Fatalf("reserved member %d: %v, %v", id, add, err)
		}
	}
	// An offline learner on a short log cannot become a voter.
	joiner := nodes[3]
	request := &kvpb.MemberAddRequest{Id: 4, PeerAddress: joiner.peer, ClientAddress: joiner.client}
	for _, client := range []string{joiner.client, joiner.client, "127.0.0.1:1", joiner.client} {
		request.ClientAddress = client
		add, err := lead.kv.MemberAdd(ctx(), request)
		if err != nil || add.GetError() != nil || len(add.GetMembers()) != 4 || add.GetMembers()[3].GetClientAddress() != client {
			t.Fatalf("member add or retry: %v, %v", add, err)
		}
	}
	bad, err := lead.kv.MemberAdd(ctx(), &kvpb.MemberAddRequest{Id: 4, PeerAddress: "127.0.0.1:1", ClientAddress: joiner.client})
	if err != nil || bad.GetError().GetCode() != kvpb.ErrorCode_ERROR_INVALID {
		t.Fatalf("different peer address: %v, %v", bad, err)
	}
	pr, err := lead.kv.MemberPromote(ctx(), &kvpb.MemberPromoteRequest{Id: 4})
	if err != nil || pr.GetError().GetCode() != kvpb.ErrorCode_ERROR_NOT_READY || len(status(lead).GetVoters()) != 3 {
		t.Fatalf("offline promotion: %v, %v", pr, err)
	}
	// Writes in a session: carried out once.
	s, err := lead.kv.OpenSession(ctx(), &kvpb.OpenSessionRequest{})
	if err != nil || s.GetError() != nil || s.GetSessionId() == 0 {
		t.Fatal(s, err)
	}
	for i := uint64(1); i <= 120; i++ {
		p, err := lead.kv.Put(ctx(), &kvpb.PutRequest{SessionId: s.GetSessionId(), Sequence: i, Key: []byte(fmt.Sprintf("key-%d", i%7)), Value: []byte(fmt.Sprintf("value-%d", i))})
		// The follower can still be applying this write.
		status(follower)
		if err != nil || p.GetError() != nil || p.GetVersion() != (i-1)/7+1 {
			t.Fatalf("put %d: %v, %v", i, p, err)
		}
	}
	again, err := lead.kv.Put(ctx(), &kvpb.PutRequest{SessionId: s.GetSessionId(), Sequence: 120, Key: []byte("key-1"), Value: []byte("value-120")})
	if err != nil || again.GetError() != nil || again.GetVersion() != 18 {
		t.Fatalf("the repeated put: %v, %v", again, err)
	}
	stale, _ := lead.kv.Put(ctx(), &kvpb.PutRequest{SessionId: s.GetSessionId(), Sequence: 3, Key: []byte("key-1"), Value: []byte("x")})
	if stale.GetError().GetCode() != kvpb.ErrorCode_ERROR_STALE_SEQUENCE {
		t.Fatalf("a stale put: %v", stale)
	}
	empty, _ := lead.kv.Put(ctx(), &kvpb.PutRequest{Value: []byte("x")})
	if empty.GetError().GetCode() != kvpb.ErrorCode_ERROR_INVALID || empty.GetError().GetMessage() != "the key is empty" {
		t.Fatalf("a put without a key: %v", empty)
	}
	cas, _ := lead.kv.CompareAndSwap(ctx(), &kvpb.CompareAndSwapRequest{Key: []byte("key-1"), Compare: kvpb.Compare_COMPARE_VERSION, ExpectVersion: 17, Value: []byte("no")})
	if cas.GetError() != nil || cas.GetSucceeded() || cas.GetVersion() != 18 {
		t.Fatalf("a compare-and-swap one version behind: %v", cas)
	}
	// A linearizable read at a follower, and a range.
	g, err := follower.kv.Get(ctx(), &kvpb.GetRequest{Key: []byte("key-1")})
	if err != nil || g.GetError() != nil || !g.GetFound() || string(g.GetKv().GetValue()) != "value-120" || g.GetKv().GetVersion() != 18 {
		t.Fatalf("get at a follower: %v, %v", g, err)
	}
	r, err := follower.kv.Range(ctx(), &kvpb.RangeRequest{Prefix: []byte("key-"), Limit: 3})
	if err != nil || r.GetError() != nil || len(r.GetKvs()) != 3 || !r.GetMore() || string(r.GetNext()) != "key-3" {
		t.Fatalf("range: %v, %v", r, err)
	}
	// A fourth node joins by a snapshot (the log was compacted), is
	// promoted, and the first follower is removed.
	if st := status(lead); st.GetFirstIndex() <= 1 || st.GetSnapshots() == 0 {
		t.Fatalf("no snapshot and compaction after 120 writes: %v", st)
	}
	cfg := base
	for _, n := range nodes[:3] {
		cfg.Join = append(cfg.Join, kvsm.Member{ID: n.id, Address: n.peer})
	}
	joiner.start(t, cfg, nil)
	add, err := lead.kv.MemberAdd(ctx(), &kvpb.MemberAddRequest{Id: 4, PeerAddress: joiner.peer, ClientAddress: joiner.client})
	if err != nil || add.GetError() != nil || len(add.GetMembers()) != 4 || !add.GetMembers()[3].GetLearner() {
		t.Fatalf("member add: %v, %v", add, err)
	}
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		pr, err := lead.kv.MemberPromote(ctx(), &kvpb.MemberPromoteRequest{Id: 4})
		if err == nil && pr.GetError() == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("promote: %v, %v", pr, err)
		}
	}
	if st := status(joiner); st.GetInstalls() == 0 {
		t.Fatalf("the new member installed no snapshot: %v", st)
	}
	own, _ := lead.kv.MemberRemove(ctx(), &kvpb.MemberRemoveRequest{Id: lead.id})
	if own.GetError().GetCode() != kvpb.ErrorCode_ERROR_INVALID || !strings.Contains(own.GetError().GetMessage(), "move the leadership away") {
		t.Fatalf("the leader removing itself: %v", own)
	}
	rm, err := lead.kv.MemberRemove(ctx(), &kvpb.MemberRemoveRequest{Id: follower.id})
	if err != nil || rm.GetError() != nil || len(rm.GetMembers()) != 3 {
		t.Fatalf("member remove: %v, %v", rm, err)
	}
	for deadline := time.Now().Add(10 * time.Second); !status(follower).GetRemoved(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the removed member did not learn of its removal")
		}
	}
	for _, local := range []bool{false, true} {
		get, _ := follower.kv.Get(ctx(), &kvpb.GetRequest{Key: []byte("key-1"), Serializable: local})
		page, _ := follower.kv.Range(ctx(), &kvpb.RangeRequest{Serializable: local})
		list, _ := follower.kv.MemberList(ctx(), &kvpb.MemberListRequest{Serializable: local})
		for _, fault := range []*kvpb.Error{get.GetError(), page.GetError(), list.GetError()} {
			if fault.GetCode() != kvpb.ErrorCode_ERROR_REMOVED {
				t.Fatalf("read after removal (serializable=%t): %v", local, fault)
			}
		}
	}
	follower.stop(t)
	var members []*testNode
	for _, n := range nodes {
		if n != follower {
			members = append(members, n)
		}
	}
	// The leadership moves to the new member.
	tr, err := lead.kv.TransferLeadership(ctx(), &kvpb.TransferLeadershipRequest{TargetId: 4})
	if err != nil || tr.GetError() != nil {
		t.Fatalf("transfer: %v, %v", tr, err)
	}
	if now := leader(members); now != joiner {
		t.Fatalf("node %d leads after the transfer", now.id)
	}
	// A member restarts on its directory and has what it had.
	lead.stop(t)
	lead.start(t, base, nil)
	if st := status(lead); st.GetBoots() != 2 {
		t.Fatalf("boots after a restart: %v", st)
	}
	w, err := joiner.kv.Put(ctx(), &kvpb.PutRequest{Key: []byte("last"), Value: []byte("write")})
	if err != nil || w.GetError() != nil {
		t.Fatalf("a write after the restart: %v, %v", w, err)
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		digests := map[uint64]bool{}
		applied := map[uint64]bool{}
		for _, n := range members {
			st := status(n)
			digests[st.GetStateDigest()] = true
			applied[st.GetAppliedIndex()] = true
		}
		if len(digests) == 1 && len(applied) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the members do not agree: %v %v", digests, applied)
		}
	}
	for _, n := range members {
		n.stop(t)
	}
}
