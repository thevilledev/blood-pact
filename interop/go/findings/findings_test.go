// Package findings holds reproductions, against etcd-io/raft itself, of
// upstream behaviour that Blood Pact's cluster simulation ran into
// (docs/node.md, "Found by the simulation"). The Blood core ports that
// behaviour unchanged; these tests are the evidence that it is upstream's
// and not the port's. A test here passes while upstream behaves as
// described, and fails the day upstream changes.
package findings

import (
	"math"
	"testing"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type node struct {
	id      uint64
	raw     *raft.RawNode
	storage *raft.MemoryStorage
	applied uint64
	reads   []raft.ReadState
}

func newNode(t *testing.T, id uint64, peers []raft.Peer, stepDown bool) *node {
	t.Helper()
	s := raft.NewMemoryStorage()
	raw, err := raft.NewRawNode(&raft.Config{
		ID: id, ElectionTick: 10, HeartbeatTick: 1, Storage: s,
		MaxSizePerMsg: math.MaxUint64, MaxInflightMsgs: 256,
		StepDownOnRemoval: stepDown,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.Bootstrap(peers); err != nil {
		t.Fatal(err)
	}
	return &node{id: id, raw: raw, storage: s}
}

// ready handles one Ready as an application without asynchronous storage
// writes must: persist, then send, then apply, then Advance.
func (n *node) ready(t *testing.T) []*pb.Message {
	t.Helper()
	rd := n.raw.Ready()
	if !raft.IsEmptyHardState(rd.HardState) {
		if err := n.storage.SetHardState(rd.HardState); err != nil {
			t.Fatal(err)
		}
	}
	if err := n.storage.Append(rd.Entries); err != nil {
		t.Fatal(err)
	}
	for _, e := range rd.CommittedEntries {
		switch e.GetType() {
		case pb.EntryConfChange:
			cc := &pb.ConfChange{}
			if err := proto.Unmarshal(e.GetData(), cc); err != nil {
				t.Fatal(err)
			}
			n.raw.ApplyConfChange(cc)
		case pb.EntryConfChangeV2:
			cc := &pb.ConfChangeV2{}
			if err := proto.Unmarshal(e.GetData(), cc); err != nil {
				t.Fatal(err)
			}
			n.raw.ApplyConfChange(cc)
		}
		n.applied = e.GetIndex()
	}
	n.reads = append(n.reads, rd.ReadStates...)
	n.raw.Advance(rd)
	return rd.Messages
}

// pump lets every node not in cut handle what is pending and delivers the
// messages among them until nothing moves.
func pump(t *testing.T, nodes []*node, cut ...uint64) {
	t.Helper()
	isCut := func(id uint64) bool {
		for _, c := range cut {
			if c == id {
				return true
			}
		}
		return false
	}
	for round := 0; round < 200; round++ {
		moved := false
		for _, n := range nodes {
			if isCut(n.id) || !n.raw.HasReady() {
				continue
			}
			for _, m := range n.ready(t) {
				if m.GetTo() < 1 || int(m.GetTo()) > len(nodes) || isCut(m.GetTo()) {
					continue
				}
				_ = nodes[m.GetTo()-1].raw.Step(m)
			}
			moved = true
		}
		if !moved {
			return
		}
	}
	t.Fatal("the cluster is still talking after 200 rounds")
}

// A leader that has applied its own removal goes on as leader unless
// StepDownOnRemoval is set. If the configuration it leaves has exactly one
// voter, it takes itself for the only voter ("only one voting member (the
// leader) in the cluster", stepLeader, MsgReadIndex) and answers a
// ReadIndex request from its own commit index, asking nobody. The one real
// voter has meanwhile been elected and has committed more: the read index
// is stale, and a read served at it is not linearizable.
//
// Found by seed 2007 of the first large sweep of pkg/pact/testkit/cluster.
// pkg/pact/node refuses reads at a node outside its own configuration.
func TestRemovedLeaderAnswersReadIndexFromItsOwnCommitIndex(t *testing.T) {
	peers := []raft.Peer{{ID: 1}, {ID: 2}}
	nodes := []*node{newNode(t, 1, peers, false), newNode(t, 2, peers, false)}
	pump(t, nodes)
	if err := nodes[0].raw.Campaign(); err != nil {
		t.Fatal(err)
	}
	pump(t, nodes)
	if nodes[0].raw.Status().RaftState != raft.StateLeader {
		t.Fatal("node 1 is not leader")
	}

	// The leader removes itself.
	if err := nodes[0].raw.ProposeConfChange(&pb.ConfChange{Type: pb.ConfChangeRemoveNode.Enum(), NodeId: new(uint64(1))}); err != nil {
		t.Fatal(err)
	}
	pump(t, nodes)
	for _, n := range nodes {
		voters := n.raw.Status().Config.Voters.IDs()
		if _, ok := voters[2]; !ok || len(voters) != 1 {
			t.Fatalf("node %d: voters %v, want (2)", n.id, voters)
		}
	}
	if nodes[0].raw.Status().RaftState != raft.StateLeader {
		t.Fatal("the removed leader stepped down: upstream changed")
	}

	// The one voter elects itself and commits a command. A one-voter
	// configuration sends the old leader nothing.
	if err := nodes[1].raw.Campaign(); err != nil {
		t.Fatal(err)
	}
	pump(t, nodes, 1)
	if err := nodes[1].raw.Propose([]byte("x")); err != nil {
		t.Fatal(err)
	}
	pump(t, nodes, 1)
	real := nodes[1].raw.Status()
	if real.RaftState != raft.StateLeader || nodes[1].applied != real.GetCommit() {
		t.Fatalf("node 2: %v applied %d commit %d", real.RaftState, nodes[1].applied, real.GetCommit())
	}

	// The removed leader is asked for a read index.
	old := nodes[0].raw.Status()
	if old.RaftState != raft.StateLeader || old.GetTerm() >= real.GetTerm() {
		t.Fatalf("node 1: %v at term %d, node 2 at term %d", old.RaftState, old.GetTerm(), real.GetTerm())
	}
	nodes[0].raw.ReadIndex([]byte("read"))
	if !nodes[0].raw.HasReady() {
		t.Fatal("no Ready after ReadIndex")
	}
	msgs := nodes[0].ready(t)
	if len(msgs) != 0 {
		t.Fatalf("the removed leader asked someone: %v", msgs)
	}
	if len(nodes[0].reads) != 1 {
		t.Fatalf("read states: %v, want one (upstream changed?)", nodes[0].reads)
	}
	got := nodes[0].reads[0].Index
	if got >= nodes[1].applied {
		t.Fatalf("read index %d is not behind the real leader's applied index %d", got, nodes[1].applied)
	}
	t.Logf("removed leader (term %d) answered read index %d alone; the real leader (term %d) has applied %d",
		old.GetTerm(), got, real.GetTerm(), nodes[1].applied)
}
