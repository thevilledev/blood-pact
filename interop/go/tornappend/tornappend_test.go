// Package tornappend records how go.etcd.io/raft/v3 v3.7.0 behaves when a
// follower crashes between writing the entries of a Ready and writing its
// HardState, which the README allows ("Entries first, then HardState").
//
// The schedule is the counterexample of the membership-change model in
// pkg/pact/confmodel (docs/verification-confchange.md, "Torn appends"), and
// pkg/pact/confmodel/realcode_tests.blood replays it on the Blood core. The
// test passes when upstream ends with two different entries committed at one
// index: that is the behaviour the port matches, not one it should have.
package tornappend

import (
	"testing"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func cfg(id uint64, s *raft.MemoryStorage) *raft.Config {
	return &raft.Config{ID: id, ElectionTick: 10, HeartbeatTick: 1, Storage: s, MaxSizePerMsg: 1 << 62, MaxInflightMsgs: 256}
}

func emptyDisk(t *testing.T) *raft.MemoryStorage {
	s := raft.NewMemoryStorage()
	snap := &pb.Snapshot{Metadata: &pb.SnapshotMetadata{ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}}, Index: new(uint64(0)), Term: new(uint64(0))}}
	if err := s.ApplySnapshot(snap); err != nil {
		t.Fatal(err)
	}
	return s
}

// settle does what an application does with every Ready. With tearAt != 0 the
// node "crashes" while persisting the Ready that holds that entry: entries are
// written, HardState is not, nothing is sent. Returns (lost commit, torn).
func settle(t *testing.T, rn *raft.RawNode, s *raft.MemoryStorage, sent *[]*pb.Message, tearAt uint64) (uint64, bool) {
	for i := 0; rn.HasReady() && i < 20; i++ {
		rd := rn.Ready()
		for _, e := range rd.Entries {
			if tearAt != 0 && e.GetIndex() == tearAt {
				if err := s.Append(rd.Entries); err != nil {
					t.Fatal(err)
				}
				return rd.HardState.GetCommit(), true
			}
		}
		if !raft.IsEmptyHardState(rd.HardState) {
			if err := s.SetHardState(rd.HardState); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Append(rd.Entries); err != nil {
			t.Fatal(err)
		}
		for _, e := range rd.CommittedEntries {
			if e.GetType() == pb.EntryConfChangeV2 {
				cc := &pb.ConfChangeV2{}
				if err := proto.Unmarshal(e.GetData(), cc); err != nil {
					t.Fatal(err)
				}
				rn.ApplyConfChange(cc)
			}
		}
		*sent = append(*sent, rd.Messages...)
		rn.Advance(rd)
	}
	return 0, false
}

func deliver(rn *raft.RawNode, id uint64, msgs []*pb.Message) {
	for _, m := range msgs {
		if m.GetTo() == id {
			_ = rn.Step(m) // a node refuses responses from peers it removed
		}
	}
}

func entryAt(t *testing.T, s *raft.MemoryStorage, i uint64) *pb.Entry {
	ents, err := s.Entries(i, i+1, 1<<62)
	if err != nil || len(ents) != 1 {
		t.Fatalf("entry %d: %v %v", i, ents, err)
	}
	return ents[0]
}

// TestTornAppendDiverges: (1 2 3) shrinks to (1) through a joint change with
// auto-leave. Node 3 tears the write of the Ready that holds the leave entry
// and the commit index of the joint change, restarts, campaigns with (1 2 3)
// and commits with node 2 while node 1 commits alone.
func TestTornAppendDiverges(t *testing.T) {
	s1, s2, s3 := emptyDisk(t), emptyDisk(t), emptyDisk(t)
	n1, _ := raft.NewRawNode(cfg(1, s1))
	n2, _ := raft.NewRawNode(cfg(2, s2))
	n3, _ := raft.NewRawNode(cfg(3, s3))
	var out1, out2, out3 []*pb.Message

	n1.Campaign()
	for r := 0; r < 6; r++ {
		out1 = nil
		settle(t, n1, s1, &out1, 0)
		deliver(n2, 2, out1)
		deliver(n3, 3, out1)
		out2, out3 = nil, nil
		settle(t, n2, s2, &out2, 0)
		settle(t, n3, s3, &out3, 0)
		deliver(n1, 1, out2)
		deliver(n1, 1, out3)
	}
	if st := n1.Status(); st.RaftState != raft.StateLeader || st.GetTerm() != 1 || st.GetCommit() != 1 {
		t.Fatalf("n1: %+v", st)
	}

	cc := &pb.ConfChangeV2{
		Transition: pb.ConfChangeTransitionJointImplicit.Enum(),
		Changes: []*pb.ConfChangeSingle{
			{Type: pb.ConfChangeRemoveNode.Enum(), NodeId: new(uint64(2))},
			{Type: pb.ConfChangeRemoveNode.Enum(), NodeId: new(uint64(3))},
		},
	}
	if err := n1.ProposeConfChange(cc); err != nil {
		t.Fatal(err)
	}
	crashed := false
	var lost uint64
	for r := 0; r < 8; r++ {
		out1 = nil
		settle(t, n1, s1, &out1, 0)
		deliver(n2, 2, out1)
		out2 = nil
		settle(t, n2, s2, &out2, 0)
		deliver(n1, 1, out2)
		if crashed {
			continue
		}
		deliver(n3, 3, out1)
		out3 = nil
		var torn bool
		lost, torn = settle(t, n3, s3, &out3, 3)
		if torn {
			crashed = true
		} else {
			deliver(n1, 1, out3)
		}
	}
	hs3, _, _ := s3.InitialState()
	if !crashed || lost < 2 || hs3.GetCommit() != 1 {
		t.Fatalf("crashed=%v lost=%d disk commit=%d", crashed, lost, hs3.GetCommit())
	}
	t.Logf("node 3 disk after the torn write: hardstate={term %d vote %d commit %d}, entry 3 type=%v; the lost HardState had commit=%d",
		hs3.GetTerm(), hs3.GetVote(), hs3.GetCommit(), entryAt(t, s3, 3).GetType(), lost)

	if st := n1.Status(); st.RaftState != raft.StateLeader || st.GetTerm() != 1 || st.Config.Voters.String() != "(1)" {
		t.Fatalf("n1: %+v", st)
	}
	if err := n1.Propose([]byte("from node 1")); err != nil {
		t.Fatal(err)
	}
	out1 = nil
	settle(t, n1, s1, &out1, 0)
	if st := n1.Status(); st.GetCommit() != 4 {
		t.Fatalf("n1 commit: %+v", st)
	}

	// Node 3 restarts from its disk.
	n3, err := raft.NewRawNode(cfg(3, s3))
	if err != nil {
		t.Fatal(err)
	}
	if st := n3.Status(); st.Config.Voters.String() != "(1 2 3)" || st.GetCommit() != 1 {
		t.Fatalf("n3 restart: %+v", st)
	}
	n3.Campaign()
	if st := n3.Status(); st.RaftState != raft.StateCandidate || st.GetTerm() != 2 {
		t.Fatalf("n3 did not campaign: %+v", st)
	}
	for r := 0; r < 6; r++ {
		out3 = nil
		settle(t, n3, s3, &out3, 0)
		deliver(n2, 2, out3)
		out2 = nil
		settle(t, n2, s2, &out2, 0)
		deliver(n3, 3, out2)
	}
	st1, st3 := n1.Status(), n3.Status()
	t.Logf("n1: term=%d state=%v commit=%d config=%v", st1.GetTerm(), st1.RaftState, st1.GetCommit(), st1.Config.Voters)
	t.Logf("n3: term=%d state=%v commit=%d config=%v", st3.GetTerm(), st3.RaftState, st3.GetCommit(), st3.Config.Voters)
	e1, e2, e3 := entryAt(t, s1, 4), entryAt(t, s2, 4), entryAt(t, s3, 4)
	t.Logf("index 4 on node 1: term=%d data=%q", e1.GetTerm(), e1.GetData())
	t.Logf("index 4 on node 2: term=%d data=%q", e2.GetTerm(), e2.GetData())
	t.Logf("index 4 on node 3: term=%d data=%q", e3.GetTerm(), e3.GetData())
	if st1.GetCommit() != 4 || st3.GetCommit() != 4 {
		t.Fatalf("expected both to commit index 4")
	}
	if e1.GetTerm() == e3.GetTerm() {
		t.Fatalf("no divergence")
	}
	t.Logf("DIVERGED: index 4 is committed on node 1 (term %d) and on nodes 2,3 (term %d) with different entries", e1.GetTerm(), e3.GetTerm())
}
