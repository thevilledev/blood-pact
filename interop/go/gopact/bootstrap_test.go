package gopact

import (
	"encoding/hex"
	"flag"
	"fmt"
	"os"
	"strings"
	"testing"

	"go.etcd.io/raft/v3"
	"google.golang.org/protobuf/proto"

	"github.com/thevilledev/blood-pact/interop/go/kvsm"
)

var update = flag.Bool("update", false, "rewrite testdata/vectors/bootstrap_go.txt")

const bootstrapFile = "../../../testdata/vectors/bootstrap_go.txt"

// bootstrapLog is the log etcd's Bootstrap gives the first members of a
// cluster, with each member's address as the context of the entry that
// adds it: what gopactd starts from. pkg/pact/runtime requires the same
// bytes of Blood's bootstrap (bootstrap_tests.blood).
func bootstrapLog(t *testing.T) string {
	members := []kvsm.Member{{ID: 1, Address: "127.0.0.1:2381"}, {ID: 2, Address: "127.0.0.1:2382"}, {ID: 3, Address: "[::1]:2383"}}
	rn, err := raft.NewRawNode(&raft.Config{ID: 1, ElectionTick: 10, HeartbeatTick: 1, Storage: raft.NewMemoryStorage(), MaxSizePerMsg: 1 << 20, MaxInflightMsgs: 256})
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	b.WriteString("# The first log entries of a new cluster, as go.etcd.io/raft/v3 v3.7.0 writes them\n")
	b.WriteString("# (RawNode.Bootstrap), with the member's address as each entry's context.\n")
	b.WriteString("# Written by: go test ./gopact -run TestBootstrapLog -update\n")
	var peers []raft.Peer
	for _, m := range members {
		peers = append(peers, raft.Peer{ID: m.ID, Context: kvsm.EncodeContext([]kvsm.Member{m})})
		fmt.Fprintf(&b, "peer %d %s\n", m.ID, m.Address)
	}
	if err := rn.Bootstrap(peers); err != nil {
		t.Fatal(err)
	}
	rd := rn.Ready()
	if len(rd.Entries) != len(members) {
		t.Fatalf("%d entries", len(rd.Entries))
	}
	for _, e := range rd.Entries {
		raw, err := proto.Marshal(e)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&b, "entry %d %s\n", e.GetIndex(), hex.EncodeToString(raw))
	}
	fmt.Fprintf(&b, "commit %d\n", rd.HardState.GetCommit())
	return b.String()
}

func TestBootstrapLog(t *testing.T) {
	want := bootstrapLog(t)
	if *update {
		if err := os.WriteFile(bootstrapFile, []byte(want), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	got, err := os.ReadFile(bootstrapFile)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != want {
		t.Fatalf("%s is stale; run go test ./gopact -run TestBootstrapLog -update", bootstrapFile)
	}
}
