package vectors

import (
	"bytes"
	"os"
	"testing"
)

const corpus = "../../../testdata/vectors/raftpb.txt"

// The checked-in corpus must be exactly what this generator produces, so the
// Blood tests always run against real etcd-io/raft output.
func TestCorpusIsCurrent(t *testing.T) {
	var buf bytes.Buffer
	n, err := Write(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if n < 1000 {
		t.Fatalf("corpus has only %d vectors", n)
	}
	want, err := os.ReadFile(corpus)
	if err != nil {
		t.Fatalf("%v (regenerate with: go run ./cmd/vectors > %s)", err, corpus)
	}
	if !bytes.Equal(buf.Bytes(), want) {
		t.Fatalf("%s is stale; regenerate with: go run ./cmd/vectors > ../../testdata/vectors/raftpb.txt", corpus)
	}
}
