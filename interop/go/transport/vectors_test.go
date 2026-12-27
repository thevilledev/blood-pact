package transport

import (
	"bytes"
	"os"
	"strings"
	"testing"
)

const (
	goCorpus    = "../../../testdata/vectors/transport_go.txt"
	bloodCorpus = "../../../testdata/vectors/transport_blood.txt"
)

// The checked-in corpus must be exactly what this generator produces, so the
// Blood tests always read real Go protobuf and etcd-io/raft output.
func TestGoCorpusIsCurrent(t *testing.T) {
	var buf bytes.Buffer
	n, err := Write(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if n < 20 {
		t.Fatalf("corpus has only %d lines", n)
	}
	want, err := os.ReadFile(goCorpus)
	if err != nil {
		t.Fatalf("%v (regenerate with: go run ./cmd/transportvectors > %s)", err, goCorpus)
	}
	if !bytes.Equal(buf.Bytes(), want) {
		t.Fatalf("%s is stale; regenerate with: go run ./cmd/transportvectors > ../../testdata/vectors/transport_go.txt", goCorpus)
	}
}

// What Go wrote passes Go's own reader: the reader is not stricter than the
// writer.
func TestGoCorpusChecks(t *testing.T) {
	var buf bytes.Buffer
	n, err := Write(&buf)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Check(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if got != n {
		t.Fatalf("checked %d of %d lines", got, n)
	}
}

// Everything the Blood transport wrote decodes with Go protobuf and etcd's
// raftpb, says what its line claims, and encodes back to the same bytes.
func TestBloodCorpus(t *testing.T) {
	f, err := os.Open(bloodCorpus)
	if err != nil {
		t.Fatalf("%v (written by the Blood test \"wire: the Blood vector file is current\")", err)
	}
	defer f.Close()
	n, err := Check(f)
	if err != nil {
		t.Fatal(err)
	}
	if n < 20 {
		t.Fatalf("the Blood corpus has only %d lines", n)
	}
}

// The reader can fail: a corpus with one byte changed, one word changed, or
// one chunk missing is refused.
func TestCheckRefusesDamage(t *testing.T) {
	var buf bytes.Buffer
	if _, err := Write(&buf); err != nil {
		t.Fatal(err)
	}
	good := buf.String()
	lines := strings.Split(strings.TrimRight(good, "\n"), "\n")
	find := func(prefix string, nth int) int {
		for i, l := range lines {
			if strings.HasPrefix(l, prefix) {
				if nth == 0 {
					return i
				}
				nth--
			}
		}
		t.Fatalf("no line %q", prefix)
		return -1
	}
	damage := map[string]func([]string){
		"envelope payload byte": func(ls []string) {
			i := find("envelope", 2)
			ls[i] = ls[i][:len(ls[i])-1] + flip(ls[i][len(ls[i])-1])
		},
		"envelope word": func(ls []string) {
			i := find("envelope", 0)
			ls[i] = strings.Replace(ls[i], "commit=10", "commit=11", 1)
		},
		"envelope sender": func(ls []string) {
			i := find("envelope", 0)
			ls[i] = strings.Replace(ls[i], "from=1", "from=3", 1)
		},
		"snapshot checksum": func(ls []string) {
			i := find("snapshot cluster", 2)
			ls[i] = strings.Replace(ls[i], "crc32c=", "crc32c=1", 1)
		},
		"snapshot data byte": func(ls []string) {
			i := find("chunk offset=3000", 0)
			ls[i] = ls[i][:len(ls[i])-9] + flip(ls[i][len(ls[i])-9]) + ls[i][len(ls[i])-8:]
		},
		"probe address": func(ls []string) {
			i := find("probe_request", 2)
			ls[i] = strings.Replace(ls[i], "port=2380", "port=2381", 1)
		},
		"ack word": func(ls []string) {
			i := find("stream_ack accepted=4096", 0)
			ls[i] = strings.Replace(ls[i], "dropped=17", "dropped=18", 1)
		},
	}
	for name, hurt := range damage {
		ls := append([]string(nil), lines...)
		hurt(ls)
		if _, err := Check(strings.NewReader(strings.Join(ls, "\n") + "\n")); err == nil {
			t.Errorf("%s: damage was not noticed", name)
		}
	}
	// A missing chunk.
	i := find("chunk offset=6000", 0)
	ls := append(append([]string(nil), lines[:i]...), lines[i+1:]...)
	if _, err := Check(strings.NewReader(strings.Join(ls, "\n") + "\n")); err == nil {
		t.Errorf("missing chunk: damage was not noticed")
	}
}

func flip(c byte) string {
	if c == '0' {
		return "1"
	}
	return "0"
}
