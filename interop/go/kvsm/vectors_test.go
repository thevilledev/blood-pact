package kvsm

import (
	"bytes"
	"encoding/hex"
	"flag"
	"os"
	"strconv"
	"strings"
	"testing"
)

var update = flag.Bool("update", false, "rewrite testdata/vectors/kvsm_go.txt")

const (
	goFile    = "../../../testdata/vectors/kvsm_go.txt"
	bloodFile = "../../../testdata/vectors/kvsm_blood.txt"
)

// The stored file is what this package writes today, and it did something
// of everything.
func TestVectorFileIsCurrent(t *testing.T) {
	var buf bytes.Buffer
	if _, err := Write(&buf); err != nil {
		t.Fatal(err)
	}
	if *update {
		if err := os.WriteFile(goFile, buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	stored, err := os.ReadFile(goFile)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stored, buf.Bytes()) {
		t.Fatalf("%s is stale: run `go test ./kvsm -update`", goFile)
	}
	n, err := Replay(string(stored))
	if err != nil {
		t.Fatal(err)
	}
	if n < Entries {
		t.Fatalf("%d lines", n)
	}
	var verdicts [6]int
	repeats := 0
	for _, line := range strings.Split(string(stored), "\n") {
		if !strings.HasPrefix(line, "apply ") {
			continue
		}
		parts := strings.Split(line, " ")
		result, err := hex.DecodeString(parts[4])
		if err != nil {
			t.Fatal(err)
		}
		o, err := DecodeOutcome(result)
		if err != nil {
			t.Fatal(err)
		}
		verdicts[o.Verdict]++
		index, err := strconv.ParseUint(parts[1], 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		if o.Index != index {
			repeats++
		}
	}
	for v, n := range verdicts {
		if n <= 10 {
			t.Errorf("verdict %d was given %d times", v, n)
		}
	}
	if repeats <= 20 {
		t.Errorf("%d repeated writes", repeats)
	}
}

// The log the Blood state machine wrote replays here to the same results,
// digests, snapshots and dump, and its snapshots restore.
func TestBloodVectors(t *testing.T) {
	blood, err := os.ReadFile(bloodFile)
	if err != nil {
		t.Fatal(err)
	}
	n, err := Replay(string(blood))
	if err != nil {
		t.Fatal(err)
	}
	if n < 3000 {
		t.Fatalf("%d lines", n)
	}
}

// A replay can fail: a changed result, digest, snapshot or dump is refused,
// and so is the whole file once the state machine differs in one rule.
func TestReplayRefuses(t *testing.T) {
	blood, err := os.ReadFile(bloodFile)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(string(blood), "\n")
	for _, kind := range []string{"apply ", "digest ", "snapshot ", "dump "} {
		bad := append([]string{}, lines...)
		done := false
		for i, line := range bad {
			if strings.HasPrefix(line, kind) {
				last := "0"
				if strings.HasSuffix(line, "0") {
					last = "1"
				}
				bad[i] = line[:len(line)-1] + last
				done = true
				break
			}
		}
		if !done {
			t.Fatalf("no line of kind %q", kind)
		}
		if _, err := Replay(strings.Join(bad, "\n")); err == nil {
			t.Errorf("a changed %sline was accepted", kind)
		}
	}
	Sabotage = true
	defer func() { Sabotage = false }()
	_, err = Replay(string(blood))
	if err == nil {
		t.Fatal("the sabotaged state machine replayed the Blood log")
	}
	t.Logf("sabotaged: %v", err)
}

func TestCommandRoundTrip(t *testing.T) {
	r := &rng{state: 7}
	for i := uint64(0); i < 2000; i++ {
		data := r.command([]uint64{3, 9}, i)
		c, err := DecodeCommand(data)
		if err != nil {
			continue
		}
		if !bytes.Equal(c.Encode(), data) {
			t.Fatalf("%x encodes back to %x", data, c.Encode())
		}
	}
}
