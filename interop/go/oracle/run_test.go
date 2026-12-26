package oracle

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const etcdInteraction = "../../../testdata/etcd/interaction"

// Run over etcd's own interaction testdata must give back each file byte for
// byte: same env, same output, same file format.
func TestRunReproducesEtcdTestdata(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join(etcdInteraction, "*.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) < 28 {
		t.Fatalf("found only %d files in %s", len(paths), etcdInteraction)
	}
	for _, p := range paths {
		want, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		got, err := Run(string(want))
		if err != nil {
			t.Errorf("%s: %v", filepath.Base(p), err)
			continue
		}
		if got != string(want) {
			t.Errorf("%s: Run output differs from the file (first difference at line %d)",
				filepath.Base(p), firstDiffLine(got, string(want)))
		}
	}
}

// A file with outputs is a script too: the outputs are replaced.
func TestRunIgnoresExistingOutput(t *testing.T) {
	for seed := uint64(0); seed < 20; seed++ {
		script := Generate(seed, Options{})
		file, err := Run(script)
		if err != nil {
			continue
		}
		again, err := Run(file)
		if err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		if again != file {
			t.Fatalf("seed %d: Run(Run(script)) != Run(script)", seed)
		}
	}
}

const boot = "add-nodes 2 voters=(1,2) index=2\n----\n\n"

func TestRunPanicIsAnError(t *testing.T) {
	for name, script := range map[string]string{
		"unknown node":           boot + "campaign 9\n----\n",
		"compact past the log":   boot + "compact 1 9\n----\n",
		"v1 change without op":   boot + "propose-conf-change 1 v1=true\n----\n",
		"lease without quorum":   "add-nodes 1 voters=(1) index=2 read-only=lease-based\n----\n",
		"zero inflight":          "add-nodes 1 voters=(1) index=2 inflight=0\n----\n",
		"remove the only voters": "add-nodes 1 voters=(1) index=2\n----\n\ncampaign 1\n----\n\nstabilize\n----\n\npropose-conf-change 1\nr1\n----\n\nstabilize\n----\n",
	} {
		file, err := Run(script)
		var pe *PanicError
		if !errors.As(err, &pe) {
			t.Errorf("%s: got error %v, want a PanicError", name, err)
			continue
		}
		if file != "" || pe.Value == "" || pe.Stack == "" || pe.Directive == "" {
			t.Errorf("%s: incomplete result: file %q, error %+v", name, file, pe)
		}
	}
}

func TestRunFatalIsAnError(t *testing.T) {
	for name, script := range map[string]string{
		"node count":       "add-nodes many\n----\n",
		"content":          "add-nodes 1 voters=(1) index=2 content=abc\n----\n",
		"zero timeout":     boot + "set-randomized-election-timeout 1 timeout=0\n----\n",
		"transfer target":  boot + "transfer-leadership from=1 to=3\n----\n",
		"message type":     boot + "deliver-msgs 1 type=MsgNope\n----\n",
		"deliver and drop": boot + "deliver-msgs 1 drop=(1)\n----\n",
		"snapshot args":    boot + "send-snapshot 1\n----\n",
		"propose args":     boot + "propose 1 a b\n----\n",
	} {
		_, err := Run(script)
		var fe *FatalError
		if !errors.As(err, &fe) {
			t.Errorf("%s: got error %v, want a FatalError", name, err)
		}
	}
}

// Two nodes that take each other for the leader forward a proposal for ever.
// Run must come back with an error instead of hanging.
func TestRunTimeoutIsAnError(t *testing.T) {
	if raceEnabled {
		t.Skip("stopping a command that spins is a deliberate data race (see session.handle)")
	}
	defer func(d time.Duration) { CommandTimeout = d }(CommandTimeout)
	CommandTimeout = 200 * time.Millisecond
	script := strings.Join([]string{
		"log-level none", "add-nodes 2 voters=(1,2) index=2",
		"send-snapshot 1 2", "send-snapshot 2 1", "stabilize",
		"propose 1 ping", "stabilize",
	}, "\n----\n\n") + "\n----\n"
	_, err := Run(script)
	var te *TimeoutError
	if !errors.As(err, &te) {
		t.Fatalf("got error %v, want a TimeoutError", err)
	}
	if te.Directive != "stabilize" {
		t.Fatalf("timed out in %q, want the last stabilize", te.Directive)
	}
}

// raft prints one warning in protobuf text format, whose whitespace differs
// from binary to binary. Run must not hand out a file with it; with warnings
// hidden the same script is fine.
func TestRunRefusesUnstableOutput(t *testing.T) {
	script := func(level string) string {
		return strings.Join([]string{
			"add-nodes 2 voters=(1) index=2", "campaign 1", "stabilize",
			"send-snapshot 1 2", "log-level " + level, "stabilize",
		}, "\n----\n\n") + "\n----\n"
	}
	_, err := Run(script("warn"))
	var ue *UnstableError
	if !errors.As(err, &ue) {
		t.Fatalf("got error %v, want an UnstableError", err)
	}
	file, err := Run(script("error"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(file, "2->1 MsgAppResp") || strings.Contains(file, UnstableOutput) {
		t.Fatalf("unexpected file:\n%s", file)
	}
}

func TestRunRejectsWhatDatadrivenCannotRead(t *testing.T) {
	long := strings.Repeat("x", MaxLineBytes)
	if _, err := Run(boot + "propose 1 " + long + "\n----\n"); err == nil {
		t.Error("a directive longer than MaxLineBytes was accepted")
	}
	if _, err := Run("subtest foo\n\nsubtest end\n"); err == nil {
		t.Error("a subtest directive was accepted")
	}
	if _, err := Run("add-nodes 1 voters=(1\n----\n"); err == nil {
		t.Error("an unparsable directive was accepted")
	}
}

func TestReason(t *testing.T) {
	_, err1 := Run(boot + "compact 1 9\n----\n")
	_, err2 := Run(boot + "raft-state\n----\n\ncompact 2 17\n----\n")
	if Reason(err1) != Reason(err2) {
		t.Errorf("%q and %q should be one reason", Reason(err1), Reason(err2))
	}
	if want := "panic in compact: compact N is out of bound lastindex(N)"; Reason(err1) != want {
		t.Errorf("got %q, want %q", Reason(err1), want)
	}
}
