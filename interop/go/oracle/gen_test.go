package oracle

import (
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	corpusDir  = "../../../testdata/oracle"
	corpusSize = 200
)

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return def
}

// The checked-in corpus must be exactly what the generator and real etcd raft
// produce today: the first 200 seeds, counting from 0, whose script runs.
func TestCorpusIsCurrent(t *testing.T) {
	kept, _ := Corpus(0, corpusSize, true, Options{})
	diffs, err := CheckCorpus(corpusDir, kept)
	if err != nil {
		t.Fatalf("%v (regenerate with: go run ./cmd/oracle -seed 0 -n %d -fill -out ../../testdata/oracle)", err, corpusSize)
	}
	for _, d := range diffs {
		t.Error(d)
	}
	if len(diffs) > 0 {
		t.Fatalf("%s is stale; regenerate with: go run ./cmd/oracle -seed 0 -n %d -fill -out ../../testdata/oracle", corpusDir, corpusSize)
	}
}

// The same seed must give the same script every time, and the same script
// the same file (or the same failure) every time. raft's election timeout is
// random; this is the proof that none of it reaches the output.
//
// ORACLE_SEEDS and ORACLE_RUNS set how many seeds are tried and how often
// each script is run; the defaults keep `go test` quick. The full run is
//
//	ORACLE_SEEDS=5000 ORACLE_RUNS=5 go test ./oracle -run TestDeterminism
func TestDeterminism(t *testing.T) {
	seeds, runs := envInt("ORACLE_SEEDS", 400), envInt("ORACLE_RUNS", 3)
	if testing.Short() {
		seeds = 100
	}
	start := uint64(envInt("ORACLE_SEED_START", 0))
	if runs < 3 {
		t.Fatalf("ORACLE_RUNS=%d: need at least 3 runs", runs)
	}
	type outcome struct {
		problem string
		failed  bool
	}
	outcomes := make([]outcome, seeds)
	parallel(seeds, func(i int) {
		seed := start + uint64(i)
		script := Generate(seed, Options{})
		if again := Generate(seed, Options{}); again != script {
			outcomes[i].problem = "Generate returned two different scripts"
			return
		}
		first, firstErr := Run(script)
		outcomes[i].failed = firstErr != nil
		for run := 2; run <= runs; run++ {
			file, err := Run(script)
			switch {
			case (err == nil) != (firstErr == nil), err != nil && err.Error() != firstErr.Error():
				outcomes[i].problem = "run 1 ended with error " + errString(firstErr) + ", run " + strconv.Itoa(run) + " with " + errString(err)
				return
			case file != first:
				outcomes[i].problem = "run 1 and run " + strconv.Itoa(run) + " differ at line " + strconv.Itoa(firstDiffLine(first, file))
				return
			}
		}
	})
	failed := 0
	for i, o := range outcomes {
		if o.problem != "" {
			t.Errorf("seed %d: %s", start+uint64(i), o.problem)
		}
		if o.failed {
			failed++
		}
	}
	t.Logf("seeds %d..%d: 2 generations and %d runs each; %d seeds discarded (%.2f%%)",
		start, start+uint64(seeds)-1, runs, failed, pct(failed, seeds))
}

func errString(err error) string {
	if err == nil {
		return "none"
	}
	return strconv.Quote(err.Error())
}

// Without the set-randomized-election-timeout lines the same scripts are not
// reproducible. This is what TestDeterminism would look like if the
// generator's precaution did nothing: it shows the test can fail.
func TestRandomTimeoutShowsWithoutThePrecaution(t *testing.T) {
	seeds := 300
	if testing.Short() {
		seeds = 100
	}
	// Once a run departs from what the generator saw, the script is no
	// longer protected against commands that do not terminate.
	defer func(d time.Duration) { CommandTimeout = d }(CommandTimeout)
	CommandTimeout = 500 * time.Millisecond
	differing := make([]bool, seeds)
	parallel(seeds, func(i int) {
		var kept []string
		for _, block := range strings.Split(Generate(uint64(i), Options{}), "\n\n") {
			if !strings.HasPrefix(block, "set-randomized-election-timeout ") {
				kept = append(kept, block)
			}
		}
		script := strings.Join(kept, "\n\n")
		first, firstErr := Run(script)
		for run := 0; run < 4; run++ {
			if file, err := Run(script); file != first || (err == nil) != (firstErr == nil) {
				differing[i] = true
			}
		}
	})
	n := 0
	for _, d := range differing {
		if d {
			n++
		}
	}
	t.Logf("%d of %d scripts give different output from run to run once the timeout lines are removed", n, seeds)
	if n == 0 {
		t.Fatal("removing the timeout lines changed nothing; the determinism test proves nothing")
	}
}

func TestScriptShape(t *testing.T) {
	for seed := uint64(0); seed < 200; seed++ {
		script := Generate(seed, Options{MaxBytes: -1})
		n := strings.Count(script, "----\n")
		if n < 10 || n > 150 {
			t.Errorf("seed %d: %d directives, want 10..150", seed, n)
		}
		// Every tick is preceded by the timeout for the same node.
		blocks := strings.Split(script, "\n\n")
		for i, b := range blocks {
			line, _, _ := strings.Cut(b, "\n")
			f := strings.Fields(line)
			if f[0] != "tick-election" && f[0] != "tick-heartbeat" {
				continue
			}
			if i == 0 || !strings.HasPrefix(blocks[i-1], "set-randomized-election-timeout "+f[1]+" timeout=") {
				t.Errorf("seed %d: %q is not preceded by its timeout", seed, line)
			}
		}
		small := Generate(seed, Options{MinCommands: 5, MaxCommands: 8})
		if n := strings.Count(small, "----\n"); n < 5 || n > 8 {
			t.Errorf("seed %d: %d directives, want 5..8", seed, n)
		}
	}
}

// Coverage over a few hundred seeds: prints the report (go test -v) and
// fails if something the corpus is meant to exercise never happens.
func TestCoverage(t *testing.T) {
	seeds := envInt("ORACLE_SEEDS", 400)
	if testing.Short() {
		seeds = 100
	}
	st := Collect(0, seeds, Options{})
	var b strings.Builder
	st.Write(&b)
	t.Logf("\n%s", b.String())

	if discarded := seeds - st.Kept; discarded*10 > seeds {
		t.Errorf("%d of %d seeds discarded, want under 10%%", discarded, seeds)
	}
	for _, cmd := range []string{
		"add-nodes", "campaign", "compact", "deliver-msgs", "forget-leader", "log-level",
		"process-append-thread", "process-apply-thread", "process-ready", "propose",
		"propose-conf-change", "raft-log", "raft-state", "report-unreachable", "send-snapshot",
		"set-randomized-election-timeout", "stabilize", "status", "tick-election", "tick-heartbeat",
		"transfer-leadership",
	} {
		if st.Commands[cmd] == nil {
			t.Errorf("command %s is never generated", cmd)
		}
	}
	for _, opt := range []string{
		"voters", "learners", "index", "inflight", "max-committed-size-per-ready",
		"prevote=true", "checkquorum=true", "async-storage-writes=true", "step-down-on-removal=true",
		"disable-conf-change-validation=true", "read-only=lease-based", "read-only=safe",
	} {
		if st.Options[opt] == nil {
			t.Errorf("add-nodes argument %s is never generated", opt)
		}
	}
	for _, event := range []string{
		"leader elected",
		"became pre-candidate (prevote)",
		"leader stepped down, quorum not active (checkquorum)",
		"Ready with committed entries",
		"log conflict found, suffix replaced",
		"snapshot sent by raft (MsgSnap from leader)",
		"snapshot restored",
		"MsgTimeoutNow sent",
		"leader forgotten (forget-leader)",
		"unreachable report moved follower to probing",
		"message dropped (deliver-msgs drop=)",
		"append thread processed a write (async)",
		evTransferDone, evSwitched, evJointEntered, evJointLeft, evDropped, evLeaderOutside, evInflightFull,
	} {
		if st.Events[event] == nil {
			t.Errorf("event %q never occurs in %d seeds", event, seeds)
		}
	}
	if c := st.Events["leader elected"]; c != nil && c.Scripts*10 < st.Kept*8 {
		t.Errorf("only %d of %d scripts elect a leader", c.Scripts, st.Kept)
	}
}
