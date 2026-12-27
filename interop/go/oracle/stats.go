package oracle

import (
	"fmt"
	"io"
	"regexp"
	"sort"
	"strings"

	"github.com/cockroachdb/datadriven"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/tracker"
)

// Count is how often something occurs over a set of scripts.
type Count struct {
	Total   int // occurrences
	Scripts int // scripts with at least one occurrence
}

// Stats is the coverage report over a range of seeds.
type Stats struct {
	Start      uint64
	Seeds      int
	Kept       int
	Discards   map[string][]uint64 // Reason -> seeds
	Directives []int               // per kept script
	Bytes      []int               // per kept file

	Commands map[string]*Count // directive name
	Options  map[string]*Count // add-nodes arguments
	Changes  map[string]*Count // kinds of conf change proposed
	Levels   map[string]*Count // log level a directive's output is recorded at
	Events   map[string]*Count
}

// tally is one script's share of Stats.
type tally struct {
	commands, options, changes, levels, events map[string]int
}

func newTally() *tally {
	return &tally{
		commands: map[string]int{}, options: map[string]int{}, changes: map[string]int{},
		levels: map[string]int{}, events: map[string]int{},
	}
}

// Collect produces seeds start..start+n-1 and reports what they cover.
//
// Commands, options and conf change kinds are counted from the scripts.
// Events are counted by running every kept script a second time with the log
// level pinned to DEBUG and reading raft's own log lines and the env's state
// after each command. The log level changes nothing but the output, so this
// counts what happened, including in the parts of a script that run at a
// quieter level and do not show it in the corpus file.
func Collect(start uint64, n int, opts Options) *Stats {
	st := &Stats{
		Start: start, Seeds: n,
		Discards: map[string][]uint64{},
		Commands: map[string]*Count{}, Options: map[string]*Count{}, Changes: map[string]*Count{},
		Levels: map[string]*Count{}, Events: map[string]*Count{},
	}
	errs := make([]error, n)
	sizes := make([]int, n)
	tallies := make([]*tally, n)
	parallel(n, func(i int) {
		r := Produce(start+uint64(i), opts)
		errs[i], sizes[i] = r.Err, len(r.File)
		if r.Err != nil {
			return
		}
		t, err := analyze(r.Script)
		if err != nil {
			// The second run is the same computation as the first.
			panic(fmt.Sprintf("oracle: seed %d ran once and then failed: %v", r.Seed, err))
		}
		tallies[i] = t
	})
	merge := func(dst map[string]*Count, src map[string]int) {
		for k, v := range src {
			c := dst[k]
			if c == nil {
				c = &Count{}
				dst[k] = c
			}
			c.Total += v
			c.Scripts++
		}
	}
	for i, err := range errs {
		if err != nil {
			reason := Reason(err)
			st.Discards[reason] = append(st.Discards[reason], start+uint64(i))
			continue
		}
		st.Kept++
		st.Bytes = append(st.Bytes, sizes[i])
		t := tallies[i]
		total := 0
		for _, c := range t.commands {
			total += c
		}
		st.Directives = append(st.Directives, total)
		merge(st.Commands, t.commands)
		merge(st.Options, t.options)
		merge(st.Changes, t.changes)
		merge(st.Levels, t.levels)
		merge(st.Events, t.events)
	}
	return st
}

// Every event the report knows, in the order it is printed. An event that
// never occurs is printed with a zero.
var eventOrder []string

type lineEvent struct {
	name string
	re   *regexp.Regexp
}

func ev(name, pattern string) lineEvent {
	eventOrder = append(eventOrder, name)
	return lineEvent{name, regexp.MustCompile(pattern)}
}

func stateEvent(name string) string {
	eventOrder = append(eventOrder, name)
	return name
}

// Events recognised from a line of DEBUG output.
var lineEvents = []lineEvent{
	ev("leader elected", `INFO \d+ became leader at term`),
	ev("became candidate", `INFO \d+ became candidate at term`),
	ev("became pre-candidate (prevote)", `INFO \d+ became pre-candidate at term`),
	ev("vote granted", `cast MsgVote for`),
	ev("pre-vote granted", `cast MsgPreVote for`),
	ev("vote rejected", `rejected MsgVote from`),
	ev("pre-vote rejected", `rejected MsgPreVote from`),
	ev("vote ignored, leader lease not expired (checkquorum)", `lease is not expired`),
	ev("leader stepped down, quorum not active (checkquorum)", `stepped down to follower since quorum is not active`),
	ev("message with higher term received", `message with higher term from`),
	ev("message with lower term ignored", `with lower term`),
	ev("campaign refused: unpromotable", `is unpromotable and can not campaign`),
	ev("campaign refused: unapplied conf change", `cannot campaign at term \d+ since there are still pending configuration changes`),
	ev("MsgHup ignored: already leader", `ignoring MsgHup because already leader`),

	ev("Ready with committed entries", `CommittedEntries:`),
	ev("MsgApp rejected by follower", `rejected MsgApp \[logterm`),
	ev("MsgAppResp rejection handled by leader", `received MsgAppResp\(rejected`),
	ev("log conflict found, suffix replaced", `found conflict at index`),
	ev("proposal forwarded to leader (MsgProp sent)", `\d+->\d+ MsgProp `),
	ev("proposal dropped: no leader", `no leader at term \d+; dropping proposal`),
	ev("proposal dropped: leadership transfer in progress", `is in progress; dropping proposal`),

	ev("conf change turned into empty entry by leader", `ignoring conf change`),
	ev("automatic leave of joint config initiated", `initiating automatic transition out of joint configuration`),
	ev("automatic leave of joint config deferred", `not initiating automatic transition out of joint configuration`),

	ev("snapshot sent by raft (MsgSnap from leader)", `sent snapshot\[index`),
	ev("snapshot not sent: follower not recently active", `ignore sending snapshot to`),
	ev("snapshot restored", `\[commit: \d+\] restored snapshot \[index`),
	ev("snapshot ignored (stale)", `\[commit: \d+\] ignored snapshot \[index`),
	ev("snapshot fast-forwarded commit", `fast-forwarded commit to snapshot`),
	ev("snapshot refused: receiver not in its ConfState", `attempted to restore snapshot but it is not in the ConfState`),
	ev("follower left StateSnapshot via MsgAppResp", `recovered from needing snapshot`),

	ev("leadership transfer started", `starts to transfer leadership to`),
	ev("MsgTimeoutNow sent", `sent MsgTimeoutNow to|sends MsgTimeoutNow to`),
	ev("MsgTimeoutNow ignored", `ignored MsgTimeoutNow from`),
	ev("leadership transfer replaced by another", `abort previous transferring leadership`),
	ev("leadership transfer request dropped: no leader", `dropping leader transfer msg`),
	ev("leadership transfer to learner refused", `is learner\. Ignored transferring leadership`),

	ev("leader forgotten (forget-leader)", `forgetting leader`),
	ev("forget-leader ignored (read-only lease-based)", `ignoring MsgForgetLeader due to ReadOnlyLeaseBased`),
	ev("unreachable report moved follower to probing", `because it is unreachable`),
	ev("message dropped (deliver-msgs drop=)", `(?m)^\s*dropped: `),
	ev("step error: peer not found", `raft: cannot step as peer not found`),
	ev("step error: local message from peer", `raft: cannot step raft local message`),
	ev("append thread processed a write (async)", `MsgStorageAppend Term`),
	ev("apply thread processed entries (async)", `MsgStorageApply Term`),
}

// Events recognised otherwise: from several lines, or from the env's state.
var (
	evTransferDone  = stateEvent("leadership transfer completed (transferee elected)")
	evSwitched      = stateEvent("configuration switched after start (applied or restored)")
	evJointEntered  = stateEvent("joint config entered (per node)")
	evJointLeft     = stateEvent("joint config left (per node)")
	evDropped       = stateEvent("propose/propose-conf-change answered \"raft proposal dropped\"")
	evTwoLeaders    = stateEvent("two leaders at once, in different terms (commands ending so)")
	evLeaderOutside = stateEvent("leader not in its own config (commands ending so)")
	evSnapshotState = stateEvent("follower in StateSnapshot (commands ending so)")
	evInflightFull  = stateEvent("inflight window full (commands ending so)")
	evPaused        = stateEvent("replication to a follower paused (commands ending so)")
	evLeaderAtEnd   = stateEvent("script ends with a leader")
	evNoMessages    = stateEvent("deliver-msgs found no messages")
	evErrorOutput   = stateEvent("command answered with an env error")
)

var (
	switchedRe   = regexp.MustCompile(`INFO (\d+) switched to configuration (.*)`)
	timeoutNowRe = regexp.MustCompile(`INFO (\d+) \[term (\d+)\] received MsgTimeoutNow from`)
	leaderRe     = regexp.MustCompile(`INFO (\d+) became leader at term (\d+)`)
)

// envErrors are the outputs with which the env (not raft) turns a command
// down. "raft proposal dropped" is counted separately.
var envErrors = []string{
	"unknown command",
	"log levels must be either of",
	"index must be specified as > 1 due to bootstrap",
	"invalid read-only option",
	"v1 conf change can only have one operation and no transition",
	"unknown transition",
	"unknown input",
	"strconv.ParseBool",
	"requested index is unavailable due to compaction",
	"can't apply snapshot and entries at the same time",
	"requested index is older than the existing snapshot",
}

// analyze runs script with the log level pinned to DEBUG and counts.
func analyze(script string) (*tally, error) {
	s := newSession()
	t := newTally()
	level := "DEBUG"
	joint := map[string]bool{}      // node -> its config is joint
	transfer := map[string]string{} // node -> term it would lead after MsgTimeoutNow
	levelOf := func(name string) (string, bool) {
		for _, l := range levelNames {
			if strings.EqualFold(l, name) {
				return strings.ToUpper(l), true
			}
		}
		return "", false
	}

	_, err := rewrite(script, func(d *datadriven.TestData, directive string) (string, error) {
		t.commands[d.Cmd]++
		effective := level
		run := *d
		switch d.Cmd {
		case "log-level":
			if len(d.CmdArgs) > 0 {
				if l, ok := levelOf(d.CmdArgs[0].Key); ok {
					t.levels[level]++
					level = l
					return "ok\n", nil // not run: the shadow env stays at DEBUG
				}
			}
		case "stabilize":
			run.CmdArgs = nil
			for _, a := range d.CmdArgs {
				if a.Key == "log-level" && len(a.Vals) == 1 {
					if l, ok := levelOf(a.Vals[0]); ok {
						effective = l
						continue
					}
				}
				run.CmdArgs = append(run.CmdArgs, a)
			}
		case "add-nodes":
			for _, a := range d.CmdArgs[1:] {
				switch a.Key {
				case "voters", "learners", "index", "inflight", "max-committed-size-per-ready":
					t.options[a.Key]++
				default:
					t.options[a.String()]++
				}
			}
		case "propose-conf-change":
			t.changes[changeKind(d)]++
			if !strings.HasPrefix(changeKind(d), "malformed") {
				for _, tok := range strings.Fields(d.Input) {
					t.changes["operation "+map[byte]string{
						'v': "v (add voter / promote)", 'l': "l (add learner / demote)",
						'r': "r (remove)", 'u': "u (update)",
					}[tok[0]]]++
				}
			}
		}
		t.levels[effective]++

		out, err := s.handle(&run, directive)
		if err != nil {
			return "", err
		}

		for _, e := range lineEvents {
			t.events[e.name] += len(e.re.FindAllStringIndex(out, -1))
		}
		for _, m := range switchedRe.FindAllStringSubmatch(out, -1) {
			id, now := m[1], strings.Contains(m[2], "&&")
			was, known := joint[id]
			joint[id] = now
			if d.Cmd == "add-nodes" {
				continue
			}
			t.events[evSwitched]++
			if known && !was && now {
				t.events[evJointEntered]++
			}
			if known && was && !now {
				t.events[evJointLeft]++
			}
		}
		// Leadership transfers, in the order the lines appear.
		for _, line := range strings.Split(out, "\n") {
			if m := timeoutNowRe.FindStringSubmatch(line); m != nil {
				var term int
				fmt.Sscan(m[2], &term)
				transfer[m[1]] = fmt.Sprint(term + 1)
			} else if m := leaderRe.FindStringSubmatch(line); m != nil {
				if transfer[m[1]] == m[2] {
					t.events[evTransferDone]++
				}
				delete(transfer, m[1])
			}
		}
		if (d.Cmd == "propose" || d.Cmd == "propose-conf-change") && strings.Contains(out, raft.ErrProposalDropped.Error()) {
			t.events[evDropped]++
		}
		if d.Cmd == "deliver-msgs" && out == "no messages\n" {
			t.events[evNoMessages]++
		}
		lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
		for _, e := range envErrors {
			// An error is the last thing a command writes.
			if strings.HasPrefix(lines[len(lines)-1], e) {
				t.events[evErrorOutput]++
				t.events["  "+e]++
				break
			}
		}

		leaders := 0
		for i := range s.env.Nodes {
			st := s.env.Nodes[i].Status()
			if st.RaftState != raft.StateLeader {
				continue
			}
			leaders++
			if !isVoter(st) {
				if _, learner := st.Config.Learners[st.ID]; !learner {
					t.events[evLeaderOutside]++
				}
			}
			var snap, full, paused bool
			for id, pr := range st.Progress {
				if id == st.ID {
					continue
				}
				snap = snap || pr.State == tracker.StateSnapshot
				full = full || (pr.State == tracker.StateReplicate && pr.Inflights.Full())
				paused = paused || pr.IsPaused()
			}
			for name, on := range map[string]bool{evSnapshotState: snap, evInflightFull: full, evPaused: paused} {
				if on {
					t.events[name]++
				}
			}
		}
		if leaders > 1 {
			t.events[evTwoLeaders]++
		}
		return out, nil
	})
	if err != nil {
		return nil, err
	}
	for i := range s.env.Nodes {
		if s.env.Nodes[i].Status().RaftState == raft.StateLeader {
			t.events[evLeaderAtEnd] = 1
		}
	}
	for k, v := range t.events {
		if v == 0 {
			delete(t.events, k)
		}
	}
	return t, nil
}

// changeKind classifies a propose-conf-change directive by how it asks for
// the change.
func changeKind(d *datadriven.TestData) string {
	v1, transition := false, "auto"
	for _, a := range d.CmdArgs[1:] {
		for _, v := range a.Vals {
			switch a.Key {
			case "v1":
				switch v {
				case "true":
					v1 = true
				case "false":
				default:
					return "malformed (answered with an error)"
				}
			case "transition":
				transition = v
			}
		}
	}
	toks := strings.Fields(d.Input)
	for _, tok := range toks {
		if len(tok) < 2 || !strings.ContainsRune("vlru", rune(tok[0])) {
			return "malformed (answered with an error)"
		}
	}
	switch {
	case transition != "auto" && transition != "explicit" && transition != "implicit":
		return "malformed (answered with an error)"
	case v1 && (len(toks) != 1 || transition != "auto"):
		return "malformed (answered with an error)"
	case v1:
		return "v1 (ConfChange, one operation)"
	case len(toks) == 0 && transition == "auto":
		return "v2 leave joint (no operations)"
	case transition == "explicit":
		return fmt.Sprintf("v2 joint, transition=explicit, %s", opsLabel(len(toks)))
	case transition == "implicit":
		return fmt.Sprintf("v2 joint, transition=implicit, %s", opsLabel(len(toks)))
	case len(toks) == 1:
		return "v2 simple (auto, one operation)"
	default:
		return "v2 joint, auto (two or more operations)"
	}
}

func opsLabel(n int) string {
	switch n {
	case 0:
		return "no operations"
	case 1:
		return "one operation"
	default:
		return "two or more operations"
	}
}

// Write prints the report.
func (st *Stats) Write(w io.Writer) {
	discarded := st.Seeds - st.Kept
	fmt.Fprintf(w, "seeds %d..%d: %d generated, %d kept, %d discarded (%.2f%%)\n",
		st.Start, st.Start+uint64(st.Seeds)-1, st.Seeds, st.Kept, discarded, pct(discarded, st.Seeds))
	if st.Kept == 0 {
		return
	}
	d := append([]int(nil), st.Directives...)
	b := append([]int(nil), st.Bytes...)
	sort.Ints(d)
	sort.Ints(b)
	q := func(xs []int, p float64) int { return xs[int(p*float64(len(xs)-1))] }
	sum := 0
	for _, x := range b {
		sum += x
	}
	fmt.Fprintf(w, "directives per script: min %d, 25%% %d, median %d, 75%% %d, max %d\n",
		d[0], q(d, 0.25), q(d, 0.5), q(d, 0.75), d[len(d)-1])
	fmt.Fprintf(w, "bytes per file:        min %d, 25%% %d, median %d, 75%% %d, max %d, mean %d\n",
		b[0], q(b, 0.25), q(b, 0.5), q(b, 0.75), b[len(b)-1], sum/len(b))

	fmt.Fprintf(w, "\ndiscarded seeds, by reason:\n")
	if len(st.Discards) == 0 {
		fmt.Fprintf(w, "  none\n")
	}
	reasons := make([]string, 0, len(st.Discards))
	for r := range st.Discards {
		reasons = append(reasons, r)
	}
	sort.Slice(reasons, func(i, j int) bool {
		if a, b := len(st.Discards[reasons[i]]), len(st.Discards[reasons[j]]); a != b {
			return a > b
		}
		return reasons[i] < reasons[j]
	})
	for _, r := range reasons {
		seeds := st.Discards[r]
		show := seeds
		more := ""
		if len(show) > 5 {
			show, more = show[:5], ", ..."
		}
		parts := make([]string, len(show))
		for i, s := range show {
			parts[i] = fmt.Sprint(s)
		}
		fmt.Fprintf(w, "  %4d  %s  (seeds %s%s)\n", len(seeds), r, strings.Join(parts, ", "), more)
	}

	table := func(title string, m map[string]*Count, order []string) {
		fmt.Fprintf(w, "\n%-64s %9s %8s %7s\n", title, "total", "scripts", "% of")
		if order == nil {
			for k := range m {
				order = append(order, k)
			}
			sort.Slice(order, func(i, j int) bool {
				if a, b := m[order[i]].Total, m[order[j]].Total; a != b {
					return a > b
				}
				return order[i] < order[j]
			})
		}
		for _, k := range order {
			c := m[k]
			if c == nil {
				c = &Count{}
			}
			fmt.Fprintf(w, "  %-62s %9d %8d %6.1f%%\n", k, c.Total, c.Scripts, pct(c.Scripts, st.Kept))
		}
	}
	table("command", st.Commands, nil)
	table("add-nodes argument", st.Options, nil)
	table("propose-conf-change", st.Changes, nil)
	table("log level the output is recorded at (directives)", st.Levels, nil)
	order := append([]string(nil), eventOrder...)
	var errs []string
	for k := range st.Events {
		if strings.HasPrefix(k, "  ") {
			errs = append(errs, k)
		}
	}
	sort.Strings(errs)
	table("event", st.Events, append(order, errs...))
	fmt.Fprint(w, Unreachable)
}

// Unreachable lists what the interaction env gives no way to exercise, so no
// script can cover it.
const Unreachable = `
not reachable through the interaction env:
  ReadIndex                      no command. read-only=safe is the default and changes nothing;
                                 read-only=lease-based is visible only through forget-leader.
  ReportSnapshot (MsgSnapStatus) no command; a follower leaves StateSnapshot only via MsgAppResp.
  restart, crash, lost storage   no command; nodes live for the whole script.
  add-nodes content=...          the env scans it into a []byte, which datadriven cannot do: t.Fatal.
  MaxSizePerMsg, MaxUncommittedEntriesSize, MaxInflightBytes, DisableProposalForwarding,
  ElectionTick, HeartbeatTick    fixed by the env (no limit, no limit, no limit, false, 3, 1).
`

func pct(a, b int) float64 {
	if b == 0 {
		return 0
	}
	return 100 * float64(a) / float64(b)
}
