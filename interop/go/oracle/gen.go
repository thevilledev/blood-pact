package oracle

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"

	"github.com/cockroachdb/datadriven"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/confchange"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/rafttest"
	"go.etcd.io/raft/v3/tracker"
)

// Options tunes Generate. The zero value gives the defaults.
type Options struct {
	// MinCommands and MaxCommands bound the number of directives in a
	// script. Defaults: 10 and 150.
	MinCommands int
	MaxCommands int
	// MaxBytes is the size at which a script stops growing: once the file
	// (script and outputs) is this large, no further commands are added
	// apart from the closing ones. Negative means no limit. Default: 64 KiB.
	MaxBytes int
}

func (o Options) maxBytes() int {
	switch {
	case o.MaxBytes == 0:
		return 64 << 10
	case o.MaxBytes < 0:
		return int(^uint(0) >> 1)
	}
	return o.MaxBytes
}

func (o Options) bounds() (lo, hi int) {
	lo, hi = o.MinCommands, o.MaxCommands
	if lo <= 0 {
		lo = 10
	}
	if hi <= 0 {
		hi = 150
	}
	if hi < lo {
		hi = lo
	}
	return lo, hi
}

// maxNodeID caps how many nodes a script creates.
const maxNodeID = 7

// Generate returns a random interaction script, deterministic in seed. The
// script is a data-driven file with empty outputs; pass it to Run to obtain
// the outputs.
//
// The generator drives a live InteractionEnv while it writes the script, so
// each command is chosen with the cluster's actual state in view: who leads,
// which messages are in flight, what the current configuration is, how far
// each log can be compacted. That is what lets a typical script elect a
// leader and make progress, and it lets the generator stay away from commands
// that are known to panic (a node that does not exist, compaction past the
// applied index, a configuration change that cannot be applied). If a command
// panics all the same, the script ends with that command and Run reports the
// panic; callers discard the seed.
//
// Determinism. etcd raft draws its randomized election timeout from
// crypto/rand on every reset, and reads it in exactly one place: tickElection
// (via pastElectionTimeout). The env's tick-election and tick-heartbeat run
// ElectionTick (3) and HeartbeatTick (1) ticks. The generator therefore puts
//
//	set-randomized-election-timeout <node> timeout=<T>
//
// immediately before every tick command, with T in the range raft itself
// uses, [ElectionTick, 2*ElectionTick-1]. Inside the tick command the value
// read is T until the node resets; a reset draws a fresh random timeout of at
// least ElectionTick and zeroes electionElapsed, and at most ElectionTick-1
// ticks of the command remain, so the random value is never reached. Nothing
// else observes it.
//
// The other thing that is not reproducible, a warning raft prints in protobuf
// text format, is kept out of the output by running the command that
// triggers it with warnings hidden; see UnstableOutput.
func Generate(seed uint64, opts Options) string {
	lo, hi := opts.bounds()
	g := &gen{
		rng:      rand.New(rand.NewPCG(seed, 0x6f7261636c65)), // "oracle"
		s:        newSession(),
		max:      hi,
		maxBytes: opts.maxBytes(),
	}
	span := hi - lo
	switch r := g.rng.Float64(); {
	case r < 0.45:
		g.target = lo + g.intn(span/5+1)
	case r < 0.80:
		g.target = lo + span/5 + g.intn(span*2/5+1)
	default:
		g.target = lo + span*3/5 + g.intn(span-span*3/5+1)
	}
	g.setup()
	// Most scripts close by letting the cluster settle and printing where it
	// ended up.
	if g.chance(0.6) {
		g.target -= 2
		for !g.done() {
			g.step()
		}
		g.emit("stabilize")
		g.emit("raft-state")
		if g.N() > 0 && g.chance(0.5) {
			g.emit(fmt.Sprintf("raft-log %d", g.anyNode()))
		}
	} else {
		for !g.done() {
			g.step()
		}
	}
	return g.text()
}

type gen struct {
	rng    *rand.Rand
	s      *session
	script []directive
	// n counts directives written; target is where the script aims to end,
	// max is where it must.
	n, target, max int
	// bytes is the size of the file so far, maxBytes where it stops growing.
	bytes, maxBytes int
	// stop is set when a command panicked: the script ends with it.
	stop bool
	// full is set when the script must not grow any further.
	full bool
	// last is the output of the most recent command.
	last string

	base     nodeOpts // config options of the script's nodes
	boot     string   // bootstrap arguments shared by every bootstrapped node
	bootIdx  int      // bootstrap snapshot index, 0 if the script has none
	members  int      // ids 1..members are named in the bootstrap config
	maxNodes int
	baseLvl  string // log level the script keeps returning to
	lvl      string // current log level
	props    int

	// Config the leader will have once every conf change proposed so far has
	// been applied. Only maintained when conf change validation is disabled;
	// see actConfChange.
	simOK   bool
	simLead int
	simTerm uint64
	sim     tracker.Config
}

func (g *gen) done() bool {
	return g.stop || g.full || g.n >= g.target || g.n >= g.max || g.bytes >= g.maxBytes
}

func (g *gen) intn(n int) int { return g.rng.IntN(n) }

func (g *gen) chance(p float64) bool { return g.rng.Float64() < p }

func (g *gen) pick(ids []int) int { return ids[g.intn(len(ids))] }

// emit appends one directive to the script and runs it. It returns false if
// nothing was run, or if the command panicked.
func (g *gen) emit(line string, input ...string) bool {
	if g.stop || g.full || g.n >= g.max {
		return false
	}
	out, ok := g.exec(line, input)
	if !ok {
		return false
	}
	if strings.Contains(out, UnstableOutput) {
		// The command made raft log a line whose exact bytes depend on the
		// binary (see UnstableOutput). It is a warning, so run the command
		// with warnings hidden instead: what raft does stays in the script,
		// the unstable text stays out of the file.
		g.undo()
		if i := strings.Index(line, " log-level="); i >= 0 {
			// stabilize with a log level of its own.
			line = line[:i] + " log-level=error"
			if out, ok = g.exec(line, input); !ok {
				return false
			}
		} else {
			if g.n+3 > g.max {
				g.full = true
				return false
			}
			g.exec("log-level error", nil)
			if out, ok = g.exec(line, input); !ok {
				return false
			}
			g.exec("log-level "+g.lvl, nil)
		}
	}
	g.last = out
	for _, msg := range fatalOutputs {
		if strings.Contains(out, msg) {
			// The env returned from Ready handling early. The node is left
			// with an accepted Ready that is never advanced (or, with async
			// storage writes, a storage ack that never comes), and the next
			// Ready on it panics. The output of this command is still good:
			// end the script here.
			g.full = true
		}
	}
	return true
}

// directive is one command of the script, as written and as parsed.
type directive struct {
	text string // the directive line, its input and the separator
	line string
	data datadriven.TestData
	out  int // length of its output
}

// exec writes one directive to the script and runs it.
func (g *gen) exec(line string, input []string) (string, bool) {
	cmd, args, err := datadriven.ParseLine(line)
	if err != nil || cmd == "" {
		panic(fmt.Sprintf("oracle: generated an unparsable directive %q: %v", line, err))
	}
	var text strings.Builder
	text.WriteString(line)
	text.WriteByte('\n')
	for _, in := range input {
		text.WriteString(in)
		text.WriteByte('\n')
	}
	text.WriteString("----\n")
	d := directive{
		text: text.String(),
		line: line,
		data: datadriven.TestData{
			Pos:     fmt.Sprintf("directive %d", g.n+1),
			Cmd:     cmd,
			CmdArgs: args,
			Input:   strings.TrimSpace(strings.Join(input, "\n")),
		},
	}
	out, err := g.s.handle(&d.data, line)
	d.out = len(out)
	g.script = append(g.script, d)
	g.n++
	// Roughly the size Run will return: the directive, its output and the
	// blank line after it.
	g.bytes += len(d.text) + d.out + 1
	if err != nil {
		g.stop = true
		return "", false
	}
	return out, true
}

// undo takes the last directive back. An env cannot be rewound, so the
// directives before it are run again in a fresh one; they are deterministic.
func (g *gen) undo() {
	last := g.script[len(g.script)-1]
	g.script = g.script[:len(g.script)-1]
	g.n--
	g.bytes -= len(last.text) + last.out + 1
	g.s = newSession()
	for i := range g.script {
		if _, err := g.s.handle(&g.script[i].data, g.script[i].line); err != nil {
			panic(fmt.Sprintf("oracle: directive %d ran once and then failed: %v", i+1, err))
		}
	}
}

// text is the script written so far.
func (g *gen) text() string {
	var b strings.Builder
	for i, d := range g.script {
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(d.text)
	}
	return b.String()
}

// fatalOutputs are the errors the env's storage handling can return.
var fatalOutputs = []string{
	"can't apply snapshot and entries at the same time",
	raft.ErrSnapOutOfDate.Error(),
}

// ---- cluster state ----------------------------------------------------------

// N is the number of nodes created so far; their ids are 1..N.
func (g *gen) N() int { return len(g.s.env.Nodes) }

func (g *gen) node(id int) *rafttest.Node { return &g.s.env.Nodes[id-1] }

func (g *gen) st(id int) raft.Status { return g.node(id).Status() }

func (g *gen) anyNode() int { return 1 + g.intn(g.N()) }

// leader returns the leader with the highest term, or 0.
func (g *gen) leader() int {
	best, bestTerm := 0, uint64(0)
	for id := 1; id <= g.N(); id++ {
		st := g.st(id)
		if st.RaftState == raft.StateLeader && st.GetTerm() >= bestTerm {
			best, bestTerm = id, st.GetTerm()
		}
	}
	return best
}

func ids(m map[uint64]struct{}) []int {
	out := make([]int, 0, len(m))
	for id := range m {
		out = append(out, int(id))
	}
	sort.Ints(out)
	return out
}

func isVoter(st raft.Status) bool {
	_, ok := st.Config.Voters.IDs()[st.ID]
	return ok
}

// candidates lists the existing nodes that are voters in their own view and
// not leading.
func (g *gen) candidates() []int {
	var out []int
	for id := 1; id <= g.N(); id++ {
		if st := g.st(id); isVoter(st) && st.RaftState != raft.StateLeader {
			out = append(out, id)
		}
	}
	return out
}

func isStorageResp(m *pb.Message) bool {
	return m.GetType() == pb.MsgStorageAppendResp || m.GetType() == pb.MsgStorageApplyResp
}

// droppable mirrors the env: deliver-msgs never drops local messages.
func droppable(m *pb.Message) bool {
	return m.GetFrom() != m.GetTo() && !raft.IsLocalMsgTarget(m.GetFrom()) && !raft.IsLocalMsgTarget(m.GetTo())
}

// quiet reports whether node id has nothing in its log beyond what it has
// applied, and nothing on the way there.
func (g *gen) quiet(id int) bool {
	n := g.node(id)
	if n.HasReady() || len(n.AppendWork) > 0 || len(n.ApplyWork) > 0 {
		return false
	}
	for _, m := range g.s.env.Messages {
		if int(m.GetTo()) == id && (isStorageResp(m) || m.GetType() == pb.MsgProp) {
			return false
		}
	}
	last, err := n.Storage.LastIndex()
	return err == nil && n.Status().Applied == last
}

// view is what step looks at to weigh the commands.
type view struct {
	n, lead    int
	msgs       int
	ready      []int
	appendWork []int
	applyWork  []int
	async      bool
	phantom    bool // some config names a node that has not been created
}

func (g *gen) view() view {
	v := view{n: g.N(), lead: g.leader(), msgs: len(g.s.env.Messages)}
	for id := 1; id <= v.n; id++ {
		n := g.node(id)
		if n.HasReady() {
			v.ready = append(v.ready, id)
		}
		if len(n.AppendWork) > 0 {
			v.appendWork = append(v.appendWork, id)
		}
		if len(n.ApplyWork) > 0 {
			v.applyWork = append(v.applyWork, id)
		}
		if n.Config.AsyncStorageWrites {
			v.async = true
		}
		cfg := n.Status().Config
		for _, set := range []map[uint64]struct{}{cfg.Voters.IDs(), cfg.Learners, cfg.LearnersNext} {
			for id := range set {
				if int(id) > v.n {
					v.phantom = true
				}
			}
		}
	}
	return v
}

// ---- setup ------------------------------------------------------------------

// nodeOpts are the raft.Config fields add-nodes can set.
type nodeOpts struct {
	prevote      bool
	checkQuorum  bool
	async        bool
	stepDown     bool
	noValidation bool
	readOnly     string // "", "safe" or "lease-based"
	maxCommitted int    // max-committed-size-per-ready, 0 = unset
	inflight     int    // 0 = unset
}

func (g *gen) randomOpts() nodeOpts {
	o := nodeOpts{
		prevote:      g.chance(0.35),
		checkQuorum:  g.chance(0.35),
		async:        g.chance(0.30),
		stepDown:     g.chance(0.30),
		noValidation: g.chance(0.08),
	}
	switch r := g.rng.Float64(); {
	case r < 0.12:
		// raft refuses lease-based reads without CheckQuorum (and the env
		// turns that refusal into a panic).
		o.readOnly, o.checkQuorum = "lease-based", true
	case r < 0.18:
		o.readOnly = "safe"
	}
	if g.chance(0.18) {
		o.maxCommitted = []int{1, 20, 50, 120, 400}[g.intn(5)]
	}
	if g.chance(0.22) {
		o.inflight = 1 + g.intn(4)
	}
	return o
}

// mutate changes one option, for clusters whose nodes are not configured
// alike.
func (g *gen) mutate(o nodeOpts) nodeOpts {
	switch g.intn(7) {
	case 0:
		o.prevote = !o.prevote
	case 1:
		if o.readOnly != "lease-based" {
			o.checkQuorum = !o.checkQuorum
		}
	case 2:
		o.async = !o.async
	case 3:
		o.stepDown = !o.stepDown
	case 4:
		if o.inflight == 0 {
			o.inflight = 1 + g.intn(4)
		} else {
			o.inflight = 0
		}
	case 5:
		if o.maxCommitted == 0 {
			o.maxCommitted = []int{1, 20, 50, 120, 400}[g.intn(5)]
		} else {
			o.maxCommitted = 0
		}
	case 6:
		if o.readOnly == "" && o.checkQuorum {
			o.readOnly = "lease-based"
		} else if o.readOnly == "" {
			o.readOnly = "safe"
		} else if o.readOnly == "safe" {
			o.readOnly = ""
		}
	}
	return o
}

// render writes the options as add-nodes arguments, in random order. Options
// at their default are usually left out and sometimes spelled out.
func (g *gen) render(o nodeOpts) string {
	var parts []string
	flag := func(name string, v bool) {
		if v || g.chance(0.08) {
			parts = append(parts, fmt.Sprintf("%s=%t", name, v))
		}
	}
	flag("prevote", o.prevote)
	flag("checkquorum", o.checkQuorum)
	flag("async-storage-writes", o.async)
	flag("step-down-on-removal", o.stepDown)
	flag("disable-conf-change-validation", o.noValidation)
	if o.readOnly != "" {
		parts = append(parts, "read-only="+o.readOnly)
	}
	if o.maxCommitted != 0 {
		parts = append(parts, fmt.Sprintf("max-committed-size-per-ready=%d", o.maxCommitted))
	}
	if o.inflight != 0 {
		parts = append(parts, fmt.Sprintf("inflight=%d", o.inflight))
	}
	g.rng.Shuffle(len(parts), func(i, j int) { parts[i], parts[j] = parts[j], parts[i] })
	if len(parts) == 0 {
		return ""
	}
	return " " + strings.Join(parts, " ")
}

func joinInts(xs []int, sep string) string {
	parts := make([]string, len(xs))
	for i, x := range xs {
		parts[i] = fmt.Sprint(x)
	}
	return strings.Join(parts, sep)
}

var levelNames = []string{"debug", "info", "warn", "error", "fatal", "none"}

func (g *gen) setLevel(name string) bool {
	styled := name
	switch r := g.rng.Float64(); {
	case r < 0.30:
		styled = strings.ToUpper(name)
	case r < 0.36:
		styled = strings.ToUpper(name[:1]) + name[1:]
	}
	if !g.emit("log-level " + styled) {
		return false
	}
	g.lvl = name
	return true
}

func (g *gen) setup() {
	g.base = g.randomOpts()
	switch r := g.rng.Float64(); {
	case r < 0.55:
		g.baseLvl = "debug"
	case r < 0.88:
		g.baseLvl = "info"
	case r < 0.95:
		g.baseLvl = "warn"
	default:
		g.baseLvl = "none"
	}
	g.lvl = "debug" // the env's initial level
	quietSetup := g.baseLvl != "none" && g.chance(0.2)
	if quietSetup {
		g.setLevel("none")
	} else if g.baseLvl != "debug" {
		g.setLevel(g.baseLvl)
	}

	// Commands that fail before creating anything; the ids are unaffected.
	if g.chance(0.03) {
		switch g.intn(2) {
		case 0:
			g.emit("add-nodes 1 voters=(1) index=1")
		case 1:
			g.emit("add-nodes 2 voters=(1,2) index=3 read-only=sometimes")
		}
	}

	if g.chance(0.01) {
		// Nodes without any configuration. Nothing can be elected; every
		// command that follows shows how raft turns requests away.
		k := 1 + g.intn(3)
		g.maxNodes = k + g.intn(2)
		g.emit(fmt.Sprintf("add-nodes %d%s", k, g.render(g.base)))
		return
	}

	switch r := g.rng.Float64(); {
	case r < 0.10:
		g.members = 1
	case r < 0.20:
		g.members = 2
	case r < 0.60:
		g.members = 3
	case r < 0.75:
		g.members = 4
	default:
		g.members = 5
	}
	var voters, learners []int
	for id := 1; id <= g.members; id++ {
		if g.chance(0.8) {
			voters = append(voters, id)
		} else {
			learners = append(learners, id)
		}
	}
	if len(voters) == 0 {
		i := g.intn(len(learners))
		voters = append(voters, learners[i])
		learners = slices.Delete(learners, i, i+1)
	}
	g.bootIdx = 2 + g.intn(4)
	if g.chance(0.3) {
		g.bootIdx = 2 + g.intn(10)
	}
	g.boot = fmt.Sprintf(" voters=(%s)", joinInts(voters, ","))
	if len(learners) > 0 {
		g.boot += fmt.Sprintf(" learners=(%s)", joinInts(learners, ","))
	}
	g.boot += fmt.Sprintf(" index=%d", g.bootIdx)

	// Some members may only be created later in the script.
	n0 := g.members
	if g.chance(0.25) {
		n0 = 1 + g.intn(g.members)
	}
	g.maxNodes = min(maxNodeID, g.members+g.intn(3))

	if n0 >= 2 && g.chance(0.2) {
		k := 1 + g.intn(n0-1)
		g.emit(fmt.Sprintf("add-nodes %d%s%s", k, g.boot, g.render(g.base)))
		o := g.base
		if g.chance(0.5) {
			o = g.mutate(o)
		}
		g.emit(fmt.Sprintf("add-nodes %d%s%s", n0-k, g.boot, g.render(o)))
	} else {
		g.emit(fmt.Sprintf("add-nodes %d%s%s", n0, g.boot, g.render(g.base)))
	}
	if g.stop {
		return
	}

	// Most scripts start by electing someone.
	if g.chance(0.85) {
		var cands []int
		for _, id := range voters {
			if id <= g.N() {
				cands = append(cands, id)
			}
		}
		if len(cands) > 0 {
			g.emit(fmt.Sprintf("campaign %d", g.pick(cands)))
			if g.chance(0.85) {
				g.emit("stabilize")
			}
		}
	}
	if quietSetup {
		g.setLevel(g.baseLvl)
	}
}

// ---- one step ---------------------------------------------------------------

func (g *gen) step() {
	if g.N() == 0 {
		// Only reachable if the first add-nodes failed.
		g.stop = true
		return
	}
	v := g.view()
	lead := v.lead != 0
	busy := v.msgs > 0 || len(v.ready) > 0 || len(v.appendWork) > 0 || len(v.applyWork) > 0
	w := func(cond bool, yes, no int) int {
		if cond {
			return yes
		}
		return no
	}
	type choice struct {
		w int
		f func() bool
	}
	choices := []choice{
		{w(lead, 3, 40), g.actCampaign},
		{w(lead, 5, 12), func() bool { return g.actTick(true, v.lead) }},
		{w(lead, 12, 3), func() bool { return g.actTick(false, v.lead) }},
		{w(lead, 40, 4), func() bool { return g.actPropose(v.lead) }},
		{w(busy, 40, 5), func() bool { return g.actStabilize(true) }},
		{w(v.n > 1, w(busy, 12, 1), 0), func() bool { return g.actStabilize(false) }},
		{w(len(v.ready) > 0, 14, 1), func() bool { return g.actProcessReady(v.ready) }},
		{w(v.msgs > 0, 16, 1), g.actDeliver},
		{w(len(v.appendWork) > 0, 18, w(v.async, 1, 0)), func() bool {
			return g.actThread("process-append-thread", v.appendWork)
		}},
		{w(len(v.applyWork) > 0, 18, w(v.async, 1, 0)), func() bool {
			return g.actThread("process-apply-thread", v.applyWork)
		}},
		{w(lead, 12, 1), func() bool { return g.actConfChange(v.lead) }},
		{w(v.n < g.maxNodes, w(v.phantom, 30, 4), 0), func() bool { return g.actAddNodes(v.lead) }},
		{w(v.n > 1, w(lead, 5, 1), 0), func() bool { return g.actTransfer(v.lead) }},
		{2, func() bool { return g.actForgetLeader(v.lead) }},
		{w(v.n > 1 && lead, 3, 0), func() bool { return g.actReportUnreachable(v.lead) }},
		{4, func() bool { return g.actCompact(0) }},
		{w(v.n > 1, 3, 0), g.actSendSnapshot},
		{3, func() bool { return g.emit(fmt.Sprintf("raft-log %d", g.anyNode())) }},
		{4, func() bool { return g.emit("raft-state") }},
		{w(lead, 4, 1), func() bool {
			id := g.anyNode()
			if lead && g.chance(0.75) {
				id = v.lead
			}
			return g.emit(fmt.Sprintf("status %d", id))
		}},
		{w(g.lvl != g.baseLvl, 12, 3), g.actLogLevel},
		{w(v.n > 1, 4, 0), func() bool { return g.actIsolate(v.lead) }},
		{w(lead && g.node(max(v.lead, 1)).Config.CheckQuorum, 4, 0), func() bool { return g.actSilence(v.lead) }},
		{1, g.actJunk},
	}
	total := 0
	for _, c := range choices {
		total += c.w
	}
	for try := 0; try < 8 && !g.stop && !g.full; try++ {
		r := g.intn(total)
		for _, c := range choices {
			if r < c.w {
				if c.f() {
					return
				}
				break
			}
			r -= c.w
		}
	}
	g.emit("raft-state")
}

// ---- actions ----------------------------------------------------------------

func (g *gen) actCampaign() bool {
	id := g.anyNode()
	if c := g.candidates(); len(c) > 0 && g.chance(0.85) {
		id = g.pick(c)
	}
	return g.emit(fmt.Sprintf("campaign %d", id))
}

// actTick writes a tick command preceded by the timeout that makes it
// deterministic. See Generate.
func (g *gen) actTick(election bool, lead int) bool {
	id := g.anyNode()
	switch {
	case election && lead == 0:
		if c := g.candidates(); len(c) > 0 && g.chance(0.85) {
			id = g.pick(c)
		}
	case election:
		if g.chance(0.4) {
			id = lead
		}
	case lead != 0:
		if g.chance(0.8) {
			id = lead
		}
	}
	et := g.node(id).Config.ElectionTick
	timeout := et
	if g.chance(0.5) {
		timeout = et + g.intn(et)
	}
	if !g.emit(fmt.Sprintf("set-randomized-election-timeout %d timeout=%d", id, timeout)) {
		return false
	}
	if election {
		g.emit(fmt.Sprintf("tick-election %d", id))
	} else {
		g.emit(fmt.Sprintf("tick-heartbeat %d", id))
	}
	return true
}

const padding = "abcdefghijklmnopqrstuvwxyz0123456789"

func (g *gen) proposal() string {
	g.props++
	data := fmt.Sprintf("prop_%d", g.props)
	size := 0
	// Every entry is printed many times over (in the Ready, in each MsgApp,
	// by the storage threads, when committed), so large payloads are rare.
	switch r := g.rng.Float64(); {
	case r < 0.70:
	case r < 0.92:
		size = 30 + g.intn(90)
	case r < 0.99:
		size = 150 + g.intn(250)
	default:
		size = 800 + g.intn(400)
	}
	if size > len(data) {
		var b strings.Builder
		b.WriteString(data)
		b.WriteByte('_')
		for i := 0; b.Len() < size; i++ {
			b.WriteByte(padding[(g.props+i)%len(padding)])
		}
		data = b.String()
	}
	return data
}

func (g *gen) actPropose(lead int) bool {
	k := 1
	if g.chance(0.15) {
		k = 2 + g.intn(4)
	}
	ok := false
	for i := 0; i < k; i++ {
		id := g.anyNode()
		if lead != 0 && g.chance(0.8) {
			id = lead
		}
		if !g.emit(fmt.Sprintf("propose %d %s", id, g.proposal())) {
			break
		}
		ok = true
	}
	return ok
}

func (g *gen) actStabilize(all bool) bool {
	line := "stabilize"
	if !all {
		n := g.N()
		perm := g.rng.Perm(n)
		k := 1
		if n > 2 {
			k = 1 + g.intn(n-1)
		}
		for _, i := range perm[:k] {
			line += fmt.Sprintf(" %d", i+1)
		}
	}
	if g.chance(0.12) {
		line += " log-level=" + levelNames[g.intn(len(levelNames))]
	}
	return g.emit(line)
}

// someNodes picks 1..max distinct nodes, mostly from preferred.
func (g *gen) someNodes(preferred []int, max int) []int {
	n := g.N()
	k := 1
	if max > 1 && g.chance(0.3) {
		k = 1 + g.intn(min(max, n))
	}
	var out []int
	for len(out) < k {
		id := g.anyNode()
		if len(preferred) > 0 && g.chance(0.85) {
			id = g.pick(preferred)
		}
		if !slices.Contains(out, id) {
			out = append(out, id)
		} else if len(out) >= n || g.chance(0.5) {
			break
		}
	}
	return out
}

func (g *gen) actProcessReady(ready []int) bool {
	return g.emit("process-ready " + joinInts(g.someNodes(ready, 3), " "))
}

func (g *gen) actThread(cmd string, work []int) bool {
	return g.emit(cmd + " " + joinInts(g.someNodes(work, 2), " "))
}

var allMsgTypes = func() []string {
	names := make([]string, 0, len(pb.MessageType_value))
	for name := range pb.MessageType_value {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}()

func (g *gen) actDeliver() bool {
	n := g.N()
	var have, dropHave []int // recipients with messages / with droppable ones
	for _, m := range g.s.env.Messages {
		to := int(m.GetTo())
		if to <= n && !slices.Contains(have, to) {
			have = append(have, to)
		}
		if droppable(m) && !slices.Contains(dropHave, to) {
			dropHave = append(dropHave, to)
		}
	}
	sort.Ints(have)
	sort.Ints(dropHave)

	var deliver, drop []int
	r := g.rng.Float64()
	if r < 0.45 || r >= 0.70 {
		deliver = g.someNodes(have, 2)
	}
	if r >= 0.45 {
		k := 1
		if g.chance(0.25) {
			k = 2
		}
		for i := 0; i < k; i++ {
			// Dropping messages to a node that does not exist yet is allowed.
			id := 1 + g.intn(min(n+1, maxNodeID))
			if len(dropHave) > 0 && g.chance(0.85) {
				id = g.pick(dropHave)
			}
			if !slices.Contains(drop, id) && !slices.Contains(deliver, id) {
				drop = append(drop, id)
			}
		}
		if len(drop) == 0 && len(deliver) == 0 {
			return false
		}
	}

	var parts []string
	if len(drop) > 0 {
		parts = append(parts, fmt.Sprintf("drop=(%s)", joinInts(drop, ",")))
	}
	if g.chance(0.35) {
		var types []string
		for _, m := range g.s.env.Messages {
			to := int(m.GetTo())
			if slices.Contains(deliver, to) || slices.Contains(drop, to) {
				if t := m.GetType().String(); !slices.Contains(types, t) {
					types = append(types, t)
				}
			}
		}
		typ := allMsgTypes[g.intn(len(allMsgTypes))]
		if len(types) > 0 && g.chance(0.85) {
			typ = types[g.intn(len(types))]
		}
		parts = append(parts, "type="+typ)
		if g.chance(0.5) {
			slices.Reverse(parts)
		}
	}
	line := "deliver-msgs"
	if len(deliver) > 0 {
		line += " " + joinInts(deliver, " ")
	}
	if len(parts) > 0 {
		line += " " + strings.Join(parts, " ")
	}
	return g.emit(line)
}

func (g *gen) actTransfer(lead int) bool {
	n := g.N()
	from := g.anyNode()
	if lead != 0 && g.chance(0.85) {
		from = lead
	}
	to := g.anyNode()
	if g.chance(0.75) {
		// A voter other than the sender, if the sender knows one.
		var cands []int
		for _, id := range ids(g.st(from).Config.Voters.IDs()) {
			if id != from && id <= n {
				cands = append(cands, id)
			}
		}
		if len(cands) > 0 {
			to = g.pick(cands)
		}
	}
	// A follower forwards the request to the node it takes for the leader. If
	// that node is a follower too it forwards again, and raft panics on the
	// second hop ("term should not be set when sending MsgTransferLeader").
	if st := g.st(from); st.RaftState != raft.StateLeader && st.Lead != 0 {
		if int(st.Lead) > n || g.st(int(st.Lead)).RaftState != raft.StateLeader {
			return false
		}
	}
	return g.emit(fmt.Sprintf("transfer-leadership from=%d to=%d", from, to))
}

func (g *gen) actForgetLeader(lead int) bool {
	id := g.anyNode()
	if id == lead && g.chance(0.8) {
		id = g.anyNode()
	}
	return g.emit(fmt.Sprintf("forget-leader %d", id))
}

func (g *gen) actReportUnreachable(lead int) bool {
	a := g.anyNode()
	if lead != 0 && g.chance(0.85) {
		a = lead
	}
	b := g.anyNode()
	if b == a {
		b = 1 + a%g.N()
	}
	return g.emit(fmt.Sprintf("report-unreachable %d %d", a, b))
}

// actCompact compacts the storage of a node (of node want, if not 0 and
// possible). The index never exceeds what the node has applied and stored:
// MemoryStorage panics beyond its last index, and raft panics when entries it
// has yet to apply are gone.
func (g *gen) actCompact(want int) bool {
	type cand struct {
		id     int
		lo, hi uint64
	}
	var cands []cand
	for id := 1; id <= g.N(); id++ {
		n := g.node(id)
		first, err1 := n.Storage.FirstIndex()
		last, err2 := n.Storage.LastIndex()
		if err1 != nil || err2 != nil {
			continue
		}
		if hi := min(n.Status().Applied, last); hi >= first {
			cands = append(cands, cand{id, first, hi})
		}
	}
	if len(cands) == 0 || (want == 0 && g.chance(0.07)) {
		// An index that is already compacted: an error, not a panic.
		id := g.anyNode()
		first, err := g.node(id).Storage.FirstIndex()
		if err != nil || first == 0 {
			return false
		}
		return g.emit(fmt.Sprintf("compact %d %d", id, g.intn(int(first))))
	}
	c := cands[g.intn(len(cands))]
	for _, x := range cands {
		if x.id == want {
			c = x
		}
	}
	idx := c.hi
	if g.chance(0.45) {
		idx = c.lo + uint64(g.intn(int(c.hi-c.lo)+1))
	}
	return g.emit(fmt.Sprintf("compact %d %d", c.id, idx))
}

// actSendSnapshot sends a snapshot from a leader. The env would let any node
// send one, but a MsgSnap makes its receiver adopt the sender as leader, and
// two followers that take each other for the leader forward proposals back
// and forth for ever: stabilize never returns. Real raft only sends MsgSnap
// from leaders, where no such cycle can form.
func (g *gen) actSendSnapshot() bool {
	var leaders []int
	for id := 1; id <= g.N(); id++ {
		if g.st(id).RaftState == raft.StateLeader {
			leaders = append(leaders, id)
		}
	}
	if len(leaders) == 0 {
		return false
	}
	from := g.pick(leaders)
	to := g.anyNode()
	if to == from {
		to = 1 + from%g.N()
	}
	return g.emit(fmt.Sprintf("send-snapshot %d %d", from, to))
}

func (g *gen) actLogLevel() bool {
	if g.chance(0.03) {
		return g.emit("log-level verbose") // not a level: an error
	}
	if g.lvl != g.baseLvl && g.chance(0.75) {
		return g.setLevel(g.baseLvl)
	}
	name := "none"
	switch r := g.rng.Float64(); {
	case r < 0.40:
		name = "debug"
	case r < 0.70:
		name = "info"
	case r < 0.80:
		name = "warn"
	case r < 0.85:
		name = "error"
	case r < 0.88:
		name = "fatal"
	}
	return g.setLevel(name)
}

// actJunk writes a command the env does not know. ReadIndex, restarts and
// snapshot status reports have no command, and asking for them says so.
func (g *gen) actJunk() bool {
	switch g.intn(5) {
	case 0:
		return g.emit("_breakpoint")
	case 1:
		return g.emit(fmt.Sprintf("read-index %d", g.anyNode()))
	case 2:
		return g.emit(fmt.Sprintf("report-snapshot %d %d", g.anyNode(), g.anyNode()))
	case 3:
		return g.emit(fmt.Sprintf("restart %d", g.anyNode()))
	default:
		return g.emit("deliver-msgs")
	}
}

// actSilence lets two election timeouts pass on a CheckQuorum leader without
// delivering anything to it in between. The first check finds the followers
// it heard from since the last one; the second finds nobody and the leader
// steps down.
func (g *gen) actSilence(lead int) bool {
	for i := 0; i < 2; i++ {
		if g.leader() != lead {
			break
		}
		et := g.node(lead).Config.ElectionTick
		if !g.emit(fmt.Sprintf("set-randomized-election-timeout %d timeout=%d", lead, et+g.intn(et))) {
			return i > 0
		}
		g.emit(fmt.Sprintf("tick-election %d", lead))
	}
	return true
}

// droppableTo reports whether deliver-msgs drop=(id) would drop anything.
func (g *gen) droppableTo(id int) bool {
	for _, m := range g.s.env.Messages {
		if int(m.GetTo()) == id && droppable(m) {
			return true
		}
	}
	return false
}

// actIsolate cuts one node off for a few rounds: its inbound messages are
// dropped and it is left out of stabilize, while the rest carry on. Often
// ends by compacting the leader's log, so that the node needs a snapshot to
// catch up.
func (g *gen) actIsolate(lead int) bool {
	n := g.N()
	x := g.anyNode()
	if lead != 0 && g.chance(0.3) {
		x = lead
	}
	var others []int
	for id := 1; id <= n; id++ {
		if id != x {
			others = append(others, id)
		}
	}
	rest := "stabilize " + joinInts(others, " ")
	drop := func() {
		// Mostly skipped when there is nothing to drop.
		if g.droppableTo(x) || g.chance(0.1) {
			g.emit(fmt.Sprintf("deliver-msgs drop=(%d)", x))
		}
	}
	before := g.n
	drop()
	for round := 1 + g.intn(3); round > 0 && !g.stop; round-- {
		l := g.leader()
		switch g.intn(5) {
		case 0, 1, 2:
			g.actPropose(l)
		case 3:
			if l == 0 || l == x {
				g.emit(fmt.Sprintf("campaign %d", g.pick(others)))
			} else {
				g.actTick(false, l)
			}
		case 4:
			g.actTick(true, l)
		}
		g.emit(rest)
		drop()
	}
	if l := g.leader(); l != 0 && l != x && g.chance(0.5) {
		g.actCompact(l)
		// With CheckQuorum, an election timeout marks every follower as not
		// recently active; the next append to the node that fell behind then
		// finds it needs a snapshot and may not be sent one.
		if g.node(l).Config.CheckQuorum && g.chance(0.5) {
			g.actTick(true, l)
			g.actPropose(l)
		}
	}
	return g.n > before
}

func (g *gen) actAddNodes(lead int) bool {
	n := g.N()
	if n >= g.maxNodes {
		return false
	}
	k := 1
	if n+2 <= g.maxNodes && g.chance(0.2) {
		k = 2
	}
	args := ""
	switch {
	case n < g.members && g.chance(0.6):
		// A member of the bootstrap config that starts late, with the same
		// initial state as the others.
		args = g.boot
	}
	// NB: a node with a snapshot index but no config ("add-nodes 1 index=5")
	// is not generated. It would accept appends without ever learning the
	// configuration, and raft panics when such a node applies a conf change.
	// A node with no state at all is fine: it can only catch up through a
	// snapshot, which carries the configuration.
	o := g.base
	if g.chance(0.15) {
		o = g.mutate(o)
	}
	if !g.emit(fmt.Sprintf("add-nodes %d%s%s", k, args, g.render(o))) {
		return false
	}
	// A fresh node is usually added to the configuration right away.
	if lead != 0 && g.chance(0.65) {
		cfg := g.st(lead).Config
		for id := n + 1; id <= n+k; id++ {
			if _, ok := cfg.Voters.IDs()[uint64(id)]; ok {
				continue
			}
			if _, ok := cfg.Learners[uint64(id)]; ok {
				continue
			}
			op := "v"
			if g.chance(0.35) {
				op = "l"
			}
			g.proposeConf(lead, lead, fmt.Sprintf("%s%d", op, id), g.flavor(1))
			break
		}
	}
	return true
}

// ---- configuration changes --------------------------------------------------

// applyConf computes the configuration that results from applying cc to cfg,
// the way raft.applyConfChange does. An error here is a panic in raft once
// the entry is applied.
func applyConf(cfg tracker.Config, cc *pb.ConfChangeV2) (tracker.Config, error) {
	trk := tracker.MakeProgressTracker(1, 0)
	src := tracker.ProgressTracker{Config: cfg}
	c0, p0, err := confchange.Restore(confchange.Changer{Tracker: trk}, src.ConfState())
	if err != nil {
		return tracker.Config{}, err
	}
	trk.Config, trk.Progress = c0, p0
	changer := confchange.Changer{Tracker: trk}
	var out tracker.Config
	if cc.LeaveJoint() {
		out, _, err = changer.LeaveJoint()
	} else if autoLeave, ok := cc.EnterJoint(); ok {
		out, _, err = changer.EnterJoint(autoLeave, cc.GetChanges()...)
	} else {
		out, _, err = changer.Simple(cc.GetChanges()...)
	}
	return out, err
}

func isJoint(cfg tracker.Config) bool { return len(cfg.Voters[1]) > 0 }

// flavor picks how a change of k operations is proposed: the extra arguments
// of propose-conf-change.
func (g *gen) flavor(k int) string {
	r := g.rng.Float64()
	if k == 1 {
		switch {
		case r < 0.35:
			return " v1=true"
		case r < 0.60:
			return ""
		case r < 0.68:
			return " transition=auto"
		case r < 0.72:
			return " v1=false"
		case r < 0.86:
			return " transition=explicit"
		default:
			return " transition=implicit"
		}
	}
	switch {
	case r < 0.30:
		return ""
	case r < 0.40:
		return " transition=auto"
	case r < 0.70:
		return " transition=explicit"
	default:
		return " transition=implicit"
	}
}

// buildConf builds the conf change the env would build from the arguments.
func buildConf(flavor, input string) (*pb.ConfChangeV2, error) {
	ccs, err := pb.ConfChangesFromString(input)
	if err != nil {
		return nil, err
	}
	if strings.Contains(flavor, "v1=true") {
		if len(ccs) != 1 {
			return nil, fmt.Errorf("v1 needs exactly one change")
		}
		return (&pb.ConfChange{Type: ccs[0].GetType().Enum(), NodeId: ccs[0].NodeId}).AsV2(), nil
	}
	tr := pb.ConfChangeTransition_ConfChangeTransitionAuto
	switch {
	case strings.Contains(flavor, "implicit"):
		tr = pb.ConfChangeTransition_ConfChangeTransitionJointImplicit
	case strings.Contains(flavor, "explicit"):
		tr = pb.ConfChangeTransition_ConfChangeTransitionJointExplicit
	}
	return &pb.ConfChangeV2{Transition: tr.Enum(), Changes: ccs}, nil
}

// noValidation reports whether any node runs with conf change validation
// disabled.
func (g *gen) noValidation() bool {
	for id := 1; id <= g.N(); id++ {
		if g.node(id).Config.DisableConfChangeValidation {
			return true
		}
	}
	return false
}

// proposeConf writes a propose-conf-change, unless applying it would panic.
//
// A conf change that cannot be applied to the configuration it meets is a
// panic in raft (applyConfChange). With validation on, the leader only lets a
// change into its log once everything before it is applied, so it is enough
// to check the change against the leader's current configuration; a change
// the leader will turn into an empty entry (wrong joint state) is harmless
// and sometimes let through on purpose. With validation off, anything is
// appended, so the generator keeps track of the configuration the leader's
// log leads to and only proposes what applies cleanly on top of it.
func (g *gen) proposeConf(proposer, lead int, input, flavor string) bool {
	cc, err := buildConf(flavor, input)
	if err != nil {
		return false
	}
	ref := lead
	if ref == 0 {
		ref = proposer
	}
	st := g.st(ref)
	base := st.Config
	strict := g.noValidation()
	if strict {
		if lead == 0 || proposer != lead {
			return false
		}
		switch {
		case g.quiet(lead):
		case g.simOK && g.simLead == lead && g.simTerm == st.GetTerm():
			base = g.sim
			if isJoint(base) && base.AutoLeave {
				// The leader will propose leaving on its own, at a point in
				// the log the generator cannot predict.
				return false
			}
		default:
			return false
		}
	}
	next, err := applyConf(base, cc)
	if err != nil {
		wantsLeave := len(cc.GetChanges()) == 0
		rejected := isJoint(base) != wantsLeave // raft's own check
		if strict || !rejected || proposer != lead || !g.chance(0.5) {
			return false
		}
	}
	line := fmt.Sprintf("propose-conf-change %d%s", proposer, flavor)
	var ok bool
	if input == "" {
		ok = g.emit(line)
	} else {
		ok = g.emit(line, input)
	}
	if ok && strict && !strings.Contains(g.last, raft.ErrProposalDropped.Error()) {
		g.simOK, g.simLead, g.simTerm, g.sim = true, lead, st.GetTerm(), next
	}
	return ok
}

func (g *gen) actConfChange(lead int) bool {
	proposer := lead
	if lead == 0 || g.chance(0.12) {
		proposer = g.anyNode()
	}

	// Malformed requests: the env answers with an error and proposes nothing.
	if g.chance(0.04) {
		line := fmt.Sprintf("propose-conf-change %d", proposer)
		switch g.intn(5) {
		case 0:
			return g.emit(line+" v1=true", "v2 v3")
		case 1:
			return g.emit(line+" v1=true transition=explicit", "l2")
		case 2:
			return g.emit(line+" transition=sideways", "v2")
		case 3:
			return g.emit(line, "x3")
		default:
			return g.emit(line+" v1=perhaps", "r1")
		}
	}

	ref := lead
	if ref == 0 {
		ref = proposer
	}
	cfg := g.st(ref).Config
	if g.simOK && g.noValidation() && !g.quiet(ref) {
		cfg = g.sim
	}
	for try := 0; try < 6; try++ {
		input, k := g.randomChange(cfg, lead)
		flavor := ""
		if k > 0 {
			flavor = g.flavor(k)
		}
		if g.proposeConf(proposer, lead, input, flavor) {
			return true
		}
		if g.stop {
			return false
		}
	}
	return false
}

// randomChange picks the operations of a conf change against cfg and returns
// them in the env's input syntax ("v4 l5 r2"), with their number. No
// operations means "leave the joint configuration".
func (g *gen) randomChange(cfg tracker.Config, lead int) (string, int) {
	if isJoint(cfg) {
		if g.chance(0.8) {
			return "", 0
		}
	} else if g.chance(0.05) {
		return "", 0
	}

	n := g.N()
	voters := ids(cfg.Voters[0])
	learners := ids(cfg.Learners)
	inCfg := func(id int) bool { return slices.Contains(voters, id) || slices.Contains(learners, id) }
	var outsiders []int
	for id := 1; id <= min(n+1, g.maxNodes); id++ {
		if !inCfg(id) {
			if _, next := cfg.LearnersNext[uint64(id)]; !next {
				outsiders = append(outsiders, id)
			}
		}
	}

	k := 1
	switch r := g.rng.Float64(); {
	case r < 0.65:
	case r < 0.90:
		k = 2
	default:
		k = 3
	}
	var toks []string
	var used []int
	for len(toks) < k {
		type op struct {
			w    int
			kind byte
			pool []int
		}
		var free []int // ids not yet touched by this change
		for _, id := range outsiders {
			if !slices.Contains(used, id) {
				free = append(free, id)
			}
		}
		var fv, fl []int
		for _, id := range voters {
			if !slices.Contains(used, id) {
				fv = append(fv, id)
			}
		}
		for _, id := range learners {
			if !slices.Contains(used, id) {
				fl = append(fl, id)
			}
		}
		ops := []op{
			{30, 'v', free}, // add a voter
			{20, 'l', free}, // add a learner
			{20, 'v', fl},   // promote a learner
			{5, 'u', append(append([]int{}, fv...), fl...)},
			{3, 'v', fv},   // add a voter that is one already
			{3, 'r', free}, // remove a node that is not a member
		}
		if len(voters) > 1 {
			ops = append(ops,
				op{12, 'l', fv}, // demote a voter
				op{18, 'r', fv}, // remove a voter
			)
		}
		ops = append(ops, op{10, 'r', fl}) // remove a learner
		total := 0
		for _, o := range ops {
			if len(o.pool) > 0 {
				total += o.w
			}
		}
		if total == 0 {
			break
		}
		r := g.intn(total)
		for _, o := range ops {
			if len(o.pool) == 0 {
				continue
			}
			if r >= o.w {
				r -= o.w
				continue
			}
			id := g.pick(o.pool)
			// Removing or demoting the leader itself is the interesting case.
			if (o.kind == 'r' || o.kind == 'l') && slices.Contains(o.pool, lead) && g.chance(0.3) {
				id = lead
			}
			toks = append(toks, fmt.Sprintf("%c%d", o.kind, id))
			used = append(used, id)
			break
		}
	}
	return strings.Join(toks, " "), len(toks)
}
