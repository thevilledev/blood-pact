// Package oracle produces randomly generated interaction scripts together
// with the output real etcd-io/raft v3.7.0 gives for them.
//
// A script is a cockroachdb/datadriven file whose expected outputs are empty:
//
//	add-nodes 3 voters=(1,2,3) index=2
//	----
//
//	campaign 1
//	----
//
// Generate builds such a script from a seed. Run feeds a script through a
// fresh rafttest.InteractionEnv, exactly as etcd's interaction_test.go does,
// and returns the same file with every output filled in, byte for byte what
// `go test -rewrite` would have written. The Blood port replays these files
// and must reproduce them.
//
// Everything here is deterministic: the same seed always gives the same
// script, and the same script always gives the same file, in every process
// and from every build. etcd raft has two things that are not: the randomized
// election timeout (see Generate) and one log line in protobuf text format
// (see UnstableOutput). Generated scripts keep both out of the output.
package oracle

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"log"
	"reflect"
	"regexp"
	"runtime/debug"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/datadriven"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/rafttest"
)

// MaxLineBytes is the longest line Run accepts in a script or produces in an
// output. datadriven reads files with a bufio.Scanner whose default token
// limit is 64 KiB; a longer line would silently truncate the file there.
const MaxLineBytes = 60000

// PanicError is returned by Run when a command panicked inside the
// interaction env or raft. Such scripts have no recordable output and are
// discarded by callers.
type PanicError struct {
	// Pos is "line N" of the directive that panicked.
	Pos string
	// Directive is the command line that panicked.
	Directive string
	// Value is the panic value, formatted.
	Value string
	// Stack is the stack at the point of the panic.
	Stack string
}

func (e *PanicError) Error() string {
	return fmt.Sprintf("%s: %s: panic: %s", e.Pos, e.Directive, e.Value)
}

// FatalError is returned by Run when a command made the env call t.Fatal (or
// a testify require), for example because an argument could not be parsed.
// Under `go test` that fails the test, so there is no output to record.
type FatalError struct {
	Pos       string
	Directive string
}

func (e *FatalError) Error() string {
	return fmt.Sprintf("%s: %s: command aborted the test (t.Fatal)", e.Pos, e.Directive)
}

// CommandTimeout is how long a single command may run. Commands normally
// take well under a millisecond.
var CommandTimeout = 5 * time.Second

// TimeoutError is returned by Run when a command did not finish. The env's
// stabilize runs until no node has work left, and a cluster can be driven
// into a state where that never happens (two followers that each take the
// other for the leader forward a proposal back and forth for ever). etcd's
// own test would hang on such a script.
type TimeoutError struct {
	Pos       string
	Directive string
}

func (e *TimeoutError) Error() string {
	return fmt.Sprintf("%s: %s: command did not terminate", e.Pos, e.Directive)
}

// UnstableOutput is part of a line whose exact bytes depend on the binary
// that prints it. raft logs
//
//	WARN 4 attempted to restore snapshot but it is not in the ConfState voters:1 learners:2 auto_leave:false; should never happen
//
// by formatting a raftpb.ConfState with %v, which is the protobuf text
// format, and protobuf-go deliberately varies the whitespace of that format
// from one build of a program to the next (internal/detrand, seeded by a hash
// of the executable). The same script therefore gives "voters:1 learners:2"
// in one binary and "voters:1  learners:2" in another. No file with this line
// can be compared byte for byte; Run refuses to return one. It is the only
// place where raft or the env print a message in that format without
// panicking.
const UnstableOutput = "attempted to restore snapshot but it is not in the ConfState"

// TextFormatPadded reports which of its two whitespace variants protobuf-go
// uses for the text format in this binary. It has no bearing on what Run
// returns; tests use it to make sure they compared binaries of both kinds.
func TextFormatPadded() bool {
	cs := &pb.ConfState{Voters: []uint64{1}, Learners: []uint64{2}}
	return strings.Contains(fmt.Sprint(cs), "  ")
}

// UnstableError is returned by Run when a command printed UnstableOutput.
type UnstableError struct {
	Pos       string
	Directive string
}

func (e *UnstableError) Error() string {
	return fmt.Sprintf("%s: %s: output contains protobuf text format, which is not stable across builds", e.Pos, e.Directive)
}

var silenceGlobalLogger sync.Once

// session is one InteractionEnv and the testing.T it is driven with.
type session struct {
	env *rafttest.InteractionEnv
	t   *testing.T
	// dead is set once a command panicked or aborted; the env is then in an
	// unknown state and must not be used again.
	dead error
}

func newSession() *session {
	// raft.MemoryStorage reports its own invariant violations through raft's
	// process-wide default logger, which writes to stderr before panicking.
	// The panic is what matters here; keep stderr clean.
	silenceGlobalLogger.Do(func() {
		raft.SetLogger(&raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)})
	})
	return &session{
		env: rafttest.NewInteractionEnv(&rafttest.InteractionOpts{
			SetRandomizedElectionTimeout: setRandomizedElectionTimeout,
		}),
		// The env only needs a testing.T to report malformed commands. There
		// is no way to obtain a live one outside `go test`, so use the zero
		// value, as datadriven.ClearResults does. Any t.Fatal on it ends the
		// goroutine (or panics inside the testing package); handle turns
		// both into a FatalError.
		t: &testing.T{},
	}
}

// setRandomizedElectionTimeout does what raft.SetRandomizedElectionTimeout
// does. That function is defined in raft_test.go, so it only exists inside
// raft's own test binary; etcd's interaction_test.go can pass it to the env,
// an importing module cannot. The field is reached with reflection instead.
func setRandomizedElectionTimeout(rn *raft.RawNode, timeout int) {
	f := reflect.ValueOf(rn).Elem().FieldByName("raft").Elem().FieldByName("randomizedElectionTimeout")
	*(*int)(f.Addr().UnsafePointer()) = timeout
}

func init() {
	// Fail at start-up, not in the middle of a corpus, if a different raft
	// version moves the field.
	rt := reflect.TypeOf(raft.RawNode{})
	f, ok := rt.FieldByName("raft")
	if !ok || f.Type.Kind() != reflect.Pointer {
		panic("oracle: raft.RawNode has no field raft; unsupported raft version")
	}
	g, ok := f.Type.Elem().FieldByName("randomizedElectionTimeout")
	if !ok || g.Type.Kind() != reflect.Int {
		panic("oracle: raft has no int field randomizedElectionTimeout; unsupported raft version")
	}
}

var testingFrame = regexp.MustCompile(`(?m)^testing\.\(\*common\)\.`)

// handle runs one directive and returns what datadriven would compare against
// the expected output: the handler's result with a trailing newline added if
// it lacks one.
func (s *session) handle(d *datadriven.TestData, directive string) (string, error) {
	if s.dead != nil {
		return "", s.dead
	}
	type result struct {
		out string
		err error
	}
	done := make(chan result, 1)
	// t.Fatal ends the calling goroutine with runtime.Goexit, so the handler
	// needs a goroutine of its own.
	go func() {
		var res result
		finished := false
		defer func() {
			r := recover()
			switch {
			case r != nil:
				stack := string(debug.Stack())
				if testingFrame.MatchString(stack) {
					// A zero testing.T cannot log; t.Fatal dies in there.
					res.err = &FatalError{Pos: d.Pos, Directive: directive}
				} else {
					res.err = &PanicError{Pos: d.Pos, Directive: directive, Value: fmt.Sprint(r), Stack: stack}
				}
			case !finished:
				res.err = &FatalError{Pos: d.Pos, Directive: directive}
			}
			done <- res
		}()
		res.out = s.env.Handle(s.t, *d)
		finished = true
	}()
	var res result
	timer := time.NewTimer(CommandTimeout)
	select {
	case res = <-done:
		timer.Stop()
	case <-timer.C:
		// The command is spinning (see TimeoutError). The goroutine cannot be
		// stopped from outside, and left alone it would spin and allocate
		// for ever. Every pass through the env's stabilize loop indexes
		// env.Nodes, so taking the nodes away makes the next pass panic,
		// which the deferred recover above absorbs. This is a deliberate
		// data race on an env that is thrown away; should the goroutine
		// somehow not notice, it is abandoned after a second timeout.
		s.env.Nodes = nil
		select {
		case <-done:
		case <-time.After(CommandTimeout):
		}
		res = result{err: &TimeoutError{Pos: d.Pos, Directive: directive}}
	}
	if res.err != nil {
		s.dead = res.err
		return "", res.err
	}
	out := res.out
	if out != "" && !strings.HasSuffix(out, "\n") {
		out += "\n"
	}
	return out, nil
}

// handleStable is handle, refusing output that is not reproducible.
func (s *session) handleStable(d *datadriven.TestData, directive string) (string, error) {
	out, err := s.handle(d, directive)
	if err == nil && strings.Contains(out, UnstableOutput) {
		err = &UnstableError{Pos: d.Pos, Directive: directive}
	}
	return out, err
}

// Run runs script through a fresh rafttest.InteractionEnv and returns the
// complete data-driven file: every directive and its input as given, followed
// by the output etcd raft produced. Expected output already present in script
// is ignored and replaced, so Run(Run(s)) == Run(s), and running Run over one
// of etcd's own testdata files returns that file unchanged.
//
// Run returns no file and an error if a command panics (*PanicError), aborts
// the test with t.Fatal (*FatalError), does not terminate (*TimeoutError) or
// prints something that is not reproducible (*UnstableError).
func Run(script string) (file string, err error) {
	file, err = runPartial(script)
	if err != nil {
		return "", err
	}
	return file, nil
}

// runPartial is Run, except that on error it also returns the file up to the
// directive that failed.
func runPartial(script string) (string, error) {
	s := newSession()
	return rewrite(script, s.handleStable)
}

// rewrite is datadriven's reader and its -rewrite mode (test_data_reader.go
// and runDirective/runTestInternal in datadriven.go, v1.0.2) without the
// testing.T: it walks the directives of a test file, calls f for each, and
// re-emits the file with f's results as the expected output.
func rewrite(script string, f func(d *datadriven.TestData, directive string) (string, error)) (string, error) {
	sc := bufio.NewScanner(strings.NewReader(script))
	sc.Buffer(nil, len(script)+1)
	lineNo := 0
	scan := func() bool {
		ok := sc.Scan()
		if ok {
			lineNo++
		}
		return ok
	}
	var out bytes.Buffer
	emit := func(s string) {
		out.WriteString(s)
		out.WriteByte('\n')
	}

	for scan() {
		line := sc.Text()
		if len(line) > MaxLineBytes {
			return "", fmt.Errorf("line %d: longer than %d bytes", lineNo, MaxLineBytes)
		}
		emit(line)
		d := datadriven.TestData{Pos: fmt.Sprintf("line %d", lineNo)}

		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "#") {
			continue
		}
		for strings.HasSuffix(line, `\`) && scan() {
			next := sc.Text()
			emit(next)
			line = strings.TrimSuffix(line, `\`) + " " + strings.TrimSpace(next)
		}

		cmd, args, err := datadriven.ParseLine(line)
		if err != nil {
			return "", fmt.Errorf("%s: %v", d.Pos, err)
		}
		if cmd == "" {
			continue
		}
		if cmd == "subtest" {
			return "", fmt.Errorf("%s: subtest directives are not supported", d.Pos)
		}
		d.Cmd, d.CmdArgs = cmd, args

		var input bytes.Buffer
		separator := false
		for scan() {
			l := sc.Text()
			if l == "----" {
				separator = true
				break
			}
			if len(l) > MaxLineBytes {
				return "", fmt.Errorf("line %d: longer than %d bytes", lineNo, MaxLineBytes)
			}
			emit(l)
			fmt.Fprintln(&input, l)
		}
		d.Input = strings.TrimSpace(input.String())
		if separator {
			if err := skipExpected(scan, sc); err != nil {
				return "", fmt.Errorf("%s: %v", d.Pos, err)
			}
		}

		actual, err := f(&d, line)
		if err != nil {
			return out.String(), err
		}
		for _, l := range strings.Split(actual, "\n") {
			if len(l) > MaxLineBytes {
				return "", fmt.Errorf("%s: %s: output line longer than %d bytes", d.Pos, line, MaxLineBytes)
			}
		}
		emit("----")
		if hasBlankLine(actual) {
			emit("----")
			out.WriteString(actual)
			emit("----")
			emit("----")
			emit("")
		} else {
			// actual ends in a newline, so this also writes the blank line
			// that ends the block.
			emit(actual)
		}
	}
	if err := sc.Err(); err != nil {
		return "", err
	}

	data := out.Bytes()
	// Remove any trailing blank line.
	if l := len(data); l > 2 && data[l-1] == '\n' && data[l-2] == '\n' {
		data = data[:l-1]
	}
	return string(data), nil
}

// skipExpected consumes the expected output that follows a "----" separator,
// as testDataReader.readExpected does.
func skipExpected(scan func() bool, sc *bufio.Scanner) error {
	var line string
	allowBlankLines := false
	if scan() {
		line = sc.Text()
		if line == "----" {
			allowBlankLines = true
		}
	}
	if allowBlankLines {
		// Look for two successive lines of "----" before terminating.
		for scan() {
			if sc.Text() != "----" {
				continue
			}
			if scan() && sc.Text() == "----" {
				// Read the blank line that follows the closing separators.
				if scan() && sc.Text() != "" {
					return errors.New("non-blank line after end of double ---- separator section")
				}
				break
			}
		}
		return nil
	}
	// Terminate on the first blank line.
	for strings.TrimSpace(line) != "" && scan() {
		line = sc.Text()
	}
	return nil
}

// blankLineRe is datadriven's: a line that is empty or holds only spaces and
// tabs forces the doubled-separator form.
var blankLineRe = regexp.MustCompile(`(?m)^[\t ]*\n`)

func hasBlankLine(s string) bool {
	return blankLineRe.MatchString(s)
}
