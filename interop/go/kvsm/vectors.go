package kvsm

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"io"
	"strconv"
	"strings"

	pb "go.etcd.io/raft/v3/raftpb"
)

// A vector file is a log and what the state machine made of it. The form
// of a line (words are separated by one space, "-" is "empty"):
//
//	limits key=N value=N store=N sessions=N
//	apply INDEX TERM COMMAND-HEX RESULT-HEX
//	skip INDEX TERM
//	conf INDEX TERM CONTEXT-HEX voters=1,2 learners=3 outgoing=- next=-
//	digest INDEX DIGEST
//	snapshot INDEX TERM HEX
//	dump HEX
//
// testdata/vectors/kvsm_go.txt is written by Write and replayed by the
// Blood tests in pkg/pact/kv/machine_vectors_tests.blood;
// testdata/vectors/kvsm_blood.txt is written there and replayed by Replay.

func hexOrDash(b []byte) string {
	if len(b) == 0 {
		return "-"
	}
	return hex.EncodeToString(b)
}

func unhex(word string) ([]byte, error) {
	if word == "-" {
		return nil, nil
	}
	return hex.DecodeString(word)
}

func word(parts []string, name string) (string, error) {
	for _, p := range parts {
		if strings.HasPrefix(p, name+"=") {
			return p[len(name)+1:], nil
		}
	}
	return "", fmt.Errorf("no %s=", name)
}

func number(parts []string, name string) (uint64, error) {
	w, err := word(parts, name)
	if err != nil {
		return 0, err
	}
	return strconv.ParseUint(w, 10, 64)
}

func ids(parts []string, name string) ([]uint64, error) {
	w, err := word(parts, name)
	if err != nil || w == "-" {
		return nil, err
	}
	var out []uint64
	for _, p := range strings.Split(w, ",") {
		n, err := strconv.ParseUint(p, 10, 64)
		if err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, nil
}

func list(ids []uint64) string {
	if len(ids) == 0 {
		return "-"
	}
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = strconv.FormatUint(id, 10)
	}
	return strings.Join(parts, ",")
}

// Replay gives the entries of a vector file to a fresh machine and requires
// the same results, digests, snapshots and dump. From the first snapshot
// on, a second machine that was restored from it is given the entries too.
// It answers how many lines it checked.
func Replay(text string) (int, error) {
	limits := DefaultLimits()
	m := NewMachine(limits)
	var late *Machine
	started := false
	n := 0
	for at, raw := range strings.Split(text, "\n") {
		if raw == "" || strings.HasPrefix(raw, "#") {
			continue
		}
		fail := func(format string, args ...any) (int, error) {
			return n, fmt.Errorf("line %d: %s", at+1, fmt.Sprintf(format, args...))
		}
		parts := strings.Split(raw, " ")
		want := map[string]int{"limits": 5, "apply": 5, "skip": 3, "conf": 8, "digest": 3, "snapshot": 4, "dump": 2}[parts[0]]
		if want == 0 {
			return fail("unknown kind %q", parts[0])
		}
		if len(parts) != want {
			return fail("%s takes %d words", parts[0], want-1)
		}
		var index, term uint64
		if parts[0] != "limits" && parts[0] != "dump" {
			var err error
			if index, err = strconv.ParseUint(parts[1], 10, 64); err != nil {
				return fail("bad index")
			}
			if term, err = strconv.ParseUint(parts[2], 10, 64); err != nil {
				return fail("bad number")
			}
		}
		switch parts[0] {
		case "limits":
			if started {
				return fail("limits after the first entry")
			}
			var err [4]error
			limits.MaxKeyBytes, err[0] = number(parts, "key")
			limits.MaxValueBytes, err[1] = number(parts, "value")
			limits.MaxStoreBytes, err[2] = number(parts, "store")
			limits.MaxSessions, err[3] = number(parts, "sessions")
			for _, e := range err {
				if e != nil {
					return fail("%v", e)
				}
			}
			m = NewMachine(limits)
		case "apply":
			started = true
			command, err1 := unhex(parts[3])
			result, err2 := unhex(parts[4])
			if err1 != nil || err2 != nil {
				return fail("bad hex")
			}
			if got := m.Apply(index, term, command); !bytes.Equal(got, result) {
				return fail("entry %d answered %s", index, hexOrDash(got))
			}
			if late != nil && !bytes.Equal(late.Apply(index, term, command), result) {
				return fail("the restored machine answered entry %d differently", index)
			}
		case "skip":
			started = true
			m.Skip(index, term)
			if late != nil {
				late.Skip(index, term)
			}
		case "conf":
			started = true
			context, err := unhex(parts[3])
			if err != nil {
				return fail("bad hex")
			}
			conf := &pb.ConfState{}
			var errs [4]error
			conf.Voters, errs[0] = ids(parts, "voters")
			conf.Learners, errs[1] = ids(parts, "learners")
			conf.VotersOutgoing, errs[2] = ids(parts, "outgoing")
			conf.LearnersNext, errs[3] = ids(parts, "next")
			for _, e := range errs {
				if e != nil {
					return fail("%v", e)
				}
			}
			m.ConfChange(index, term, context, conf)
			if late != nil {
				late.ConfChange(index, term, context, conf)
			}
		case "digest":
			// The second word is the digest, not a term.
			if at, _ := m.Store.Applied(); at != index || m.Store.Digest() != term {
				return fail("at %d the digest is %d", at, m.Store.Digest())
			}
			if late != nil && late.Store.Digest() != term {
				return fail("the restored machine's digest is %d", late.Store.Digest())
			}
		case "snapshot":
			snap, err := unhex(parts[3])
			if err != nil {
				return fail("bad hex")
			}
			if !bytes.Equal(m.Snapshot(), snap) {
				return fail("the snapshot at %d is other bytes", index)
			}
			if late != nil && !bytes.Equal(late.Snapshot(), snap) {
				return fail("the restored machine's snapshot at %d is other bytes", index)
			}
			fresh := NewMachine(limits)
			if !fresh.Restore(index, term, snap) {
				return fail("the snapshot at %d does not restore", index)
			}
			if !bytes.Equal(fresh.Snapshot(), snap) {
				return fail("restored and taken again, the snapshot at %d is other bytes", index)
			}
			if late == nil {
				late = fresh
			}
		case "dump":
			dump, err := unhex(parts[1])
			if err != nil {
				return fail("bad hex")
			}
			if !bytes.Equal(m.Store.Dump(), dump) {
				return fail("the dump is other bytes")
			}
			if late != nil && !bytes.Equal(late.Store.Dump(), dump) {
				return fail("the restored machine's dump is other bytes")
			}
		}
		n++
	}
	return n, nil
}

// rng is SplitMix64: the vectors are the same on every run.
type rng struct{ state uint64 }

func (r *rng) next() uint64 {
	r.state += 0x9E3779B97F4A7C15
	z := r.state
	z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
	z = (z ^ (z >> 27)) * 0x94D049BB133111EB
	return z ^ (z >> 31)
}

func (r *rng) below(n uint64) uint64 {
	if n == 0 {
		return 0
	}
	return r.next() % n
}

func (r *rng) key() []byte {
	switch r.below(40) {
	case 0:
		return nil
	case 1:
		return []byte(fmt.Sprintf("a-key-that-is-too-long-%d", r.below(3)))
	case 2:
		return []byte{0xfe, 0x00, byte(r.below(4))}
	}
	return []byte(fmt.Sprintf("g%d", r.below(14)))
}

func (r *rng) value() []byte {
	switch r.below(30) {
	case 0:
		return nil
	case 1:
		return bytes.Repeat([]byte{0xab}, 49+int(r.below(4)))
	case 2:
		return bytes.Repeat([]byte{byte(r.below(256))}, 30+int(r.below(18)))
	}
	return []byte(fmt.Sprintf("w%d", r.below(500)))
}

// command is a random command as bytes: of every kind, over few keys and
// few sessions, with what the store must refuse among it.
func (r *rng) command(sessions []uint64, index uint64) []byte {
	key, value := r.key(), r.value()
	var session, seq uint64
	switch {
	case len(sessions) == 0 || r.below(4) == 0:
	case r.below(25) == 0:
		session = 1 + r.below(60)
	default:
		back := uint64(len(sessions))
		if back > 8 {
			back = 8
		}
		session = sessions[uint64(len(sessions))-1-r.below(back)]
	}
	if session != 0 && r.below(30) != 0 {
		seq = index/10 + r.below(3)
	}
	c := Command{Session: session, Seq: seq, Key: key, Value: value}
	switch r.below(24) {
	case 0, 1:
		c = Command{Kind: OpenSession}
	case 2:
		c = Command{Kind: CloseSession, Session: 5}
		if len(sessions) > 0 {
			c.Session = sessions[r.below(uint64(len(sessions)))]
		}
	case 3, 4, 5, 6, 7, 8, 9, 10:
		c.Kind = Put
	case 11, 12, 13:
		c.Kind = Delete
	case 14, 15:
		c = Command{Kind: SetClientAddress, ID: 1 + r.below(7), Address: fmt.Sprintf("10.0.0.%d:2379", r.below(4))}
		if r.below(20) == 0 {
			c.Address = strings.Repeat("y", 256)
		}
	case 16, 17, 18:
		c.Kind, c.Compare, c.Version, c.Delete = Cas, TestVersion, r.below(4), r.below(5) == 0
	case 19, 20:
		c.Kind, c.Compare, c.Expect, c.Delete = Cas, TestValue, r.value(), r.below(5) == 0
	case 21, 22:
		c.Kind, c.Compare, c.Revision, c.Delete = Cas, TestModRevision, r.below(60), r.below(5) == 0
	default:
		// Bytes that are no command.
		good := Command{Kind: Delete, Key: key}.Encode()
		switch r.below(4) {
		case 0:
			return good[:len(good)-1]
		case 1:
			return append(good, 7)
		case 2:
			good[1] = 9
			return good
		}
		return []byte{Format}
	}
	return c.Encode()
}

func (r *rng) someIDs(most int) []uint64 {
	var out []uint64
	for id := uint64(1); id <= 6; id++ {
		if len(out) < most && r.below(3) == 0 {
			out = append(out, id)
		}
	}
	return out
}

func (r *rng) context() []byte {
	switch r.below(8) {
	case 0:
		return nil
	case 1:
		return []byte("PMA1 cut short")
	}
	var named []Member
	for i := r.below(3) + 1; i > 0; i-- {
		named = append(named, Member{ID: 1 + r.below(7), Address: fmt.Sprintf("10.0.0.%d:2380", r.below(5))})
	}
	return EncodeContext(named)
}

// Entries is how many log entries Write's file holds.
const Entries = 3000

// Write writes the vector file of the Go state machine and answers how
// many lines it has.
func Write(w io.Writer) (int, error) {
	r := &rng{state: 0x60D37}
	limits := Limits{MaxKeyBytes: 20, MaxValueBytes: 48, MaxStoreBytes: 72, MaxSessions: 5, MaxRangePairs: 1000, MaxRangeBytes: 2_097_152}
	m := NewMachine(limits)
	var buf bytes.Buffer
	buf.WriteString("# pact.kv state machine vectors, written by the Go port of the state machine (interop/go/kvsm).\n")
	buf.WriteString("# Written by `go test ./kvsm -update`. Do not edit.\n")
	fmt.Fprintf(&buf, "limits key=%d value=%d store=%d sessions=%d\n", limits.MaxKeyBytes, limits.MaxValueBytes, limits.MaxStoreBytes, limits.MaxSessions)
	lines := 3
	var sessions []uint64
	for index := uint64(1); index <= Entries; index++ {
		term := 2 + index/350
		switch pick := r.below(40); {
		case pick == 0:
			m.Skip(index, term)
			fmt.Fprintf(&buf, "skip %d %d\n", index, term)
		case pick < 3:
			conf := &pb.ConfState{Voters: r.someIDs(5), Learners: r.someIDs(2), VotersOutgoing: r.someIDs(1), LearnersNext: r.someIDs(1)}
			context := r.context()
			m.ConfChange(index, term, context, conf)
			fmt.Fprintf(&buf, "conf %d %d %s voters=%s learners=%s outgoing=%s next=%s\n", index, term, hexOrDash(context), list(conf.Voters), list(conf.Learners), list(conf.VotersOutgoing), list(conf.LearnersNext))
		default:
			command := r.command(sessions, index)
			result := m.Apply(index, term, command)
			if len(command) == 2 && command[1] == byte(OpenSession) {
				sessions = append(sessions, index)
			}
			fmt.Fprintf(&buf, "apply %d %d %s %s\n", index, term, hexOrDash(command), hexOrDash(result))
		}
		lines++
		if index%100 == 0 {
			fmt.Fprintf(&buf, "digest %d %d\n", index, m.Store.Digest())
			lines++
		}
		if index == 900 || index == 2100 || index == Entries {
			fmt.Fprintf(&buf, "snapshot %d %d %s\n", index, term, hexOrDash(m.Snapshot()))
			lines++
		}
	}
	fmt.Fprintf(&buf, "dump %s\n", hexOrDash(m.Store.Dump()))
	lines++
	_, err := w.Write(buf.Bytes())
	return lines, err
}
