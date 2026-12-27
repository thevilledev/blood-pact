// Package kvsm is the key-value state machine of Blood Pact in Go: a port
// of pkg/pact/kv (store.blood, wire.blood) and of the runtime's replicated
// conventions (pkg/pact/runtime/members.blood). Given the same log it holds
// the same state as the Blood store and writes the same snapshot, byte for
// byte; testdata/vectors/kvsm_*.txt hold the evidence in both directions.
//
// Everything is big-endian; a byte string is its length in four bytes and
// then the bytes. Decoding fails closed.
package kvsm

import (
	"encoding/binary"
	"errors"
	"unicode/utf8"
)

// Format is the version of the command and snapshot formats.
const Format = 1

// ErrBad is bytes that are not what they were expected to be.
var ErrBad = errors.New("kvsm: bad bytes")

func putU32(out []byte, v uint32) []byte { return binary.BigEndian.AppendUint32(out, v) }
func putU64(out []byte, v uint64) []byte { return binary.BigEndian.AppendUint64(out, v) }

func putBytes(out []byte, b []byte) []byte {
	out = putU32(out, uint32(len(b)))
	return append(out, b...)
}

func putBool(out []byte, b bool) []byte {
	if b {
		return append(out, 1)
	}
	return append(out, 0)
}

// reader takes values off the front of data; bad is set once and stays.
type reader struct {
	data []byte
	at   int
	bad  bool
}

func (r *reader) u8() byte {
	if r.bad || r.at+1 > len(r.data) {
		r.bad = true
		return 0
	}
	v := r.data[r.at]
	r.at++
	return v
}

func (r *reader) boolean() bool {
	switch r.u8() {
	case 0:
		return false
	case 1:
		return true
	default:
		r.bad = true
		return false
	}
}

func (r *reader) u32() uint64 {
	if r.bad || r.at+4 > len(r.data) {
		r.bad = true
		return 0
	}
	v := binary.BigEndian.Uint32(r.data[r.at:])
	r.at += 4
	return uint64(v)
}

func (r *reader) u64() uint64 {
	if r.bad || r.at+8 > len(r.data) {
		r.bad = true
		return 0
	}
	v := binary.BigEndian.Uint64(r.data[r.at:])
	r.at += 8
	return v
}

func (r *reader) bytes() []byte {
	n := r.u32()
	if r.bad || uint64(r.at)+n > uint64(len(r.data)) {
		r.bad = true
		return nil
	}
	v := append([]byte{}, r.data[r.at:r.at+int(n)]...)
	r.at += int(n)
	return v
}

func (r *reader) str() string {
	b := r.bytes()
	if r.bad || !utf8.Valid(b) {
		r.bad = true
		return ""
	}
	return string(b)
}

func (r *reader) done() bool { return !r.bad && r.at == len(r.data) }

// Test is what a comparison of a Cas command looks at.
type Test uint8

const (
	TestVersion Test = iota
	TestValue
	TestModRevision
)

// Kind is the kind of a Command.
type Kind uint8

const (
	OpenSession      Kind = 1
	CloseSession     Kind = 2
	Put              Kind = 3
	Delete           Kind = 4
	Cas              Kind = 5
	SetClientAddress Kind = 6
)

// Command is a command of the replicated log. Session and Seq are zero for
// a write outside any session. Which fields count depends on Kind.
type Command struct {
	Kind     Kind
	Session  uint64
	Seq      uint64
	Key      []byte
	Value    []byte
	Compare  Test
	Version  uint64
	Expect   []byte
	Revision uint64
	Delete   bool
	// SetClientAddress: member ID serves clients at Address.
	ID      uint64
	Address string
}

// Encode is Command.encode of wire.blood.
func (c Command) Encode() []byte {
	out := []byte{Format, byte(c.Kind)}
	switch c.Kind {
	case OpenSession:
	case CloseSession:
		out = putU64(out, c.Session)
	case Put:
		out = putU64(out, c.Session)
		out = putU64(out, c.Seq)
		out = putBytes(out, c.Key)
		out = putBytes(out, c.Value)
	case Delete:
		out = putU64(out, c.Session)
		out = putU64(out, c.Seq)
		out = putBytes(out, c.Key)
	case Cas:
		out = putU64(out, c.Session)
		out = putU64(out, c.Seq)
		out = putBytes(out, c.Key)
		out = append(out, byte(c.Compare))
		out = putU64(out, c.Version)
		out = putBytes(out, c.Expect)
		out = putU64(out, c.Revision)
		out = putBytes(out, c.Value)
		out = putBool(out, c.Delete)
	case SetClientAddress:
		out = putU64(out, c.ID)
		out = putBytes(out, []byte(c.Address))
	}
	return out
}

// DecodeCommand reads Encode's bytes, which must be all of data.
func DecodeCommand(data []byte) (Command, error) {
	r := &reader{data: data}
	if r.u8() != Format {
		return Command{}, ErrBad
	}
	c := Command{Kind: Kind(r.u8())}
	switch c.Kind {
	case OpenSession:
	case CloseSession:
		c.Session = r.u64()
	case Put:
		c.Session = r.u64()
		c.Seq = r.u64()
		c.Key = r.bytes()
		c.Value = r.bytes()
	case Delete:
		c.Session = r.u64()
		c.Seq = r.u64()
		c.Key = r.bytes()
	case Cas:
		c.Session = r.u64()
		c.Seq = r.u64()
		c.Key = r.bytes()
		t := r.u8()
		if t > 2 {
			return Command{}, ErrBad
		}
		c.Compare = Test(t)
		c.Version = r.u64()
		c.Expect = r.bytes()
		c.Revision = r.u64()
		c.Value = r.bytes()
		c.Delete = r.boolean()
	case SetClientAddress:
		c.ID = r.u64()
		c.Address = r.str()
	default:
		return Command{}, ErrBad
	}
	if !r.done() {
		return Command{}, ErrBad
	}
	return c, nil
}

// Verdict is how the state machine answered a command.
type Verdict uint8

const (
	Done Verdict = iota
	NoSession
	Stale
	Invalid
	TooLarge
	Full
)

// Outcome is the state machine's answer to a command: 34 bytes. See the
// table at Outcome in wire.blood for what Flag, A and B mean.
type Outcome struct {
	Verdict Verdict
	Index   uint64
	Term    uint64
	Flag    bool
	A       uint64
	B       uint64
}

func (o Outcome) Encode() []byte {
	out := make([]byte, 0, 34)
	out = append(out, byte(o.Verdict))
	out = putU64(out, o.Index)
	out = putU64(out, o.Term)
	out = putBool(out, o.Flag)
	out = putU64(out, o.A)
	out = putU64(out, o.B)
	return out
}

func DecodeOutcome(data []byte) (Outcome, error) {
	r := &reader{data: data}
	v := r.u8()
	if v > 5 {
		return Outcome{}, ErrBad
	}
	o := Outcome{Verdict: Verdict(v)}
	o.Index = r.u64()
	o.Term = r.u64()
	o.Flag = r.boolean()
	o.A = r.u64()
	o.B = r.u64()
	if !r.done() {
		return Outcome{}, ErrBad
	}
	return o, nil
}

// Pair is one key as the store holds it.
type Pair struct {
	Key            []byte
	Value          []byte
	Version        uint64
	CreateRevision uint64
	ModRevision    uint64
}

// MemberInfo is one member as the store knows it.
type MemberInfo struct {
	ID uint64
	// Where its Raft transport listens.
	Peer string
	// Where it serves clients; empty until someone has said.
	Client  string
	Learner bool
}
