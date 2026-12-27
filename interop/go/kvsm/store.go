package kvsm

import (
	"bytes"
	"sort"

	pb "go.etcd.io/raft/v3/raftpb"
)

// Limits are the bounds of a store. They are part of the state machine:
// every node of a cluster must run with the same.
type Limits struct {
	MaxKeyBytes   uint64
	MaxValueBytes uint64
	// Bytes of keys and values the store holds at most.
	MaxStoreBytes uint64
	// Sessions kept at most. One more evicts the session that has not been
	// used for the longest, counted in log entries.
	MaxSessions uint64
	// The most keys one range read returns, and the most bytes.
	MaxRangePairs uint64
	MaxRangeBytes uint64
}

// DefaultLimits are those of pkg/pact/kv.
func DefaultLimits() Limits {
	return Limits{MaxKeyBytes: 4096, MaxValueBytes: 1_048_576, MaxStoreBytes: 268_435_456, MaxSessions: 10_000, MaxRangePairs: 1000, MaxRangeBytes: 2_097_152}
}

type item struct {
	value          []byte
	version        uint64
	createRevision uint64
	modRevision    uint64
}

// session is one client session: the highest sequence number applied, the
// answer to it, and the index of the entry that last used the session.
type session struct {
	seq    uint64
	used   uint64
	result []byte
}

// Tally counts what this node's store did since it started. Not part of
// the state.
type Tally struct {
	Commands uint64
	Repeats  uint64
	Evicted  uint64
}

// Sabotage, when set, changes one rule of the state machine: a
// compare-and-swap on a key's version also succeeds when the key is one
// version further than expected. Only for showing that the mixed-cluster
// checks can fail (interop/mixed.sh); never set otherwise.
var Sabotage bool

// Store is the state machine: an ordered map from keys to values, the table
// of client sessions that makes writes exactly-once, and what the store
// knows of the members. A port of Store in pkg/pact/kv/store.blood.
type Store struct {
	Limits Limits
	data   map[string]*item
	// The keys of data, ascending.
	keys []string
	// Bytes of keys and values in data.
	bytes    uint64
	sessions map[uint64]*session
	// The sessions by the entry that last used them.
	byUse map[uint64]uint64
	// Ascending by id.
	members []MemberInfo
	// The last entry applied.
	index uint64
	term  uint64
	Tally Tally
}

func NewStore(limits Limits) *Store {
	return &Store{Limits: limits, data: map[string]*item{}, sessions: map[uint64]*session{}, byUse: map[uint64]uint64{}}
}

// Applied is the last entry applied, and its term.
func (s *Store) Applied() (index, term uint64) { return s.index, s.term }

func (s *Store) Len() uint64      { return uint64(len(s.data)) }
func (s *Store) Bytes() uint64    { return s.bytes }
func (s *Store) Sessions() uint64 { return uint64(len(s.sessions)) }

// KeyOK says whether a key may be stored at all.
func (l Limits) KeyOK(key []byte) Verdict {
	if len(key) == 0 {
		return Invalid
	}
	if uint64(len(key)) > l.MaxKeyBytes {
		return TooLarge
	}
	return Done
}

func (s *Store) put(key, value []byte, index uint64) Outcome {
	no := Outcome{Verdict: s.Limits.KeyOK(key), Index: index, Term: s.term}
	if no.Verdict != Done {
		return no
	}
	if uint64(len(value)) > s.Limits.MaxValueBytes {
		return Outcome{Verdict: TooLarge, Index: index, Term: s.term}
	}
	k := string(key)
	was := s.data[k]
	var oldBytes uint64
	if was != nil {
		oldBytes = uint64(len(key) + len(was.value))
	}
	after := s.bytes - oldBytes + uint64(len(key)+len(value))
	if after > s.Limits.MaxStoreBytes && after > s.bytes {
		return Outcome{Verdict: Full, Index: index, Term: s.term}
	}
	version, createRevision := uint64(1), index
	if was != nil {
		version, createRevision = was.version+1, was.createRevision
	} else {
		at := sort.SearchStrings(s.keys, k)
		s.keys = append(s.keys, "")
		copy(s.keys[at+1:], s.keys[at:])
		s.keys[at] = k
	}
	s.data[k] = &item{value: append([]byte{}, value...), version: version, createRevision: createRevision, modRevision: index}
	s.bytes = after
	return Outcome{Verdict: Done, Index: index, Term: s.term, A: version}
}

func (s *Store) delete(key []byte, index uint64) Outcome {
	k := string(key)
	it := s.data[k]
	if it == nil {
		return Outcome{Verdict: Done, Index: index, Term: s.term, Flag: false}
	}
	delete(s.data, k)
	at := sort.SearchStrings(s.keys, k)
	s.keys = append(s.keys[:at], s.keys[at+1:]...)
	s.bytes -= uint64(len(key) + len(it.value))
	return Outcome{Verdict: Done, Index: index, Term: s.term, Flag: true}
}

// stamp is the key's version and mod revision; zeros if it is not there.
func (s *Store) stamp(key []byte) (uint64, uint64) {
	if it := s.data[string(key)]; it != nil {
		return it.version, it.modRevision
	}
	return 0, 0
}

func (s *Store) holds(c Command) bool {
	it := s.data[string(c.Key)]
	if it == nil {
		switch c.Compare {
		case TestVersion:
			return c.Version == 0
		case TestModRevision:
			return c.Revision == 0
		}
		return false
	}
	switch c.Compare {
	case TestVersion:
		return it.version == c.Version || (Sabotage && it.version == c.Version+1)
	case TestValue:
		return bytes.Equal(it.value, c.Expect)
	default:
		return it.modRevision == c.Revision
	}
}

// execute carries out a write. The session, if any, has been checked.
func (s *Store) execute(c Command, index uint64) Outcome {
	switch c.Kind {
	case Put:
		return s.put(c.Key, c.Value, index)
	case Delete:
		return s.delete(c.Key, index)
	case Cas:
		if !s.holds(c) {
			a, b := s.stamp(c.Key)
			return Outcome{Verdict: Done, Index: index, Term: s.term, Flag: false, A: a, B: b}
		}
		var did Outcome
		if c.Delete {
			did = s.delete(c.Key, index)
		} else {
			did = s.put(c.Key, c.Value, index)
		}
		if did.Verdict != Done {
			return did
		}
		a, b := s.stamp(c.Key)
		return Outcome{Verdict: Done, Index: index, Term: s.term, Flag: true, A: a, B: b}
	}
	return Outcome{Verdict: Invalid, Index: index, Term: s.term}
}

// touch notes that the session was used by the entry at index.
func (s *Store) touch(id, seq uint64, result []byte, index uint64) {
	was := s.sessions[id]
	if was == nil {
		return
	}
	delete(s.byUse, was.used)
	s.byUse[index] = id
	s.sessions[id] = &session{seq: seq, used: index, result: result}
}

// inSession is a write that carries a session: carried out once per
// sequence number.
func (s *Store) inSession(c Command, index uint64) []byte {
	known := s.sessions[c.Session]
	if known == nil {
		return Outcome{Verdict: NoSession, Index: index, Term: s.term}.Encode()
	}
	if c.Seq == 0 {
		return Outcome{Verdict: Invalid, Index: index, Term: s.term}.Encode()
	}
	if c.Seq < known.seq {
		return Outcome{Verdict: Stale, Index: index, Term: s.term}.Encode()
	}
	if c.Seq == known.seq {
		// Sent again: the answer it got the first time, and nothing else.
		s.Tally.Repeats++
		result := known.result
		s.touch(c.Session, c.Seq, result, index)
		return result
	}
	result := s.execute(c, index).Encode()
	s.touch(c.Session, c.Seq, result, index)
	return result
}

func (s *Store) openSession(index uint64) Outcome {
	// The id of a session is the index of the entry that opened it.
	s.sessions[index] = &session{seq: 0, used: index, result: []byte{}}
	s.byUse[index] = index
	for uint64(len(s.sessions)) > s.Limits.MaxSessions {
		if len(s.byUse) == 0 {
			break
		}
		first := true
		var oldest uint64
		for used := range s.byUse {
			if first || used < oldest {
				oldest, first = used, false
			}
		}
		id := s.byUse[oldest]
		delete(s.byUse, oldest)
		delete(s.sessions, id)
		s.Tally.Evicted++
	}
	return Outcome{Verdict: Done, Index: index, Term: s.term, A: index}
}

func (s *Store) closeSession(id, index uint64) Outcome {
	e := s.sessions[id]
	if e == nil {
		return Outcome{Verdict: Done, Index: index, Term: s.term, Flag: false}
	}
	delete(s.sessions, id)
	delete(s.byUse, e.used)
	return Outcome{Verdict: Done, Index: index, Term: s.term, Flag: true}
}

func (s *Store) setClientAddress(id uint64, address string, index uint64) Outcome {
	if len(address) > MaxAddressBytes {
		return Outcome{Verdict: TooLarge, Index: index, Term: s.term}
	}
	for i := range s.members {
		if s.members[i].ID == id {
			s.members[i].Client = address
			return Outcome{Verdict: Done, Index: index, Term: s.term, Flag: true}
		}
	}
	return Outcome{Verdict: Done, Index: index, Term: s.term, Flag: false}
}

// Run applies the command of the entry at index and answers its result.
func (s *Store) Run(index, term uint64, data []byte) []byte {
	s.index = index
	s.term = term
	s.Tally.Commands++
	c, err := DecodeCommand(data)
	if err != nil {
		return Outcome{Verdict: Invalid, Index: index, Term: term}.Encode()
	}
	switch c.Kind {
	case OpenSession:
		return s.openSession(index).Encode()
	case CloseSession:
		return s.closeSession(c.Session, index).Encode()
	case SetClientAddress:
		return s.setClientAddress(c.ID, c.Address, index).Encode()
	}
	if c.Session == 0 {
		return s.execute(c, index).Encode()
	}
	return s.inSession(c, index)
}

// Skip notes an entry without a command.
func (s *Store) Skip(index, term uint64) {
	s.index = index
	s.term = term
}

// Reconfigure brings the members in step with an applied configuration
// change: context is the change's context bytes and conf the configuration
// it left.
func (s *Store) Reconfigure(index, term uint64, context []byte, conf *pb.ConfState) {
	s.index = index
	s.term = term
	var kept []MemberInfo
	for _, m := range s.members {
		if ConfNames(conf, m.ID) {
			kept = append(kept, m)
		}
	}
	for _, group := range confGroups(conf) {
		for _, id := range group {
			there := false
			for _, m := range kept {
				if m.ID == id {
					there = true
				}
			}
			if !there {
				kept = append(kept, MemberInfo{ID: id})
			}
		}
	}
	sort.SliceStable(kept, func(i, j int) bool { return kept[i].ID < kept[j].ID })
	named, _ := DecodeContext(context)
	for i := range kept {
		kept[i].Learner = hasID(conf.Learners, kept[i].ID) && !hasID(conf.Voters, kept[i].ID)
		for _, n := range named {
			if n.ID == kept[i].ID {
				kept[i].Peer = n.Address
			}
		}
	}
	s.members = kept
}

// Get answers the key as the store holds it.
func (s *Store) Get(key []byte) (Pair, bool) {
	it := s.data[string(key)]
	if it == nil {
		return Pair{}, false
	}
	return Pair{Key: append([]byte{}, key...), Value: it.value, Version: it.version, CreateRevision: it.createRevision, ModRevision: it.modRevision}, true
}

// Range answers the keys from start (empty: the first) up to but not
// including end (empty: no end) that begin with prefix, at most limit; more
// says that the range holds more, from key next on.
func (s *Store) Range(start, end, prefix []byte, limit uint64, keysOnly bool) (pairs []Pair, more bool, next []byte) {
	// A prefix narrows the interval: nothing below it begins with it.
	from := start
	if len(prefix) > 0 && bytes.Compare(start, prefix) < 0 {
		from = prefix
	}
	at := 0
	if len(from) > 0 {
		at = sort.SearchStrings(s.keys, string(from))
	}
	most := limit
	if limit == 0 || limit > s.Limits.MaxRangePairs {
		most = s.Limits.MaxRangePairs
	}
	budget := s.Limits.MaxRangeBytes
	var size uint64
	for ; at < len(s.keys); at++ {
		k := s.keys[at]
		if len(end) > 0 && k >= string(end) {
			break
		}
		if len(prefix) > 0 && !bytes.HasPrefix([]byte(k), prefix) {
			break
		}
		it := s.data[k]
		cost := uint64(len(k))
		if !keysOnly {
			cost += uint64(len(it.value))
		}
		// One pair always goes, however large: a range of one key works.
		if uint64(len(pairs)) >= most || (len(pairs) > 0 && size+cost > budget) {
			return pairs, true, []byte(k)
		}
		size += cost
		p := Pair{Key: []byte(k), Version: it.version, CreateRevision: it.createRevision, ModRevision: it.modRevision}
		if !keysOnly {
			p.Value = it.value
		}
		pairs = append(pairs, p)
	}
	return pairs, false, nil
}

// Members answers the member table, ascending by id.
func (s *Store) Members() []MemberInfo { return append([]MemberInfo{}, s.members...) }

// ClientAddress answers where member id serves clients; empty if unknown.
func (s *Store) ClientAddress(id uint64) string {
	for _, m := range s.members {
		if m.ID == id {
			return m.Client
		}
	}
	return ""
}

// Digest is a checksum of the whole state: FNV-1a over Dump.
func (s *Store) Digest() uint64 {
	h := uint64(0xcbf29ce484222325)
	for _, b := range s.Dump() {
		h = (h ^ uint64(b)) * 0x100000001b3
	}
	return h
}

const storeMagic = "PKV"

// Dump is the whole state as bytes: PKV, the format version, the last
// applied index and term, then the keys in order, the sessions by id and
// the members by id, each list behind its length.
func (s *Store) Dump() []byte {
	out := make([]byte, 0, 64+int(s.bytes)+len(s.data)*32+len(s.sessions)*64)
	out = append(out, storeMagic...)
	out = append(out, Format)
	out = putU64(out, s.index)
	out = putU64(out, s.term)
	out = putU64(out, uint64(len(s.keys)))
	for _, k := range s.keys {
		it := s.data[k]
		out = putBytes(out, []byte(k))
		out = putBytes(out, it.value)
		out = putU64(out, it.version)
		out = putU64(out, it.createRevision)
		out = putU64(out, it.modRevision)
	}
	ids := make([]uint64, 0, len(s.sessions))
	for id := range s.sessions {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	out = putU64(out, uint64(len(ids)))
	for _, id := range ids {
		e := s.sessions[id]
		out = putU64(out, id)
		out = putU64(out, e.seq)
		out = putU64(out, e.used)
		out = putBytes(out, e.result)
	}
	out = putU64(out, uint64(len(s.members)))
	for _, m := range s.members {
		out = putU64(out, m.ID)
		out = putBytes(out, []byte(m.Peer))
		out = putBytes(out, []byte(m.Client))
		out = putBool(out, m.Learner)
	}
	return out
}

// Load reads Dump's bytes into an empty store with limits.
func Load(limits Limits, data []byte) (*Store, error) {
	s := NewStore(limits)
	if len(data) < 4 || string(data[:3]) != storeMagic || data[3] != Format {
		return nil, ErrBad
	}
	r := &reader{data: data, at: 4}
	s.index = r.u64()
	s.term = r.u64()
	keys := r.u64()
	for i := uint64(0); i < keys && !r.bad; i++ {
		key := r.bytes()
		it := &item{}
		it.value = r.bytes()
		it.version = r.u64()
		it.createRevision = r.u64()
		it.modRevision = r.u64()
		if r.bad {
			break
		}
		if _, twice := s.data[string(key)]; twice {
			return nil, ErrBad
		}
		s.bytes += uint64(len(key) + len(it.value))
		s.data[string(key)] = it
		s.keys = append(s.keys, string(key))
	}
	sessions := r.u64()
	for i := uint64(0); i < sessions && !r.bad; i++ {
		id := r.u64()
		e := &session{}
		e.seq = r.u64()
		e.used = r.u64()
		e.result = r.bytes()
		if r.bad {
			break
		}
		if _, twice := s.sessions[id]; twice {
			return nil, ErrBad
		}
		if _, twice := s.byUse[e.used]; twice {
			return nil, ErrBad
		}
		s.sessions[id] = e
		s.byUse[e.used] = id
	}
	members := r.u64()
	for i := uint64(0); i < members && !r.bad; i++ {
		m := MemberInfo{ID: r.u64()}
		m.Peer = r.str()
		m.Client = r.str()
		m.Learner = r.boolean()
		s.members = append(s.members, m)
	}
	if !r.done() {
		return nil, ErrBad
	}
	// Blood's map takes the keys in any order; so does this.
	sort.Strings(s.keys)
	return s, nil
}

// Restore replaces the state with a snapshot taken at index. It answers
// false, and changes nothing, if the bytes are not such a snapshot.
func (s *Store) Restore(index, term uint64, data []byte) bool {
	loaded, err := Load(s.Limits, data)
	if err != nil || loaded.index != index {
		return false
	}
	tally := s.Tally
	*s = *loaded
	s.Tally = tally
	return true
}
