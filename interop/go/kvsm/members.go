package kvsm

import (
	"encoding/binary"
	"sort"
	"unicode/utf8"

	pb "go.etcd.io/raft/v3/raftpb"
)

// Member is one member of the cluster: its Raft id and where its transport
// listens (host:port). A port of pkg/pact/runtime/members.blood.
type Member struct {
	ID      uint64
	Address string
}

const (
	contextMagic  = "PMA1"
	snapshotMagic = "PRS1"
	// MaxAddressBytes is the longest address the book takes.
	MaxAddressBytes = 255
)

func putMember(out []byte, m Member) []byte {
	out = putU64(out, m.ID)
	n := len(m.Address)
	if n > MaxAddressBytes {
		n = MaxAddressBytes
	}
	out = append(out, byte(n))
	return append(out, m.Address[:n]...)
}

// EncodeContext is the context bytes of a configuration change that adds or
// re-addresses members: PMA1, then for each member its id (8 bytes,
// big-endian), the length of its address (1 byte) and the address.
func EncodeContext(members []Member) []byte {
	out := []byte(contextMagic)
	for _, m := range members {
		out = putMember(out, m)
	}
	return out
}

// DecodeContext answers the members a context names; ok is false when the
// bytes are not a context of this runtime.
func DecodeContext(data []byte) (members []Member, ok bool) {
	if len(data) < 4 || string(data[:4]) != contextMagic {
		return nil, false
	}
	at := 4
	for at < len(data) {
		if at+9 > len(data) {
			return nil, false
		}
		id := binary.BigEndian.Uint64(data[at:])
		n := int(data[at+8])
		at += 9
		if at+n > len(data) || !utf8.Valid(data[at:at+n]) {
			return nil, false
		}
		members = append(members, Member{ID: id, Address: string(data[at : at+n])})
		at += n
	}
	return members, true
}

func hasID(ids []uint64, id uint64) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

// ConfNames says whether conf names id at all: as voter, learner, outgoing
// voter or learner-to-be.
func ConfNames(conf *pb.ConfState, id uint64) bool {
	return hasID(conf.Voters, id) || hasID(conf.Learners, id) || hasID(conf.VotersOutgoing, id) || hasID(conf.LearnersNext, id)
}

func confGroups(conf *pb.ConfState) [4][]uint64 {
	return [4][]uint64{conf.Voters, conf.Learners, conf.VotersOutgoing, conf.LearnersNext}
}

// Book is the address book: the address of every node the configuration
// names, and the ids that were removed from it.
type Book struct {
	// Ascending by id.
	Members []Member
	// Ids that left the configuration, ascending.
	Removed []uint64
}

// Address of member id; empty if it is not a member or not known.
func (b *Book) Address(id uint64) string {
	for _, m := range b.Members {
		if m.ID == id {
			return m.Address
		}
	}
	return ""
}

func (b *Book) Contains(id uint64) bool {
	for _, m := range b.Members {
		if m.ID == id {
			return true
		}
	}
	return false
}

// WasRemoved says whether id was a member once and left.
func (b *Book) WasRemoved(id uint64) bool { return hasID(b.Removed, id) }

func (b *Book) set(id uint64, address string) {
	for i := range b.Members {
		if b.Members[i].ID == id {
			b.Members[i].Address = address
			return
		}
	}
	b.Members = append(b.Members, Member{ID: id, Address: address})
	sort.SliceStable(b.Members, func(i, j int) bool { return b.Members[i].ID < b.Members[j].ID })
}

// Apply brings the book in step with one applied configuration change:
// context is the change's context bytes and conf the configuration it left.
func (b *Book) Apply(context []byte, conf *pb.ConfState) {
	if named, ok := DecodeContext(context); ok {
		for _, m := range named {
			if ConfNames(conf, m.ID) {
				b.set(m.ID, m.Address)
			}
		}
	}
	for _, group := range confGroups(conf) {
		for _, id := range group {
			if !b.Contains(id) {
				b.set(id, "")
			}
		}
	}
	var kept []Member
	for _, m := range b.Members {
		if ConfNames(conf, m.ID) {
			kept = append(kept, m)
		} else if !hasID(b.Removed, m.ID) {
			b.Removed = append(b.Removed, m.ID)
			sort.Slice(b.Removed, func(i, j int) bool { return b.Removed[i] < b.Removed[j] })
		}
	}
	b.Members = kept
	var gone []uint64
	for _, id := range b.Removed {
		if !ConfNames(conf, id) {
			gone = append(gone, id)
		}
	}
	b.Removed = gone
}

// Encode is the book as bytes, for the snapshot.
func (b *Book) Encode() []byte {
	out := putU32(nil, uint32(len(b.Members)))
	for _, m := range b.Members {
		out = putMember(out, m)
	}
	out = putU32(out, uint32(len(b.Removed)))
	for _, id := range b.Removed {
		out = putU64(out, id)
	}
	return out
}

// DecodeBook reads Encode's bytes, which must be all of data.
func DecodeBook(data []byte) (*Book, bool) {
	b := &Book{}
	if len(data) < 4 {
		return nil, false
	}
	count := binary.BigEndian.Uint32(data)
	at := 4
	for i := uint32(0); i < count; i++ {
		if at+9 > len(data) {
			return nil, false
		}
		id := binary.BigEndian.Uint64(data[at:])
		n := int(data[at+8])
		at += 9
		if at+n > len(data) || !utf8.Valid(data[at:at+n]) {
			return nil, false
		}
		b.Members = append(b.Members, Member{ID: id, Address: string(data[at : at+n])})
		at += n
	}
	if at+4 > len(data) {
		return nil, false
	}
	gone := uint64(binary.BigEndian.Uint32(data[at:]))
	at += 4
	if uint64(at)+gone*8 != uint64(len(data)) {
		return nil, false
	}
	for i := uint64(0); i < gone; i++ {
		b.Removed = append(b.Removed, binary.BigEndian.Uint64(data[at:]))
		at += 8
	}
	return b, true
}

// Machine is the state machine a node drives: the store, and beside it the
// runtime's own replicated state, the address book. Its snapshot is PRS1,
// the length of the encoded book (4 bytes, big-endian), the book, then the
// store's snapshot.
type Machine struct {
	Store *Store
	Book  Book
}

func NewMachine(limits Limits) *Machine { return &Machine{Store: NewStore(limits)} }

// Apply applies the command of a normal entry and answers its result.
func (m *Machine) Apply(index, term uint64, data []byte) []byte {
	return m.Store.Run(index, term, data)
}

// Skip notes an entry without a command.
func (m *Machine) Skip(index, term uint64) { m.Store.Skip(index, term) }

// ConfChange notes an applied configuration change with its context bytes
// and the configuration it left.
func (m *Machine) ConfChange(index, term uint64, context []byte, conf *pb.ConfState) {
	m.Book.Apply(context, conf)
	m.Store.Reconfigure(index, term, context, conf)
}

// Snapshot is the whole state as bytes.
func (m *Machine) Snapshot() []byte {
	book := m.Book.Encode()
	app := m.Store.Dump()
	out := make([]byte, 0, 8+len(book)+len(app))
	out = append(out, snapshotMagic...)
	out = putU32(out, uint32(len(book)))
	out = append(out, book...)
	return append(out, app...)
}

// Restore replaces the state with a snapshot taken at index. It answers
// false, and changes nothing, if the bytes are not such a snapshot.
func (m *Machine) Restore(index, term uint64, data []byte) bool {
	if len(data) < 8 || string(data[:4]) != snapshotMagic {
		return false
	}
	n := uint64(binary.BigEndian.Uint32(data[4:]))
	if 8+n > uint64(len(data)) {
		return false
	}
	book, ok := DecodeBook(data[8 : 8+n])
	if !ok {
		return false
	}
	if !m.Store.Restore(index, term, data[8+n:]) {
		return false
	}
	m.Book = *book
	return true
}
