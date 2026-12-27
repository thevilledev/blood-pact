// Package transport checks the wire format of pact.net, the Blood transport
// (proto/pact/v1/transport.proto), against Go protobuf and the real
// etcd-io/raft types.
//
// Two corpus files hold transport messages, one written here and read by the
// Blood tests (testdata/vectors/transport_go.txt), one written by the Blood
// tests and read here (testdata/vectors/transport_blood.txt). Both have the
// same form: each line names a message kind, states what the message holds
// as key=value words, and ends in the encoded bytes in hex ("-" when the
// encoding is empty). A reader decodes
// the bytes, checks them against the words, and encodes them again to the
// same bytes.
//
//	envelope cluster=N from=N to=N type=N term=N commit=N entries=N HEX
//	snapshot cluster=N from=N to=N index=N total=N crc32c=N chunks=N
//	chunk offset=N len=N last=0|1 HEX            (as many as the snapshot says)
//	stream_ack accepted=N rejected=N dropped=N HEX
//	snapshot_ack received=N HEX
//	probe_request cluster=N from=N to=N [port=N] HEX
//	probe_response cluster=N id=N HEX
//
// Snapshot data is not random: byte i is (i*7+3) mod 251, so that a reader
// can check what it reassembled. A probe request with port=N carries the
// sender's own address in from_address: "127.0.0.1:N". Without the word the
// field is empty.
package transport

import (
	"bufio"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"strconv"
	"strings"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/thevilledev/blood-pact/interop/go/transportpb"
)

// Cluster is the cluster id used in the corpus written here.
const Cluster = 0x0C0FFEE

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// SnapshotData is the snapshot data both corpora use: byte i is (i*7+3) mod 251.
func SnapshotData(n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = byte((i*7 + 3) % 251)
	}
	return out
}

// ProbeAddress is the from_address of a probe request line with port=N:
// empty for zero (the word is left out), else "127.0.0.1:N".
func ProbeAddress(port uint64) string {
	if port == 0 {
		return ""
	}
	return fmt.Sprintf("127.0.0.1:%d", port)
}

func u64(v uint64) *uint64 { return &v }

func kind(t pb.MessageType) *pb.MessageType { return &t }

// messages is what the corpus written here carries in envelopes.
func messages() []*pb.Message {
	normal := pb.EntryNormal
	conf := pb.EntryConfChangeV2
	reject := true
	return []*pb.Message{
		{Type: kind(pb.MsgHeartbeat), From: u64(1), To: u64(2), Term: u64(5), Commit: u64(10)},
		{Type: kind(pb.MsgHeartbeatResp), From: u64(2), To: u64(1), Term: u64(5), Context: []byte("ctx")},
		{Type: kind(pb.MsgApp), From: u64(1), To: u64(2), Term: u64(5), LogTerm: u64(4), Index: u64(41), Commit: u64(40),
			Entries: []*pb.Entry{
				{Term: u64(5), Index: u64(42), Type: &normal, Data: []byte("set x=1")},
				{Term: u64(5), Index: u64(43), Type: &conf, Data: []byte{0x12, 0x04, 0x08, 0x00, 0x10, 0x03}},
			}},
		{Type: kind(pb.MsgAppResp), From: u64(2), To: u64(1), Term: u64(5), Index: u64(41), Reject: &reject, RejectHint: u64(17), LogTerm: u64(3)},
		{Type: kind(pb.MsgVote), From: u64(3), To: u64(1), Term: u64(6), LogTerm: u64(5), Index: u64(43)},
		{Type: kind(pb.MsgPreVoteResp), From: u64(1), To: u64(3), Term: u64(6)},
		{Type: kind(pb.MsgProp), From: u64(2), To: u64(1), Entries: []*pb.Entry{{Data: []byte("forwarded")}}},
		{Type: kind(pb.MsgTimeoutNow), From: u64(math.MaxUint64), To: u64(math.MaxUint64 - 1), Term: u64(math.MaxUint64)},
		{Type: kind(pb.MsgReadIndex), From: u64(2), To: u64(1), Entries: []*pb.Entry{{Data: []byte("read-1")}}},
	}
}

func snapshotMessage(from, to, index uint64, data []byte) *pb.Message {
	return &pb.Message{
		Type: kind(pb.MsgSnap), From: u64(from), To: u64(to), Term: u64(7),
		Snapshot: &pb.Snapshot{
			Data: data,
			Metadata: &pb.SnapshotMetadata{
				ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}, Learners: []uint64{4}},
				Index:     u64(index),
				Term:      u64(6),
			},
		},
	}
}

func emit(w io.Writer, words string, m proto.Message) error {
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
	if err != nil {
		return err
	}
	h := hex.EncodeToString(b)
	if h == "" {
		h = "-"
	}
	_, err = fmt.Fprintf(w, "%s %s\n", words, h)
	return err
}

// Envelope wraps m the way a sender does: the payload is etcd's own encoding.
func Envelope(cluster uint64, m *pb.Message) (*transportpb.Envelope, error) {
	payload, err := proto.Marshal(m)
	if err != nil {
		return nil, err
	}
	return &transportpb.Envelope{ClusterId: cluster, From: m.GetFrom(), To: m.GetTo(), Message: payload}, nil
}

// Chunks cuts a MsgSnap into the chunks of one snapshot call.
func Chunks(cluster uint64, m *pb.Message, chunk int) ([]*transportpb.SnapshotChunk, error) {
	data := m.GetSnapshot().GetData()
	head := proto.Clone(m).(*pb.Message)
	if len(data) > 0 {
		head.Snapshot.Data = nil
	}
	payload, err := proto.Marshal(head)
	if err != nil {
		return nil, err
	}
	crc := crc32.Checksum(data, castagnoli)
	var out []*transportpb.SnapshotChunk
	end := min(chunk, len(data))
	first := &transportpb.SnapshotChunk{
		ClusterId: cluster, From: m.GetFrom(), To: m.GetTo(), Message: payload,
		TotalSize: uint64(len(data)), Data: data[:end], Last: end == len(data),
	}
	if first.Last {
		first.Crc32C = crc
	}
	out = append(out, first)
	for at := end; at < len(data); {
		next := min(at+chunk, len(data))
		c := &transportpb.SnapshotChunk{Offset: uint64(at), Data: data[at:next], Last: next == len(data)}
		if c.Last {
			c.Crc32C = crc
		}
		out = append(out, c)
		at = next
	}
	return out, nil
}

func bit(b bool) int {
	if b {
		return 1
	}
	return 0
}

// Write emits the corpus written by Go and returns the number of lines.
func Write(w io.Writer) (int, error) {
	n := 0
	fmt.Fprintln(w, "# pact.net transport vectors, encoded by Go protobuf and etcd-io/raft v3.7.0.")
	fmt.Fprintln(w, "# Generated by interop/go/cmd/transportvectors. Do not edit.")
	for _, m := range messages() {
		env, err := Envelope(Cluster, m)
		if err != nil {
			return 0, err
		}
		words := fmt.Sprintf("envelope cluster=%d from=%d to=%d type=%d term=%d commit=%d entries=%d",
			env.ClusterId, env.From, env.To, int32(m.GetType()), m.GetTerm(), m.GetCommit(), len(m.Entries))
		if err := emit(w, words, env); err != nil {
			return 0, err
		}
		n++
	}
	for _, size := range []int{0, 1, 10_000} {
		data := SnapshotData(size)
		m := snapshotMessage(1, 2, 900+uint64(size), data)
		chunks, err := Chunks(Cluster, m, 3_000)
		if err != nil {
			return 0, err
		}
		fmt.Fprintf(w, "snapshot cluster=%d from=1 to=2 index=%d total=%d crc32c=%d chunks=%d\n",
			uint64(Cluster), 900+size, size, crc32.Checksum(data, castagnoli), len(chunks))
		n++
		for _, c := range chunks {
			words := fmt.Sprintf("chunk offset=%d len=%d last=%d", c.Offset, len(c.Data), bit(c.Last))
			if err := emit(w, words, c); err != nil {
				return 0, err
			}
			n++
		}
	}
	rest := []struct {
		words string
		m     proto.Message
	}{
		{"stream_ack accepted=0 rejected=0 dropped=0", &transportpb.StreamAck{}},
		{"stream_ack accepted=4096 rejected=3 dropped=17", &transportpb.StreamAck{Accepted: 4096, Rejected: 3, Dropped: 17}},
		{"snapshot_ack received=10000", &transportpb.SnapshotAck{Received: 10_000}},
		{fmt.Sprintf("probe_request cluster=%d from=1 to=2", uint64(Cluster)), &transportpb.ProbeRequest{ClusterId: Cluster, From: 1, To: 2}},
		{fmt.Sprintf("probe_request cluster=%d from=3 to=0", uint64(math.MaxUint64)), &transportpb.ProbeRequest{ClusterId: math.MaxUint64, From: 3}},
		{fmt.Sprintf("probe_request cluster=%d from=4 to=2 port=2380", uint64(Cluster)), &transportpb.ProbeRequest{ClusterId: Cluster, From: 4, To: 2, FromAddress: ProbeAddress(2380)}},
		{fmt.Sprintf("probe_response cluster=%d id=2", uint64(Cluster)), &transportpb.ProbeResponse{ClusterId: Cluster, Id: 2}},
	}
	for _, r := range rest {
		if err := emit(w, r.words, r.m); err != nil {
			return 0, err
		}
		n++
	}
	return n, nil
}

// line is one parsed corpus line.
type line struct {
	kind  string
	words map[string]uint64
	wire  []byte
	text  string
}

func parse(text string) (line, error) {
	l := line{words: map[string]uint64{}, text: text}
	fields := strings.Fields(text)
	if len(fields) == 0 {
		return l, fmt.Errorf("empty line")
	}
	l.kind = fields[0]
	for _, f := range fields[1:] {
		k, v, ok := strings.Cut(f, "=")
		if !ok {
			if f == "-" {
				continue
			}
			b, err := hex.DecodeString(f)
			if err != nil {
				return l, fmt.Errorf("bad hex in %q", text)
			}
			l.wire = b
			continue
		}
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			return l, fmt.Errorf("bad number in %q", text)
		}
		l.words[k] = n
	}
	return l, nil
}

func same(m proto.Message, wire []byte) error {
	again, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
	if err != nil {
		return err
	}
	if hex.EncodeToString(again) != hex.EncodeToString(wire) {
		return fmt.Errorf("Go encodes it as %x", again)
	}
	return nil
}

// Check reads a corpus in the form above and verifies every line: the bytes
// decode with Go protobuf, an envelope's payload decodes with etcd's raftpb
// and encodes back to the same bytes, the content matches the words, and
// each snapshot reassembles to the stated size, checksum and data. It
// answers how many lines it checked.
func Check(r io.Reader) (int, error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 1<<20), 1<<26)
	n := 0
	var snap *line
	var head *pb.Message
	var data []byte
	left := uint64(0)
	for sc.Scan() {
		text := sc.Text()
		if text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		l, err := parse(text)
		if err != nil {
			return n, err
		}
		fail := func(format string, args ...any) (int, error) {
			return n, fmt.Errorf("%s: %s", text[:min(len(text), 90)], fmt.Sprintf(format, args...))
		}
		if left > 0 && l.kind != "chunk" {
			return fail("%d chunks of the snapshot are missing", left)
		}
		switch l.kind {
		case "envelope":
			var env transportpb.Envelope
			if err := proto.Unmarshal(l.wire, &env); err != nil {
				return fail("%v", err)
			}
			if err := same(&env, l.wire); err != nil {
				return fail("%v", err)
			}
			var m pb.Message
			if err := proto.Unmarshal(env.Message, &m); err != nil {
				return fail("payload is not a raftpb.Message: %v", err)
			}
			again, err := proto.Marshal(&m)
			if err != nil {
				return fail("%v", err)
			}
			if hex.EncodeToString(again) != hex.EncodeToString(env.Message) {
				return fail("etcd encodes the payload as %x", again)
			}
			if env.ClusterId != l.words["cluster"] || env.From != l.words["from"] || env.To != l.words["to"] {
				return fail("envelope is cluster=%d from=%d to=%d", env.ClusterId, env.From, env.To)
			}
			if m.GetFrom() != env.From || m.GetTo() != env.To {
				return fail("payload is from=%d to=%d", m.GetFrom(), m.GetTo())
			}
			if uint64(m.GetType()) != l.words["type"] || m.GetTerm() != l.words["term"] || m.GetCommit() != l.words["commit"] || uint64(len(m.Entries)) != l.words["entries"] {
				return fail("payload is type=%d term=%d commit=%d entries=%d", m.GetType(), m.GetTerm(), m.GetCommit(), len(m.Entries))
			}
		case "snapshot":
			keep := l
			snap, head, data, left = &keep, nil, nil, l.words["chunks"]
			if left == 0 {
				return fail("a snapshot has at least one chunk")
			}
		case "chunk":
			if snap == nil || left == 0 {
				return fail("chunk without a snapshot")
			}
			var c transportpb.SnapshotChunk
			if err := proto.Unmarshal(l.wire, &c); err != nil {
				return fail("%v", err)
			}
			if err := same(&c, l.wire); err != nil {
				return fail("%v", err)
			}
			if c.Offset != l.words["offset"] || uint64(len(c.Data)) != l.words["len"] || uint64(bit(c.Last)) != l.words["last"] {
				return fail("chunk is offset=%d len=%d last=%d", c.Offset, len(c.Data), bit(c.Last))
			}
			if head == nil {
				head = &pb.Message{}
				if err := proto.Unmarshal(c.Message, head); err != nil {
					return fail("first chunk does not carry a raftpb.Message: %v", err)
				}
				if c.ClusterId != snap.words["cluster"] || c.From != snap.words["from"] || c.To != snap.words["to"] || c.TotalSize != snap.words["total"] {
					return fail("first chunk is cluster=%d from=%d to=%d total=%d", c.ClusterId, c.From, c.To, c.TotalSize)
				}
				if head.GetType() != pb.MsgSnap || head.GetFrom() != c.From || head.GetTo() != c.To || head.GetSnapshot().GetMetadata().GetIndex() != snap.words["index"] {
					return fail("first chunk carries type=%v from=%d to=%d index=%d", head.GetType(), head.GetFrom(), head.GetTo(), head.GetSnapshot().GetMetadata().GetIndex())
				}
				if c.TotalSize > 0 && len(head.GetSnapshot().GetData()) != 0 {
					return fail("the message still carries its snapshot data")
				}
			} else if len(c.Message) != 0 || c.TotalSize != 0 || c.ClusterId != 0 {
				return fail("a later chunk repeats the header")
			}
			if c.Offset != uint64(len(data)) {
				return fail("chunk at %d, expected %d", c.Offset, len(data))
			}
			data = append(data, c.Data...)
			left--
			if c.Last != (left == 0) {
				return fail("last=%v with %d chunks to go", c.Last, left)
			}
			if c.Last {
				sum := crc32.Checksum(data, castagnoli)
				if uint64(len(data)) != snap.words["total"] || uint64(sum) != snap.words["crc32c"] || uint64(c.Crc32C) != snap.words["crc32c"] {
					return fail("snapshot is %d bytes, crc32c %d, chunk says %d", len(data), sum, c.Crc32C)
				}
				if hex.EncodeToString(data) != hex.EncodeToString(SnapshotData(len(data))) {
					return fail("snapshot data is not the expected pattern")
				}
			} else if c.Crc32C != 0 {
				return fail("a chunk before the last carries a checksum")
			}
		case "stream_ack":
			var a transportpb.StreamAck
			if err := proto.Unmarshal(l.wire, &a); err != nil {
				return fail("%v", err)
			}
			if err := same(&a, l.wire); err != nil {
				return fail("%v", err)
			}
			if a.Accepted != l.words["accepted"] || a.Rejected != l.words["rejected"] || a.Dropped != l.words["dropped"] {
				return fail("ack is %d/%d/%d", a.Accepted, a.Rejected, a.Dropped)
			}
		case "snapshot_ack":
			var a transportpb.SnapshotAck
			if err := proto.Unmarshal(l.wire, &a); err != nil {
				return fail("%v", err)
			}
			if err := same(&a, l.wire); err != nil {
				return fail("%v", err)
			}
			if a.Received != l.words["received"] {
				return fail("ack is %d", a.Received)
			}
		case "probe_request":
			var p transportpb.ProbeRequest
			if err := proto.Unmarshal(l.wire, &p); err != nil {
				return fail("%v", err)
			}
			if err := same(&p, l.wire); err != nil {
				return fail("%v", err)
			}
			if p.ClusterId != l.words["cluster"] || p.From != l.words["from"] || p.To != l.words["to"] || p.FromAddress != ProbeAddress(l.words["port"]) {
				return fail("probe is cluster=%d from=%d to=%d from_address=%q", p.ClusterId, p.From, p.To, p.FromAddress)
			}
		case "probe_response":
			var p transportpb.ProbeResponse
			if err := proto.Unmarshal(l.wire, &p); err != nil {
				return fail("%v", err)
			}
			if err := same(&p, l.wire); err != nil {
				return fail("%v", err)
			}
			if p.ClusterId != l.words["cluster"] || p.Id != l.words["id"] {
				return fail("probe answer is cluster=%d id=%d", p.ClusterId, p.Id)
			}
		default:
			return fail("unknown kind")
		}
		n++
	}
	if left > 0 {
		return n, fmt.Errorf("the last snapshot is %d chunks short", left)
	}
	return n, sc.Err()
}
