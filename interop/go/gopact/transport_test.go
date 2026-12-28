package gopact

import (
	"io"
	"runtime"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/thevilledev/blood-pact/interop/go/transportpb"
)

type truncatedSnapshot struct {
	grpc.ServerStream
	first *transportpb.SnapshotChunk
}

func (s *truncatedSnapshot) Recv() (*transportpb.SnapshotChunk, error) {
	if s.first == nil {
		return nil, io.EOF
	}
	chunk := s.first
	s.first = nil
	return chunk, nil
}

func (s *truncatedSnapshot) SendAndClose(*transportpb.SnapshotAck) error {
	return nil
}

func TestSnapshotAllocatesOnlyAsDataArrives(t *testing.T) {
	wire, err := proto.Marshal(&pb.Message{Type: pb.MsgSnap.Enum(), From: proto.Uint64(1), To: proto.Uint64(2)})
	if err != nil {
		t.Fatal(err)
	}
	receiver := &Transport{cluster: 7, id: 2}
	stream := &truncatedSnapshot{first: &transportpb.SnapshotChunk{
		ClusterId: 7, From: 1, To: 2, Message: wire, TotalSize: 32 << 20, Data: []byte{1},
	}}

	// TotalAlloc counts the buffer even after EOF releases it. Allow ample
	// room for unrelated runtime allocations during this synchronous call.
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	err = receiver.Snapshot(stream)
	runtime.ReadMemStats(&after)
	if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "snapshot ended before its last chunk" {
		t.Fatalf("expected a truncated snapshot rejection, got %v", err)
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated >= 8<<20 {
		t.Fatalf("allocated %d bytes for a one-byte partial snapshot", allocated)
	}
}
