// apicompare asks two members of one quiet cluster the same questions over
// the client API (proto/pact/v1/kv.proto) with grpc-go, and requires the
// same answers: a pactd follower and a gopactd follower must say the same
// to every call, in the same words, with the same codes and the same
// redirect. Used by interop/mixed.sh.
package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/thevilledev/blood-pact/interop/go/kvpb"
)

// perNode are the fields of a status that are a member's own business.
var perNode = map[string]bool{
	"role": true, "snapshot_index": true, "first_index": true, "boots": true, "pending": true, "progress": true,
	"store_writes": true, "snapshots": true, "installs": true, "ticks_skipped": true, "connections": true,
}

// text is an answer as text, without what differs from member to member:
// the member's id in the header, and for a status the fields of perNode.
func text(m proto.Message, err error) string {
	if err != nil {
		st, _ := status.FromError(err)
		return fmt.Sprintf("gRPC status %s: %s", st.Code(), st.Message())
	}
	m = proto.Clone(m)
	r := m.ProtoReflect()
	fields := r.Descriptor().Fields()
	if h := fields.ByName("header"); h != nil && r.Has(h) {
		hm := r.Mutable(h).Message()
		hm.Clear(hm.Descriptor().Fields().ByName("member_id"))
	}
	if _, ok := m.(*kvpb.StatusResponse); ok {
		r.Range(func(f protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
			if perNode[string(f.Name())] {
				r.Clear(f)
			}
			return true
		})
	}
	if s, ok := m.(*kvpb.SnapshotResponse); ok {
		s.SnapshotIndex = 0
	}
	return prototext.MarshalOptions{Multiline: false}.Format(m)
}

type call struct {
	name string
	do   func(ctx context.Context, c kvpb.KVClient) (proto.Message, error)
}

func main() {
	blood := flag.String("blood", "", "client address of a pactd follower")
	gonode := flag.String("go", "", "client address of a gopactd follower")
	key := flag.String("key", "", "a key that exists")
	flag.Parse()
	long := bytes.Repeat([]byte("k"), 70_000)
	calls := []call{
		{"get, serializable", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.Get(ctx, &kvpb.GetRequest{Key: []byte(*key), Serializable: true})
		}},
		{"get, linearizable", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.Get(ctx, &kvpb.GetRequest{Key: []byte(*key)})
		}},
		{"get of a key that is not there", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.Get(ctx, &kvpb.GetRequest{Key: []byte("no/such/key")})
		}},
		{"get without a key", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.Get(ctx, &kvpb.GetRequest{})
		}},
		{"get of a key that is too long", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.Get(ctx, &kvpb.GetRequest{Key: long})
		}},
		{"range of everything, five at a time, serializable", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.Range(ctx, &kvpb.RangeRequest{Limit: 5, Serializable: true})
		}},
		{"range of a prefix, linearizable", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.Range(ctx, &kvpb.RangeRequest{Prefix: []byte("mixed/")})
		}},
		{"range of keys only between bounds", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.Range(ctx, &kvpb.RangeRequest{Start: []byte("a"), End: []byte("n"), KeysOnly: true, Limit: 100})
		}},
		{"range with a bound that is too long", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.Range(ctx, &kvpb.RangeRequest{Start: long})
		}},
		{"member list, serializable", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.MemberList(ctx, &kvpb.MemberListRequest{Serializable: true})
		}},
		{"member list, linearizable", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.MemberList(ctx, &kvpb.MemberListRequest{})
		}},
		{"status with the digest", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.Status(ctx, &kvpb.StatusRequest{Digest: true})
		}},
		{"put at a follower", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.Put(ctx, &kvpb.PutRequest{Key: []byte("mixed/never"), Value: []byte("x")})
		}},
		{"put without a key", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.Put(ctx, &kvpb.PutRequest{Value: []byte("x")})
		}},
		{"put of a key that is too long", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.Put(ctx, &kvpb.PutRequest{Key: long, Value: []byte("x")})
		}},
		{"put in a session without a sequence number", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.Put(ctx, &kvpb.PutRequest{SessionId: 5, Key: []byte("mixed/never"), Value: []byte("x")})
		}},
		{"delete at a follower", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.Delete(ctx, &kvpb.DeleteRequest{Key: []byte("mixed/never")})
		}},
		{"compare-and-swap at a follower", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.CompareAndSwap(ctx, &kvpb.CompareAndSwapRequest{Key: []byte("mixed/never"), Compare: kvpb.Compare_COMPARE_VALUE, ExpectValue: []byte("a"), Value: []byte("b")})
		}},
		{"compare-and-swap with a comparison nobody knows", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.CompareAndSwap(ctx, &kvpb.CompareAndSwapRequest{Key: []byte("mixed/never"), Compare: kvpb.Compare(7), Value: []byte("b")})
		}},
		{"open a session at a follower", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.OpenSession(ctx, &kvpb.OpenSessionRequest{})
		}},
		{"close a session at a follower", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.CloseSession(ctx, &kvpb.CloseSessionRequest{SessionId: 3})
		}},
		{"member add with id zero", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.MemberAdd(ctx, &kvpb.MemberAddRequest{PeerAddress: "127.0.0.1:1", ClientAddress: "127.0.0.1:2"})
		}},
		{"member add without addresses", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.MemberAdd(ctx, &kvpb.MemberAddRequest{Id: 77})
		}},
		{"member add of a member under another address", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.MemberAdd(ctx, &kvpb.MemberAddRequest{Id: 1, PeerAddress: "127.0.0.1:1", ClientAddress: "127.0.0.1:2"})
		}},
		{"member add at a follower", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.MemberAdd(ctx, &kvpb.MemberAddRequest{Id: 77, PeerAddress: "127.0.0.1:1", ClientAddress: "127.0.0.1:2"})
		}},
		{"member promote at a follower", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.MemberPromote(ctx, &kvpb.MemberPromoteRequest{Id: 77})
		}},
		{"member remove at a follower", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.MemberRemove(ctx, &kvpb.MemberRemoveRequest{Id: 77})
		}},
		{"transfer of the leadership at a follower", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.TransferLeadership(ctx, &kvpb.TransferLeadershipRequest{TargetId: 1})
		}},
		{"snapshot", func(ctx context.Context, c kvpb.KVClient) (proto.Message, error) {
			return c.Snapshot(ctx, &kvpb.SnapshotRequest{})
		}},
	}
	var clients [2]kvpb.KVClient
	for i, addr := range []string{*blood, *gonode} {
		conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			fmt.Fprintln(os.Stderr, "apicompare:", err)
			os.Exit(1)
		}
		clients[i] = kvpb.NewKVClient(conn)
	}
	differ := 0
	for _, c := range calls {
		var got [2]string
		for i := range clients {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			m, err := c.do(ctx, clients[i])
			cancel()
			got[i] = text(m, err)
		}
		if got[0] != got[1] {
			differ++
			fmt.Printf("DIFFERENT %s\n  pactd:   %s\n  gopactd: %s\n", c.name, got[0], got[1])
		} else if os.Getenv("APICOMPARE_VERBOSE") != "" {
			fmt.Printf("same      %s: %.300s\n", c.name, got[0])
		}
	}
	if differ > 0 {
		fmt.Printf("apicompare: %d of %d calls were answered differently\n", differ, len(calls))
		os.Exit(1)
	}
	fmt.Printf("apicompare: %d calls, the same answers from pactd at %s and gopactd at %s\n", len(calls), *blood, *gonode)
}
