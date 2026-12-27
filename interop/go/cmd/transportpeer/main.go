// transportpeer is the Go half of interop/transport.sh: gopactd's transport
// (grpc-go) without Raft, as node 2, against Blood's transport as node 1
// (the test "interop:" of pkg/pact/net). Each side sends the other a run of
// heartbeats, an append of exactly the largest size a message may have,
// more heartbeats and a snapshot of 3 MiB, and checks what arrives; then
// this side says things to Blood's server that a transport never would, and
// checks how they are refused.
package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/thevilledev/blood-pact/interop/go/gopact"
	"github.com/thevilledev/blood-pact/interop/go/transportpb"
)

const (
	maxMessage = 4_194_304
	snapBytes  = 3 * 1_048_576
	// The heartbeats that say "this side has seen all it waited for".
	bloodDone = 9_999_998
	goDone    = 9_999_999
)

// pattern is n bytes that differ from byte to byte and from seed to seed;
// the Blood test has the same.
func pattern(n int, seed uint64) []byte {
	out := make([]byte, n)
	for i := range out {
		k := uint64(i)
		out[i] = byte(k*131 + (k>>8)*7 + seed)
	}
	return out
}

func beat(to, commit uint64) *pb.Message {
	return &pb.Message{Type: pb.MsgHeartbeat.Enum(), From: proto.Uint64(2), To: proto.Uint64(to), Term: proto.Uint64(7), Commit: proto.Uint64(commit)}
}

// full is an append whose encoding is exactly maxMessage bytes.
func full() *pb.Message {
	n := maxMessage - 64
	for {
		data := make([]byte, n)
		for i := range data {
			data[i] = 6
		}
		m := &pb.Message{
			Type: pb.MsgApp.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(7), LogTerm: proto.Uint64(6),
			Index: proto.Uint64(5), Commit: proto.Uint64(5),
			Entries: []*pb.Entry{{Term: proto.Uint64(7), Index: proto.Uint64(6), Type: pb.EntryNormal.Enum(), Data: data}},
		}
		if size := proto.Size(m); size == maxMessage {
			return m
		} else {
			n += maxMessage - size
		}
	}
}

func snapshot() *pb.Message {
	return &pb.Message{
		Type: pb.MsgSnap.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(7),
		Snapshot: &pb.Snapshot{
			Data:     pattern(snapBytes, 2),
			Metadata: &pb.SnapshotMetadata{ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}}, Index: proto.Uint64(902), Term: proto.Uint64(6)},
		},
	}
}

func die(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "transportpeer: FAIL: "+format+"\n", args...)
	os.Exit(1)
}

// refused checks that err is the refusal with the code and text given.
func refused(what string, err error, code codes.Code, text string) {
	st, _ := status.FromError(err)
	if err == nil || st.Code() != code || st.Message() != text {
		die("%s: got %v, not %s %q", what, err, code, text)
	}
	fmt.Printf("ok   %s: refused with %s %q\n", what, code, text)
}

func main() {
	listen := flag.String("listen", "", "address to listen on, as node 2")
	peer := flag.String("peer", "", "address of the Blood transport, node 1")
	cluster := flag.Uint64("cluster", 0x1A7E, "cluster id")
	sink := flag.Duration("sink", 0, "only receive for this long, and say what came (for experiments)")
	flag.Parse()
	l, err := net.Listen("tcp", *listen)
	if err != nil {
		die("listen: %v", err)
	}
	tr := gopact.NewTransport(*cluster, 2)
	go func() { _ = tr.Serve(l) }()
	tr.Advertise(*listen)
	deadline := time.Now().Add(150 * time.Second)
	if *sink > 0 {
		var messages, bytes int
		end := time.After(*sink)
		for {
			select {
			case ev := <-tr.Events:
				if ev.Kind == gopact.Received {
					messages++
					bytes += proto.Size(ev.Msg)
				}
			case <-end:
				fmt.Printf("sink: %d messages, %d bytes\n", messages, bytes)
				return
			}
		}
	}

	// A connection of this program's own, for what a transport never says.
	conn, err := grpc.NewClient("passthrough:///"+*peer, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(maxMessage+2048), grpc.MaxCallRecvMsgSize(maxMessage+2048)))
	if err != nil {
		die("dial: %v", err)
	}
	raw := transportpb.NewRaftTransportClient(conn)
	call := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.Background(), 10*time.Second)
	}

	// Blood's side starts after this one: wait until it answers a probe.
	for {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		resp, err := raw.Probe(ctx, &transportpb.ProbeRequest{ClusterId: *cluster, From: 2, To: 1, FromAddress: *listen})
		cancel()
		if err == nil {
			if resp.GetClusterId() != *cluster || resp.GetId() != 1 {
				die("the probe was answered by node %d of cluster %d", resp.GetId(), resp.GetClusterId())
			}
			fmt.Printf("ok   probe: answered by node %d of cluster %#x\n", resp.GetId(), resp.GetClusterId())
			break
		}
		if st, _ := status.FromError(err); st.Code() == codes.FailedPrecondition {
			die("the probe was refused: %v", err)
		}
		if time.Now().After(deadline) {
			die("nobody answered at %s: %v", *peer, err)
		}
		time.Sleep(100 * time.Millisecond)
	}

	tr.AddPeer(1, *peer)
	var first []*pb.Message
	for i := uint64(0); i < 200; i++ {
		first = append(first, beat(1, 2_100_000+i))
	}
	tr.Send(first)
	tr.Send([]*pb.Message{full()})
	var second []*pb.Message
	for i := uint64(0); i < 50; i++ {
		second = append(second, beat(1, 2_200_000+i))
	}
	tr.Send(second)
	tr.Send([]*pb.Message{snapshot()})

	// What Blood sends: the same shape, with its own numbers.
	var beats, fulls, snaps int
	sent, bloodIsDone := false, false
	next := uint64(1_200_000)
	want := pattern(snapBytes, 1)
	wait := func(until func() bool, what string) {
		for !until() {
			select {
			case ev := <-tr.Events:
				switch ev.Kind {
				case gopact.Received:
					m := ev.Msg
					switch {
					case m.GetType() == pb.MsgHeartbeat && m.GetCommit() == bloodDone:
						bloodIsDone = true
					case m.GetType() == pb.MsgHeartbeat && m.GetCommit() == 7_777_777:
						// This program's own, sent on a stream of its own below.
					case m.GetType() == pb.MsgHeartbeat:
						if m.GetCommit() != next || m.GetFrom() != 1 || m.GetTo() != 2 || m.GetTerm() != 7 {
							die("heartbeat %d from %d arrived where %d was due", m.GetCommit(), m.GetFrom(), next)
						}
						beats++
						next++
						if next == 1_200_200 {
							next = 1_300_000
						}
					case m.GetType() == pb.MsgApp:
						if proto.Size(m) != maxMessage || len(m.GetEntries()) != 1 || m.GetIndex() != 5 {
							die("the append has %d bytes and %d entries", proto.Size(m), len(m.GetEntries()))
						}
						for _, b := range m.GetEntries()[0].GetData() {
							if b != 5 {
								die("the append's entry was changed on the way")
							}
						}
						if beats != 200 {
							die("the append overtook heartbeats: %d of 200 were here", beats)
						}
						fulls++
					case m.GetType() == pb.MsgSnap:
						md := m.GetSnapshot().GetMetadata()
						if md.GetIndex() != 901 || md.GetTerm() != 6 || len(md.GetConfState().GetVoters()) != 3 || string(m.GetSnapshot().GetData()) != string(want) {
							die("the snapshot was changed on the way: index %d, %d bytes", md.GetIndex(), len(m.GetSnapshot().GetData()))
						}
						snaps++
					default:
						die("a message nobody sent: %v", m.GetType())
					}
				case gopact.SnapshotStatus:
					if ev.ID != 1 || !ev.OK {
						die("the snapshot to node 1 failed: %s", tr.LastError())
					}
					sent = true
				case gopact.Unreachable:
					die("node %d was reported unreachable: %s", ev.ID, tr.LastError())
				}
			case <-time.After(time.Until(deadline)):
				die("%s: after 150 s there were %d heartbeats, %d appends, %d snapshots, own snapshot delivered: %v; last error %q", what, beats, fulls, snaps, sent, tr.LastError())
			}
		}
	}
	wait(func() bool { return beats == 250 && fulls == 1 && snaps == 1 && sent }, "the exchange")
	fmt.Printf("ok   received from Blood: 250 heartbeats in order, an append of %d bytes, a snapshot of %d bytes\n", maxMessage, snapBytes)
	fmt.Printf("ok   sent to Blood: 250 heartbeats, an append of %d bytes, a snapshot of %d bytes (reported delivered)\n", maxMessage, snapBytes)

	// Refusals of Blood's server.
	ctx, cancel := call()
	_, err = raw.Probe(ctx, &transportpb.ProbeRequest{ClusterId: *cluster + 1, From: 2, To: 1})
	cancel()
	refused("a probe from another cluster", err, codes.FailedPrecondition, "cluster id mismatch")
	ctx, cancel = call()
	_, err = raw.Probe(ctx, &transportpb.ProbeRequest{ClusterId: *cluster, From: 2, To: 9})
	cancel()
	refused("a probe for node 9", err, codes.FailedPrecondition, "not the node this was sent to")
	wire, _ := proto.Marshal(beat(1, 7_777_777))
	stream := func(env *transportpb.Envelope) (*transportpb.StreamAck, error) {
		ctx, cancel := call()
		defer cancel()
		s, err := raw.Stream(ctx)
		if err != nil {
			return nil, err
		}
		if err := s.Send(env); err != nil {
			// The refusal is the answer.
			return s.CloseAndRecv()
		}
		_ = s.Send(&transportpb.Envelope{ClusterId: *cluster, From: 2, To: 1, Message: wire})
		return s.CloseAndRecv()
	}
	_, err = stream(&transportpb.Envelope{ClusterId: *cluster + 1, From: 2, To: 1, Message: wire})
	refused("a stream from another cluster", err, codes.FailedPrecondition, "cluster id mismatch")
	_, err = stream(&transportpb.Envelope{ClusterId: *cluster, From: 2, To: 9, Message: wire})
	refused("a stream for node 9", err, codes.FailedPrecondition, "not the node this was sent to")
	ack, err := stream(&transportpb.Envelope{ClusterId: *cluster, From: 2, To: 1, Message: make([]byte, maxMessage+1)})
	if err != nil || ack.GetRejected() != 1 || ack.GetAccepted() != 1 {
		die("a message of %d bytes in a stream: %v, %v; one rejected and the next accepted was due", maxMessage+1, ack, err)
	}
	fmt.Printf("ok   a message of %d bytes in a stream: rejected, and the stream went on (accepted=%d rejected=%d)\n", maxMessage+1, ack.GetAccepted(), ack.GetRejected())
	ctx, cancel = call()
	sn, err := raw.Snapshot(ctx)
	if err == nil {
		_ = sn.Send(&transportpb.SnapshotChunk{ClusterId: *cluster + 1, From: 2, To: 1, Message: wire, TotalSize: 1, Data: []byte{1}, Last: true})
		_, err = sn.CloseAndRecv()
	}
	cancel()
	refused("a snapshot from another cluster", err, codes.FailedPrecondition, "cluster id mismatch")

	// The end: Blood has seen all it waited for, and so has this side.
	wait(func() bool { return bloodIsDone }, "waiting for Blood's last word")
	tr.Send([]*pb.Message{beat(1, goDone)})
	// Blood stops when it has that; then nobody answers any more.
	for {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, err := raw.Probe(ctx, &transportpb.ProbeRequest{ClusterId: *cluster, From: 2, To: 1})
		cancel()
		if err != nil {
			break
		}
		if time.Now().After(deadline) {
			die("Blood's side did not stop after the last word")
		}
		time.Sleep(100 * time.Millisecond)
	}
	tr.Stop()
	fmt.Println("ok   transportpeer: done")
}
