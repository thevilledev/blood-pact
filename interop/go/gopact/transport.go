package gopact

import (
	"context"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/thevilledev/blood-pact/interop/go/transportpb"
)

// The settings of the transport: those of pact.net's Config that matter on
// the wire (docs/net.md).
const (
	maxMessageBytes    = 4_194_304
	envelopeSlack      = 1024
	snapshotChunkBytes = 65_536
	maxSnapshotBytes   = 3 << 30 // includes 32 bytes per KV row, as in pact.kv.run_node
	callTimeout        = 2 * time.Second
	streamMaxAge       = 2 * time.Second
	snapshotTimeout    = 600 * time.Second
	idleClose          = 30 * time.Second
	backoffBase        = 100 * time.Millisecond
	backoffCap         = 5 * time.Second
	// The HTTP/2 receive windows Blood's grpc announces (H2Config.streaming):
	// one message of the largest size fits a stream's window.
	streamWindow = 4_194_304 + 65_536
	connWindow   = 16_777_216
	queueCap     = 4096
	inboxCap     = 4096
)

// EventKind is the kind of an Event.
type EventKind int

const (
	// Received: a message from a peer.
	Received EventKind = iota
	// Unreachable: messages to peer ID are not getting through. Once per
	// outage.
	Unreachable
	// SnapshotStatus: a snapshot sent to peer ID arrived (OK) or did not.
	// Exactly one per MsgSnap handed to Send.
	SnapshotStatus
	// Introduced: a node that is not in the peer table connected and said
	// that it is node ID of this cluster, to be reached at Address.
	Introduced
)

// Event is what the transport tells the node.
type Event struct {
	Kind    EventKind
	Msg     *pb.Message
	ID      uint64
	OK      bool
	Address string
}

// TransportStats counts what a transport did.
type TransportStats struct {
	Sent, Received, Rejected, Dropped  atomic.Uint64
	Connects, Failures, Unreachable    atomic.Uint64
	SnapshotsSent, SnapshotsReceived   atomic.Uint64
	SnapshotsRejected, ProbesServed    atomic.Uint64
	Introduced, WrongCluster, WrongDst atomic.Uint64
}

// ValidAddress says whether address is a host:port the book can hold
// (HostPort.parse in net.blood).
func ValidAddress(address string) bool {
	if len(address) == 0 || len(address) > 255 {
		return false
	}
	colon := strings.LastIndexByte(address, ':')
	if colon <= 0 || colon+1 >= len(address) {
		return false
	}
	port := address[colon+1:]
	for _, c := range port {
		if c < '0' || c > '9' {
			return false
		}
	}
	n, err := strconv.ParseUint(port, 10, 32)
	return err == nil && n <= 65535
}

type peer struct {
	id      uint64
	address string
	queue   chan *pb.Message
	quit    chan struct{}
	// A snapshot is on its way to this peer.
	snapping atomic.Bool
}

// Transport carries raft messages between this node and its peers.
type Transport struct {
	transportpb.UnimplementedRaftTransportServer
	cluster uint64
	id      uint64
	// Events is what the node reads: messages and reports.
	Events chan Event
	Stats  TransportStats

	mu        sync.Mutex
	peers     map[uint64]*peer
	advertise string
	lastError string
	server    *grpc.Server
	wg        sync.WaitGroup
	stopped   atomic.Bool
}

// NewTransport makes the transport of node id of cluster.
func NewTransport(cluster, id uint64) *Transport {
	return &Transport{cluster: cluster, id: id, Events: make(chan Event, inboxCap), peers: map[uint64]*peer{}}
}

// Serve answers the peers on l until Stop.
func (t *Transport) Serve(l net.Listener) error {
	t.server = grpc.NewServer(
		grpc.MaxRecvMsgSize(maxMessageBytes+envelopeSlack),
		grpc.MaxSendMsgSize(maxMessageBytes+envelopeSlack),
		grpc.InitialWindowSize(streamWindow),
		grpc.InitialConnWindowSize(connWindow),
	)
	transportpb.RegisterRaftTransportServer(t.server, t)
	return t.server.Serve(l)
}

// Stop ends the server and every sender.
func (t *Transport) Stop() {
	if t.stopped.Swap(true) {
		return
	}
	t.mu.Lock()
	for _, p := range t.peers {
		close(p.quit)
	}
	t.peers = map[uint64]*peer{}
	t.mu.Unlock()
	if t.server != nil {
		t.server.Stop()
	}
	t.wg.Wait()
}

// Advertise sets this node's own address as its peers are to dial it. It
// is told to every peer this node connects to.
func (t *Transport) Advertise(address string) {
	t.mu.Lock()
	t.advertise = address
	t.mu.Unlock()
}

// AddPeer makes id reachable at address.
func (t *Transport) AddPeer(id uint64, address string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped.Load() {
		return
	}
	if old := t.peers[id]; old != nil {
		close(old.quit)
	}
	p := &peer{id: id, address: address, queue: make(chan *pb.Message, queueCap), quit: make(chan struct{})}
	t.peers[id] = p
	t.wg.Add(1)
	go t.sender(p)
}

// UpdatePeer moves id to another address.
func (t *Transport) UpdatePeer(id uint64, address string) { t.AddPeer(id, address) }

// RemovePeer forgets id. What is queued for it is dropped.
func (t *Transport) RemovePeer(id uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if p := t.peers[id]; p != nil {
		close(p.quit)
		delete(t.peers, id)
	}
}

func (t *Transport) emit(ev Event) bool {
	select {
	case t.Events <- ev:
		return true
	default:
		return false
	}
}

// report hands the node a report it must not miss.
func (t *Transport) report(ev Event) {
	if t.stopped.Load() {
		return
	}
	select {
	case t.Events <- ev:
	case <-time.After(5 * time.Second):
	}
}

// Send queues msgs for their destinations. Never blocks. A message for an
// unknown peer, or one that does not fit the peer's queue, is dropped.
func (t *Transport) Send(msgs []*pb.Message) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, m := range msgs {
		p := t.peers[m.GetTo()]
		snap := m.GetType() == pb.MsgSnap
		if p == nil {
			t.Stats.Dropped.Add(1)
			if snap {
				go t.report(Event{Kind: SnapshotStatus, ID: m.GetTo(), OK: false})
			}
			continue
		}
		select {
		case p.queue <- m:
		default:
			t.Stats.Dropped.Add(1)
			if snap {
				go t.report(Event{Kind: SnapshotStatus, ID: m.GetTo(), OK: false})
			}
		}
	}
}

// link is one connection to a peer and the message stream on it.
type link struct {
	conn       *grpc.ClientConn
	client     transportpb.RaftTransportClient
	stream     grpc.ClientStreamingClient[transportpb.Envelope, transportpb.StreamAck]
	cancel     context.CancelFunc
	opened     time.Time
	lastAnswer time.Time
	lastUsed   time.Time
}

func (l *link) close() {
	if l.cancel != nil {
		l.cancel()
	}
	l.conn.Close()
}

func (t *Transport) probe(l *link, p *peer) error {
	t.mu.Lock()
	own := t.advertise
	t.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	resp, err := l.client.Probe(ctx, &transportpb.ProbeRequest{ClusterId: t.cluster, From: t.id, To: p.id, FromAddress: own})
	if err != nil {
		return err
	}
	if resp.GetClusterId() != t.cluster {
		return status.Error(codes.FailedPrecondition, "peer belongs to another cluster")
	}
	if resp.GetId() != p.id {
		return status.Errorf(codes.FailedPrecondition, "peer at this address is node %d, not %d", resp.GetId(), p.id)
	}
	l.lastAnswer = time.Now()
	return nil
}

func (t *Transport) dial(p *peer) (*link, error) {
	conn, err := grpc.NewClient("passthrough:///"+p.address,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithInitialWindowSize(streamWindow),
		grpc.WithInitialConnWindowSize(connWindow),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(maxMessageBytes+envelopeSlack), grpc.MaxCallRecvMsgSize(maxMessageBytes+envelopeSlack)),
	)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	l := &link{conn: conn, client: transportpb.NewRaftTransportClient(conn), lastAnswer: now, lastUsed: now}
	if err := t.probe(l, p); err != nil {
		l.close()
		return nil, err
	}
	return l, nil
}

// closeStream ends the open message stream in order and reads the peer's
// count.
func (t *Transport) closeStream(l *link) error {
	if l.stream == nil {
		return nil
	}
	s, cancel := l.stream, l.cancel
	l.stream, l.cancel = nil, nil
	defer cancel()
	if _, err := s.CloseAndRecv(); err != nil {
		return err
	}
	l.lastAnswer = time.Now()
	return nil
}

func (t *Transport) sendMessage(l *link, p *peer, m *pb.Message) error {
	wire, err := proto.Marshal(m)
	if err != nil {
		return err
	}
	if len(wire) > maxMessageBytes {
		t.Stats.Dropped.Add(1)
		return nil
	}
	if l.stream != nil && time.Since(l.opened) >= streamMaxAge {
		if err := t.closeStream(l); err != nil {
			return err
		}
	}
	if l.stream == nil {
		// A peer that has not answered for a while may be gone: ask before
		// writing into the void.
		if time.Since(l.lastAnswer) >= streamMaxAge {
			if err := t.probe(l, p); err != nil {
				return err
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), streamMaxAge+callTimeout)
		s, err := l.client.Stream(ctx)
		if err != nil {
			cancel()
			return err
		}
		l.stream, l.cancel, l.opened = s, cancel, time.Now()
	}
	if err := l.stream.Send(&transportpb.Envelope{ClusterId: t.cluster, From: m.GetFrom(), To: m.GetTo(), Message: wire}); err != nil {
		// The status of a stream that the peer ended is read, not sent.
		if _, rerr := l.stream.CloseAndRecv(); rerr != nil {
			err = rerr
		}
		return err
	}
	l.lastUsed = time.Now()
	t.Stats.Sent.Add(1)
	return nil
}

// sendSnapshot sends one snapshot on a call of its own: the message without
// its data first, then the data in pieces.
func (t *Transport) sendSnapshot(client transportpb.RaftTransportClient, m *pb.Message) error {
	data := m.GetSnapshot().GetData()
	head := proto.Clone(m).(*pb.Message)
	if head.Snapshot != nil {
		head.Snapshot.Data = nil
	}
	wire, err := proto.Marshal(head)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), snapshotTimeout)
	defer cancel()
	s, err := client.Snapshot(ctx)
	if err != nil {
		return err
	}
	total := len(data)
	crc := crc32.Checksum(data, castagnoli)
	end := min(snapshotChunkBytes, total)
	first := &transportpb.SnapshotChunk{ClusterId: t.cluster, From: m.GetFrom(), To: m.GetTo(), Message: wire, TotalSize: uint64(total), Data: data[:end], Last: end == total}
	if first.Last {
		first.Crc32C = crc
	}
	if err := s.Send(first); err != nil {
		if _, rerr := s.CloseAndRecv(); rerr != nil {
			err = rerr
		}
		return err
	}
	for at := end; at < total; {
		next := min(at+snapshotChunkBytes, total)
		chunk := &transportpb.SnapshotChunk{Offset: uint64(at), Data: data[at:next], Last: next == total}
		if chunk.Last {
			chunk.Crc32C = crc
		}
		if err := s.Send(chunk); err != nil {
			if _, rerr := s.CloseAndRecv(); rerr != nil {
				err = rerr
			}
			return err
		}
		at = next
	}
	ack, err := s.CloseAndRecv()
	if err != nil {
		return err
	}
	if ack.GetReceived() != uint64(total) {
		return status.Errorf(codes.DataLoss, "peer took %d of %d snapshot bytes", ack.GetReceived(), total)
	}
	return nil
}

// LastError is the last failure of a link, for the log.
func (t *Transport) LastError() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.lastError
}

// sender is the sending task of one peer: it takes what Send queued and
// writes it, keeping one connection that it opens when first needed and
// reopens after a failure.
func (t *Transport) sender(p *peer) {
	defer t.wg.Done()
	var l *link
	attempt := 0
	var retryAt time.Time
	reported := false
	jitter := raftRand{state: t.id*0x9e3779b97f4a7c15 ^ p.id}
	outage := func(what string, why error) {
		t.mu.Lock()
		t.lastError = fmt.Sprintf("peer %d: %s: %v", p.id, what, why)
		t.mu.Unlock()
		t.Stats.Failures.Add(1)
		attempt++
		retryAt = time.Now().Add(backoff(&jitter, attempt))
		if !reported {
			reported = true
			t.Stats.Unreachable.Add(1)
			t.emit(Event{Kind: Unreachable, ID: p.id})
		}
	}
	drop := func(m *pb.Message) {
		t.Stats.Dropped.Add(1)
		if m.GetType() == pb.MsgSnap {
			t.report(Event{Kind: SnapshotStatus, ID: p.id, OK: false})
		}
	}
	defer func() {
		if l != nil {
			l.close()
		}
	}()
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	for {
		wait := time.Second
		if l != nil && l.stream != nil {
			wait = max(time.Until(l.opened.Add(streamMaxAge)), time.Millisecond)
		}
		timer.Reset(wait)
		var m *pb.Message
		select {
		case <-p.quit:
			return
		case m = <-p.queue:
		case <-timer.C:
		}
		if m == nil {
			// Nothing to send: end a stream that is old enough, close a
			// connection that has been idle for long.
			if l == nil {
				continue
			}
			if l.stream != nil {
				if time.Since(l.opened) < streamMaxAge {
					continue
				}
				if err := t.closeStream(l); err != nil {
					l.close()
					l = nil
					outage("stream end", err)
				}
				continue
			}
			if time.Since(l.lastUsed) >= idleClose {
				l.close()
				l = nil
			}
			continue
		}
		if l == nil {
			if time.Now().Before(retryAt) {
				drop(m)
				continue
			}
			var err error
			if l, err = t.dial(p); err != nil {
				l = nil
				outage("dial", err)
				drop(m)
				continue
			}
			attempt, reported = 0, false
			t.Stats.Connects.Add(1)
		}
		if m.GetType() == pb.MsgSnap {
			// One snapshot at a time on a link; raft does not ask for more.
			if p.snapping.Swap(true) {
				t.report(Event{Kind: SnapshotStatus, ID: p.id, OK: false})
				continue
			}
			t.wg.Add(1)
			go func(client transportpb.RaftTransportClient, m *pb.Message) {
				defer t.wg.Done()
				err := t.sendSnapshot(client, m)
				p.snapping.Store(false)
				if err != nil {
					t.mu.Lock()
					t.lastError = fmt.Sprintf("peer %d: snapshot: %v", p.id, err)
					t.mu.Unlock()
					t.Stats.Failures.Add(1)
				} else {
					t.Stats.SnapshotsSent.Add(1)
				}
				t.report(Event{Kind: SnapshotStatus, ID: p.id, OK: err == nil})
			}(l.client, m)
			continue
		}
		if err := t.sendMessage(l, p, m); err != nil {
			l.close()
			l = nil
			outage("send", err)
			drop(m)
		}
	}
}

// raftRand is SplitMix64, for the reconnection delays.
type raftRand struct{ state uint64 }

func (r *raftRand) next() uint64 {
	r.state += 0x9e3779b97f4a7c15
	z := r.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

// backoff is the delay before dialling again after attempt failures in a
// row: the base doubled for each failure after the first, at most the cap,
// then a value from the upper half of that.
func backoff(r *raftRand, attempt int) time.Duration {
	d := backoffBase
	for i := 1; i < attempt && d < backoffCap; i++ {
		d *= 2
	}
	d = min(d, backoffCap)
	half := d / 2
	return half + time.Duration(r.next()%uint64(half+1))
}

// ---------------------------------------------------------------------------
// The receiving side.

func (t *Transport) checkRoute(cluster, to uint64) error {
	if cluster != t.cluster {
		t.Stats.WrongCluster.Add(1)
		return status.Error(codes.FailedPrecondition, "cluster id mismatch")
	}
	if to != t.id {
		t.Stats.WrongDst.Add(1)
		return status.Error(codes.FailedPrecondition, "not the node this was sent to")
	}
	return nil
}

// decodePayload decodes a payload and checks it against the from and to it
// travelled under.
func decodePayload(wire []byte, from, to uint64) (*pb.Message, error) {
	if len(wire) > maxMessageBytes {
		return nil, status.Error(codes.ResourceExhausted, "message too large")
	}
	m := &pb.Message{}
	if err := proto.Unmarshal(wire, m); err != nil || m.GetFrom() != from || m.GetTo() != to {
		return nil, status.Error(codes.InvalidArgument, "malformed message")
	}
	return m, nil
}

// Stream takes envelopes until the sender ends the call, and answers how
// many it accepted, rejected and dropped. An envelope for another cluster
// or another node ends the stream; a payload that is too large or does not
// decode is refused on its own and the stream goes on.
func (t *Transport) Stream(s grpc.ClientStreamingServer[transportpb.Envelope, transportpb.StreamAck]) error {
	ack := &transportpb.StreamAck{}
	for {
		env, err := s.Recv()
		if err == io.EOF {
			return s.SendAndClose(ack)
		}
		if err != nil {
			return err
		}
		if err := t.checkRoute(env.GetClusterId(), env.GetTo()); err != nil {
			return err
		}
		m, err := decodePayload(env.GetMessage(), env.GetFrom(), env.GetTo())
		if err != nil {
			ack.Rejected++
			t.Stats.Rejected.Add(1)
			continue
		}
		if t.emit(Event{Kind: Received, Msg: m}) {
			ack.Accepted++
			t.Stats.Received.Add(1)
		} else {
			ack.Dropped++
			t.Stats.Dropped.Add(1)
		}
	}
}

// Snapshot takes the chunks of one snapshot. The first must carry a MsgSnap
// for this node; each must continue exactly where the one before stopped;
// the last must bring the data to the announced size and its checksum must
// match.
func (t *Transport) Snapshot(s grpc.ClientStreamingServer[transportpb.SnapshotChunk, transportpb.SnapshotAck]) error {
	var head *pb.Message
	var data []byte
	var total uint64
	var crc uint32
	done := false
	refuse := func(err error) error {
		t.Stats.SnapshotsRejected.Add(1)
		return err
	}
	for {
		chunk, err := s.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return refuse(err)
		}
		if done {
			return refuse(status.Error(codes.InvalidArgument, "malformed message"))
		}
		if head == nil {
			if err := t.checkRoute(chunk.GetClusterId(), chunk.GetTo()); err != nil {
				return refuse(err)
			}
			m, err := decodePayload(chunk.GetMessage(), chunk.GetFrom(), chunk.GetTo())
			if err != nil {
				return refuse(err)
			}
			if m.GetType() != pb.MsgSnap {
				return refuse(status.Error(codes.InvalidArgument, "malformed message"))
			}
			if chunk.GetTotalSize() > maxSnapshotBytes {
				return refuse(status.Error(codes.ResourceExhausted, "message too large"))
			}
			// Use the declared size only for validation. Grow data as chunks arrive.
			head, total = m, chunk.GetTotalSize()
		}
		if chunk.GetOffset() != uint64(len(data)) || uint64(len(data)+len(chunk.GetData())) > total {
			return refuse(status.Error(codes.InvalidArgument, "malformed message"))
		}
		crc = crc32.Update(crc, castagnoli, chunk.GetData())
		data = append(data, chunk.GetData()...)
		if chunk.GetLast() {
			if uint64(len(data)) != total || chunk.GetCrc32C() != crc {
				return refuse(status.Error(codes.InvalidArgument, "malformed message"))
			}
			done = true
		}
	}
	if !done {
		return refuse(status.Error(codes.InvalidArgument, "snapshot ended before its last chunk"))
	}
	if len(data) > 0 {
		if head.Snapshot == nil {
			head.Snapshot = &pb.Snapshot{}
		}
		head.Snapshot.Data = data
	}
	if !t.emit(Event{Kind: Received, Msg: head}) {
		return refuse(status.Error(codes.ResourceExhausted, "receiver inbox is full"))
	}
	t.Stats.SnapshotsReceived.Add(1)
	return s.SendAndClose(&transportpb.SnapshotAck{Received: total})
}

// Probe says who this node is. A probe for another cluster or another node
// is refused; zero as the destination skips that check. A caller that is
// not in the peer table and says where it listens is made known to the
// node.
func (t *Transport) Probe(_ context.Context, req *transportpb.ProbeRequest) (*transportpb.ProbeResponse, error) {
	to := req.GetTo()
	if to == 0 {
		to = t.id
	}
	if err := t.checkRoute(req.GetClusterId(), to); err != nil {
		return nil, err
	}
	t.Stats.ProbesServed.Add(1)
	from, address := req.GetFrom(), req.GetFromAddress()
	if from != 0 && from != t.id && ValidAddress(address) {
		t.mu.Lock()
		_, known := t.peers[from]
		t.mu.Unlock()
		if !known {
			t.Stats.Introduced.Add(1)
			t.emit(Event{Kind: Introduced, ID: from, Address: address})
		}
	}
	return &transportpb.ProbeResponse{ClusterId: t.cluster, Id: t.id}, nil
}
