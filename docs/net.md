# The network transport (`pact.net`)

`pkg/pact/net` moves Raft messages between the nodes of one cluster. It takes
the messages a `RawNode` hands out, gives back the messages that arrived, and
tells Raft two things it wants to know: that a peer could not be reached, and
how a snapshot transfer ended. It does not need the node driver, and the
driver does not need to know which transport it has.

Status: built and tested as described under [What is tested](#what-is-tested).
Read [What is not covered](#what-is-not-covered) before relying on it.

## The interface

```blood
pub trait Transport {
    fn send(t: Self, move msgs: Vec<pact.pb.Message>);
    fn add_peer(t: Self, id: u64, address: str);
    fn remove_peer(t: Self, id: u64);
    fn update_peer(t: Self, id: u64, address: str);
    fn advertise(t: Self, address: str);       // this node's own address, told to peers
    fn poll(t: Self, mut out: Vec<Event>) -> u64;
}

pub enum Event {
    Received { msg: pact.pb.Message },        // RawNode.step
    Unreachable { id: u64 },                  // RawNode.report_unreachable
    SnapshotStatus { id: u64, ok: bool },     // RawNode.report_snapshot
    Introduced { id: u64, address: str },     // a node outside the peer table said who it is
}
```

Every method returns at once and none does I/O. Two types implement it:

- `GrpcTransport`: the network transport, on Blood's `grpc`.
- `MemTransport`: a table of inboxes inside one process (`MemNetwork`), with
  the same feedback, for tests that do not need sockets.

Running the network transport:

```blood
let t = pact.net.GrpcTransport.new(pact.net.Config.new(cluster_id, my_id))?
let listener = pact.net.listen("0.0.0.0:2380")?
scope {
    let io = fork { t.run(listener) }      // all I/O happens on tasks under run
    t.add_peer(2, "10.0.0.2:2380")
    // per Ready:  t.send(ready.messages)
    // per loop:   t.poll(mut events)  or  t.poll_wait(mut events, timeout_ms)
    t.stop()
    std.tasks.Task.join_ok(move io)
}
listener.close()
t.close()
```

`run` needs `std.sys.Net`, `Poll`, `Clock`, `Random`, `http.HostLookup` and
`std.tasks.Tasks`. Time comes only from `std.sys.Clock` and the waits of
`std.sync` channels, and the reconnection delays from a generator seeded by
`Config.seed`; there is no global randomness in the package's own code.

## Delivery

Best effort. A message is delivered at most once. Messages from one node to
another arrive in the order they were sent as long as they travel on the same
stream; a stream ends when the link fails or is renewed, and what was in
flight then may be lost. Nothing is retransmitted: Raft does that itself.
Messages queued behind a snapshot overtake it (see below).

What the transport promises about feedback:

- `Unreachable(id)` is raised once when a link fails or cannot be opened, not
  once per lost message. It is raised again only after the link has been up
  in between, or when a peer's queue overflows after having drained.
- Every `MsgSnap` given to `send` gets exactly one `SnapshotStatus`, whatever
  happens to it.

## The protocol

`proto/pact/v1/transport.proto`, service `pact.v1.RaftTransport`, cleartext
HTTP/2 (gRPC). One connection per directed link: node A's connection to node B
carries only A's messages to B. B opens its own to A.

| Call | Shape | Use |
|---|---|---|
| `Stream` | client stream of `Envelope`, one `StreamAck` | ordinary messages, in order |
| `Snapshot` | client stream of `SnapshotChunk`, one `SnapshotAck` | one `MsgSnap` |
| `Probe` | unary | who is at this address; is it still there |

An `Envelope` holds the cluster id, the sender, the destination and `message`:
the `raftpb.Message` exactly as etcd's `raftpb` marshals it (and as `pact.pb`
does, byte for byte). A program that can marshal `raftpb.Message` and speak
gRPC can be a peer.

The Blood code for the messages and the service is generated from the proto
file by Blood's `proto.gen` and committed under `pkg/pact/net/pact/v1`.
`scripts/gen_proto.sh` regenerates it and `scripts/gen_proto.sh check` (run in
CI) fails when it is stale.

## Sending

`send` looks at each message's `to`, and either queues it for that peer or
drops it and counts why:

| Dropped because | Counter | Feedback |
|---|---|---|
| `to` is not a known peer | `dropped_no_peer` | none |
| the encoded message is larger than `max_message_bytes`, or its snapshot than `max_snapshot_bytes` | `dropped_oversize` | none |
| the peer's queue holds `queue_capacity` messages or `queue_max_bytes` bytes | `dropped_queue_full` | `Unreachable`, once until the queue has drained |
| the link is down, or failed while the message waited | `dropped_unreachable` | `Unreachable`, once per outage |
| the peer was removed while the message waited | `dropped_removed` | none |

A dropped `MsgSnap` is also reported with `SnapshotStatus { ok: false }`.

When a queue is full the newest message is the one dropped, as in etcd's
`rafthttp`. The queue bounds what a slow or dead peer can hold in memory:
`queue_max_bytes` of encoded messages per peer (64 MiB by default). Snapshot
data is not counted: it is the caller's memory already, and Raft sends a peer
one snapshot at a time.

Each peer has one sending task. It takes messages off the queue one by one
and writes them to the peer's stream.

## Connections

- **Opened when first needed.** The first message for a peer dials it. The
  dial is followed by a `Probe`: the peer must answer with this cluster's id
  and the expected node id, or the connection is dropped and counted as a
  failed dial.
- **The probe says who is calling.** Once `advertise(address)` has been
  called, every probe carries this node's own address in the request's
  `from_address` field. A receiver whose peer table has no entry for the
  sender reports `Event.Introduced { id, address }` (counted in
  `Stats.introduced`) and does nothing else: the owner decides whether to
  `add_peer`. Without this, a node can receive from a peer it has no address
  for and never answer it (`docs/runtime.md`, "The peer table"). An empty
  field says nothing, and an address that does not parse as `host:port` is
  not passed on. (At first the address travelled as gRPC metadata,
  `pact-from-address`; it is part of `transport.proto` now, so that a peer
  written against the `.proto` alone sends and reads it.)
- **One stream at a time.** Messages go out on one `Stream` call. The call is
  ended in order (the sender half-closes and reads the `StreamAck`) when it is
  `stream_max_age_ms` old, and the next message opens a new one. Renewing the
  stream gives every call a deadline and tells a dead peer from a quiet one.
- **A wait for the peer every `stream_max_bytes`.** Before more than that is
  outstanding on a connection (messages and snapshot data together), the
  sender waits for an answer: the end of the stream if one is open, else a
  probe. A single message larger than `stream_max_bytes` goes out alone, with
  a wait before and after. The reason is in
  [Working around `grpc`](#working-around-grpc).
- **Idle links are closed** after `idle_close_ms` without anything to send. A
  link whose peer has not answered for `stream_max_age_ms` is probed before it
  is used again.
- **Failure.** Any failed call ends the connection: the old channel is never
  used again. The peer is reported `Unreachable` (once), messages for it are
  dropped until the next dial, and the next dial waits for a delay that
  doubles with each failure in a row, from `backoff_base_ms` to
  `backoff_cap_ms`, drawn evenly from the upper half of that value so that
  nodes which lost a peer together do not all return together. The draw comes
  from SplitMix64 seeded with `Config.seed`, the node id and the peer's slot.
  A successful dial and probe resets the delay.
- **Re-addressing** (`update_peer`) and **removal** (`remove_peer`) close the
  connection at the next message or nudge. Messages queued for a removed peer
  are dropped, never sent to a peer added later in its place.

## Snapshots

A `MsgSnap` does not travel on the message stream. The sending task opens a
`Snapshot` call for it:

1. The first chunk carries the envelope fields, the `raftpb.Message` with the
   snapshot data taken out, the total size of the data, and the first piece.
2. Later chunks carry `snapshot_chunk_bytes` (64 KiB) of data each, with
   their offset.
3. The last chunk is marked and carries the CRC-32C of all the data.

Between two chunks the task sends whatever ordinary messages have been queued
meanwhile, so heartbeats keep flowing and overtake the snapshot. One snapshot
is sent to a peer at a time; a second one queued during a transfer is reported
failed (Raft does not ask for that).

The receiver checks the first chunk like an envelope, requires every chunk to
continue exactly where the last one stopped, and at the end requires the
announced size and the checksum. Only then does it hand over one `MsgSnap`
with the data back in place, and answer with the number of bytes it took. The
sender reports `SnapshotStatus { ok: true }` when that number equals what it
sent; any failure before that reports `ok: false` and ends the connection.

The receiver holds a snapshot in memory while it arrives, up to
`max_snapshot_bytes`. So does the sender: it is in the message. A transfer
that stops half way is dropped when its connection closes, or, if the
connection just went silent, when the idle timeout closes it.

## Receiving

One task accepts connections; each accepted connection is served by a task of
its own, up to `max_inbound` at a time (more are refused and counted). The
service checks everything that arrives:

| What | Result | Counter |
|---|---|---|
| envelope, first chunk or probe for another cluster | the call ends with `FAILED_PRECONDITION` | `recv_wrong_cluster` |
| ... for another node id | the call ends with `FAILED_PRECONDITION` | `recv_wrong_destination` |
| payload over `max_message_bytes` | that envelope is refused, the stream goes on | `recv_oversize` |
| payload that is not a `raftpb.Message`, or whose `from`/`to` differ from the envelope's | that envelope is refused, the stream goes on | `recv_malformed` |
| a gRPC message over `max_message_bytes` + 1 KiB | `grpc` ends the call with `RESOURCE_EXHAUSTED` | none |
| valid message, inbox holds `inbox_capacity` | dropped | `recv_dropped_full` |
| snapshot with a gap, a bad checksum, a wrong size, or no last chunk | the call ends with `INVALID_ARGUMENT` | `recv_malformed`, `snapshots_rejected` |
| whole snapshot, inbox full | the call ends with `RESOURCE_EXHAUSTED` | `recv_dropped_full`, `snapshots_rejected` |

A stream's `StreamAck` says how many of its envelopes were accepted, refused
and dropped. Nothing that arrives can crash the receiver: decoding is
`pact.pb`'s, which fails closed, and the tests below send it garbage.

A connection on which nothing arrives for `inbound_idle_ms` is closed.

The transport does not check that a sender is a member of the cluster. A
message from an unknown or removed node id that names the right cluster and
destination is handed to the owner.

## Limits and defaults

| Setting | Default | Meaning |
|---|---|---|
| `max_peers` | 16 | peers known at one time |
| `queue_capacity` | 4096 | messages queued per peer |
| `queue_max_bytes` | 64 MiB | bytes of messages queued per peer, snapshot data aside |
| `inbox_capacity` | 4096 | received messages waiting for `poll` |
| `max_message_bytes` | 4 MiB | largest encoded message, snapshot data aside; cannot be raised |
| `snapshot_chunk_bytes` | 64 KiB | snapshot data per chunk |
| `max_snapshot_bytes` | 1 GiB | largest snapshot accepted |
| `snapshot_timeout_ms` | 600 000 | one whole snapshot transfer |
| `connect_timeout_ms` | 1 000 | one dial |
| `call_timeout_ms` | 2 000 | a probe; the wait for a stream's answer |
| `stream_max_age_ms` | 2 000 | age at which the message stream is renewed |
| `stream_max_bytes` | 1 MiB | bytes outstanding before the sender waits for the peer |
| `idle_close_ms` | 30 000 | idle time before a connection is closed by its sender |
| `inbound_idle_ms` | 90 000 | silence before an accepted connection is closed |
| `backoff_base_ms`, `backoff_cap_ms` | 100, 5 000 | delay before dialling again |
| `max_inbound` | 64 | accepted connections served at one time |
| `poll_slice_ms` | 50 | how often the serving tasks look for a stop request |

`max_message_bytes` is capped at 4 MiB because `grpc` sends one message as one
HTTP/2 body within one stream window (4 MiB + 64 KiB). Raft's
`max_size_per_msg` must be set so that an append, with its largest single
entry, stays under it; a larger message is dropped by `send` every time.

How long a sender can be stuck on a dead link: a dial at most
`connect_timeout_ms`, a probe `call_timeout_ms`, a write on the message stream
until the stream's deadline (`stream_max_age_ms + call_timeout_ms` after it
was opened), a write during a snapshot until `snapshot_timeout_ms`.

## Stopping

`stop()` returns at once. `run` returns when every task has ended and every
connection is closed: the sending tasks as soon as their current call returns
(see the bounds above), the serving tasks within `poll_slice_ms`. What is
still queued is dropped. The listener belongs to the caller and is closed by
the caller after `run` has returned; then `close()` frees the transport. The
compiler holds the caller to both: a transport or listener that is not closed
does not compile.

## TLS

None. Connections are cleartext HTTP/2 and peers are not authenticated: the
cluster id and node id checks catch misconfiguration, not an attacker. Run it
on a trusted network or inside a tunnel (WireGuard, IPsec, an SSH or mTLS
proxy).

Blood 0.0.28 requires a `tls.Tls` provider even for cleartext gRPC calls.
The binaries and network tests provide `tls.Disabled`, which rejects any
attempt to negotiate TLS. Code that calls the transport or the remote KV
client directly needs to provide this layer too.

## The in-process transport

`MemNetwork.new(inbox_capacity)` is the table; `net.join(id)` gives node
`id` its `MemTransport`. Delivery is immediate and in order. `net.cut(a, b)`,
`heal`, `heal_all` and `set_up(id, bool)` make outages; a message to a cut or
stopped peer is dropped with one `Unreachable` per outage, a full inbox drops
the newest, and every `MsgSnap` gets its `SnapshotStatus`. Addresses are
ignored, except that a node that has called `advertise` is introduced
(`Event.Introduced`) to a receiver that has no entry for it, before its first
message, as the network transport's probe does. Messages are moved, not
encoded.

## Running on the simulator

`std.sim`'s network has two clocks, the one `std.sys.Clock` reads and the one
the VM wakes fibers by, and its own `Poll.wait`, `Clock.sleep` and timed-out
`Net.connect` move the first in one jump without parking the fiber. With more
than one fiber that runs the clock past every other fiber's deadline.
`pact.net.CoopEnv` (`CoopClock`, `CoopNet`, `CoopPoll` in `coop.blood`) wraps
the three so that they park the fiber and then bring the simulated clock up to
the VM's. Provide it after `std.sim.NetEnv`; the doc comment in `coop.blood`
has the full list.

Cost under the VM, measured on 0.0.24 (all fibers together; a test case may
use 200,000,000 steps):

| What | VM steps |
|---|---|
| the first message to a peer: dial, probe, open the stream, send | about 340,000 |
| one more message on the open stream | about 23,000 |
| a snapshot of 100,000 bytes (8 KiB chunks, a wait every 32 KiB) | about 8,500,000 |
| one idle second of two nodes with a connection between them, `poll_slice_ms` 500 | about 1,900,000 |
| the same with `poll_slice_ms` 20 | about 12,400,000 |
| a whole simulator test of this package | 1,000,000 to 26,000,000 |

The test `sim: cost` measures the first four and fails if one grows past
about three times these numbers.

Use a long `poll_slice_ms` on the simulator: a waiting task looks at its
socket at growing intervals up to 10 ms, and a short slice restarts that at
50 µs each time.

The simulator models one host, so a partition is named by a listening port:
cutting a node's port loses everything sent to that node, and everything its
accepted connections send back, while the connections the node opened itself
keep working. The simulator tests use that as a one-way partition.

## What is tested

`blood test pkg/pact/net`; `-k sim`, `-k live`, `-k wire`, `-k unit`, `-k mem`
select the groups. There are 39 tests: 18 on
the simulator, 3 live, 4 wire, 10 unit and 4 for the in-process transport.
All numbers below are from Blood 0.0.24 on Linux x86-64.

**Simulator** (`sim_tests.blood`, deterministic, each test on seeds 0 to 7;
`blood test pkg/pact/net -k sim: --seeds 0:64` was also run: 16 seeded tests on
64 seeds, 1,024 cases, all passed, in about eight minutes. The seed feeds the
simulator and `Config.seed`):

| Test | What it shows |
|---|---|
| two endpoints | 20 messages each way arrive in order; one connection per direction |
| three endpoints | 6 directed links, 8 messages each, every stream in order |
| partition | messages into the cut are lost; `Unreachable` once in 20 rounds of sending; the other direction keeps flowing; after the heal a new connection carries the traffic |
| connection reset | every socket operation fails; reported once; a new connection afterwards |
| added delay | 5 to 8 ms per hop: delivery takes at least that long, order holds, nothing is reported |
| peer down at first dial | refused dials back off, 10 messages dropped, one report; reached once the peer listens |
| snapshot with traffic | 100,000 bytes in 8 KiB chunks arrive whole, and the 6 heartbeats queued behind the snapshot arrive before it |
| snapshot cut off | a partition in mid-transfer: `SnapshotStatus` failed, nothing handed to the receiver; the retry succeeds; the half transfer is dropped when the idle timeout closes its connection |
| full queue | 20 messages into a queue of 8: 12 dropped and counted, one report; the byte bound; a snapshot larger than the byte bound is still queued and sent; a snapshot into a queue full by count is reported failed at once |
| full inbox | 10 envelopes into an inbox of 4: the answer says 4 accepted, 6 dropped; polling makes room |
| wrong cluster, wrong node | such an envelope ends its stream with `FAILED_PRECONDITION`; the probe refuses the same |
| two misconfigured transports | a node of another cluster, and a node with another id at a peer's address: nothing is sent, one report each |
| a node outside the peer table | a sender that has called `advertise` is reported as `Introduced`, with its address, before its first message; it cannot be answered until the owner adds it and can afterwards; a sender that has not called it, a peer in the table, the node itself, another cluster's node and an address that is none are not reported |
| malformed and oversized | garbage, a forged sender and a payload over the limit are refused one by one and the stream goes on; a message far over the limit is refused by gRPC; `send` refuses an oversized message |
| bad snapshots | wrong checksum, flipped bit, gap, no last chunk, other cluster, over the size limit, not a snapshot: 7 refusals, 1 accepted |
| peers at run time | unknown peer dropped; added; re-addressed to another listener; removed (the connection closes at both ends); messages queued for a removed peer are not sent to its successor; more peers than slots are refused |
| quiet link | a stream is renewed while idle and an idle connection closed and reopened, without a report; a peer that vanished during the quiet spell is found by the probe before the next write |
| cost | VM steps of the basic operations stay within bounds |

Each test ends by stopping every transport and checking that the simulator
has no socket open except the listeners the test still holds.

**Live** (`live_tests.blood`, native threads, real sockets on 127.0.0.1):

| Test | What it shows |
|---|---|
| three endpoints | 200 messages on each of 6 links in order; a message of 4 MiB less 64 bytes; a 3 MiB snapshot that arrives whole while 50 heartbeats behind it flow; `stop` to `run` returning in under 2 s; afterwards the transport descriptor count returns to baseline and nothing answers on the three ports |
| late peer | a port that refuses: 20 messages dropped, one report; the peer is reached once it listens there and releases its sockets on shutdown |
| large messages | ten messages of exactly 4 MiB with small ones between and two 3 MiB snapshots, on one connection without a failure; 4 MiB + 1 byte is refused by `send` |

The descriptor checks exclude Linux eventfds and macOS kqueues. Blood
caches one of these per worker for cancelling blocking socket waits, and
pool threads outlive the transport. The checks still count sockets and
files. A separate live test checks that opening a listener raises the
count by one and closing it restores the baseline.

The three transport scenarios were run 30 times in a row after the last change to the
sending order, and 15 times more on the final code: 135 passes, no failure.

**grpc-go** (`interop/transport.sh`, `docs/interop.md`): this transport as one process and
the transport of `gopactd` on grpc-go as another exchange, in each direction,
a probe, 250 heartbeats in order, an append of exactly 4 MiB and a 3 MiB
snapshot, with no link failure and one connection; each server refuses the
other side's wrong cluster and wrong node with `FAILED_PRECONDITION` and the
same text; a message of 4 MiB + 1 byte in a stream is counted rejected and
the stream goes on. The script fails when the Go side is given another
cluster id. Beyond that, every run of `interop/mixed.sh` has the two
transports carry a cluster's traffic in both directions, snapshots included
([interop.md](interop.md)). grpc-go is given the HTTP/2 windows of Blood's
preset (4 MiB + 64 KiB per stream, 16 MiB per connection); nothing else had
to be adjusted on either side.

**Wire** (`wire_tests.blood`, `interop/go/transport`):

| Test | What it shows |
|---|---|
| payload bytes | for every `Message` in `testdata/vectors/raftpb.txt` (encoded by etcd-io/raft v3.7.0; over 200), the envelope's `message` is those bytes exactly, also after the envelope itself is encoded and decoded |
| Go to Blood | `testdata/vectors/transport_go.txt`, written by Go protobuf and the etcd types: 9 envelopes, 3 snapshots in 6 chunks, 2 stream answers, 1 snapshot answer, 4 probe messages (one request with `from_address`). Blood decodes each, checks it against what the line says it holds, and encodes it back to the same bytes |
| Blood to Go | `testdata/vectors/transport_blood.txt`, written by Blood: the same kinds with other content. Go decodes each envelope with Go protobuf and the payload with etcd's `raftpb`, checks the content, re-encodes to the same bytes, and reassembles each snapshot |
| the readers can fail | both readers refuse a changed payload byte, a changed word, a changed checksum, a changed probe address and a missing chunk |

The Go code for the messages is generated by `protoc` 35.1 (`grpcio-tools`)
with `protoc-gen-go` 1.36.11 and `protoc-gen-go-grpc` 1.6.2 from the same
`.proto` file (`scripts/gen_proto.sh go`), not written by hand. CI has no `protoc`; the Go
test `TestGeneratedCodeMatchesProto` compares the generated code's messages,
fields, numbers, types and calls with the `.proto` text and fails when they
differ.

**Can the tests fail?** 29 bugs were planted in the package, one at a
time, and the tests run against each; every one made at least one test fail.
They were: no cluster check; no destination check; oversize accepted; forged
sender accepted; no checksum check; a gap in a snapshot accepted; the last
chunk not marked; snapshot data left in the message; an extra byte in the
payload; a received message silently skipped; the queue never full; an
oversized snapshot queued by `send`; snapshot data counted against the byte
bound; every
overflow reported; the inbox never full; `poll` not making room; `Unreachable`
on every failure; never dialling again; no cap on the backoff; no messages
during a snapshot; snapshot status always ok; idle accepted connections never
closed; idle outgoing connections never closed; a stale link kept after
re-addressing; the message stream never renewed; no probe before reusing a
silent link; a removed peer's link kept open; the probe answer's id
ignored; and the delay test run without delay. Five of them survived the
first version of the tests (the last five listed); the tests were
strengthened until they did not. The planted bugs were temporary and are not
kept as a script.

## What is not covered

- **No TLS, no authentication of peers.** See above.
- **No membership check on receive.** A removed node that still knows the
  cluster id can send messages; filtering by membership is the node layer's
  job.
- **Real networks.** The live tests run on the loopback of one machine. Loss,
  reordering, MTU, half-open connections and slow links are covered only as
  far as the simulator models them (partition, reset, delay).
- **The simulator's partitions are one-way per listening port.** A partition
  that cuts both directions between two of three nodes while both still reach
  the third is not tested on the gRPC transport.
- **Snapshots are held in memory** on both sides, and sent from memory. A
  snapshot larger than memory allows needs a streaming source and sink, which
  the `Transport` interface does not have.
- **Large snapshots under the VM.** The simulator tests send 100 KiB to
  120 KiB; a snapshot of megabytes is covered only by the live tests.
- **Sending is one message per round trip of work in the task**, not batched
  writes; throughput has not been measured or tuned. After every
  `stream_max_bytes` the sender waits for one round trip.
- **A sender can be stuck in a write** until the stream's deadline when a
  peer stops reading (bounds under Limits). `stop()` waits for that.
- **Feedback events are not bounded.** The inbox bounds received messages.
  `Unreachable` (once per outage) and `SnapshotStatus` (once per snapshot)
  are always kept, so an owner that never polls while links go up and down
  grows slowly.
- **`max_peers` is fixed** when the transport is made; adding more is refused
  and counted (`peers_refused`).
- **An accepted connection's task handle is kept until `run` ends**, so a
  node that accepts very many short connections over its life grows by one
  small handle per connection.
- **Which HTTP/2 limit the unread backlog ran into** between two Blood ends
  (next section) was not pinned down. Against grpc-go a sender that never
  waits fails at Blood's own cap on queued bytes, so the bound is needed for
  that alone.
- CI runs these tests on Linux x86-64.

## Working around `grpc`

Things in Blood 0.0.24's `pkg/grpc` and `pkg/http` that shaped the design:

- **A channel reads from its socket only while a caller waits for a
  response.** A sender that only writes never reads what the peer sends back.
  In the first live runs, about one in ten failed: after a 4 MiB message and
  the first chunk of a snapshot had been written without a read, the next read
  ended the connection with `Internal: http/2 protocol error`. The sender now
  waits for an answer before more than `stream_max_bytes` are outstanding
  (`GrpcTransport.settle`). With that, 45 consecutive runs of each live test
  passed, one of which sends ten messages of exactly 4 MiB in a row.

  What grpc-go says about it (from the mixed-cluster work, `docs/interop.md`). An experiment, not kept in the tree: a
  build that allows `stream_max_bytes` of 64 MiB, so that the sender never
  waits, sent bursts of four rounds (two heartbeats and a 4 MiB message
  each) and a 3 MiB snapshot to a grpc-go server with its logging turned
  up. In three runs of three the Blood sender failed during the first burst
  with `ResourceExhausted: http/2 send buffer limit exceeded` and reset the
  connection; the server had received the first four 4 MiB messages
  (16 MiB) and nothing after them. grpc-go logged no protocol violation,
  only `connection reset by peer`. The status is Blood's own: `pkg/grpc`
  gives it for HTTP/2's `ENHANCE_YOUR_CALM`, which Blood's `pkg/http/h2`
  raises when the body bytes queued for sending pass `max_send_buffered`,
  16 MiB in the streaming preset, the size of the connection window. The
  likely chain, read from the sources and not traced: a sender that does not
  read never takes in the peer's `WINDOW_UPDATE` frames, so once the window
  is spent what it sends only queues, until the queue is full. So against
  grpc-go the wait is needed for a reason that is understood, and as far as
  grpc-go's server can tell Blood's client keeps to HTTP/2. The
  `http/2 protocol error` between two Blood ends after about 4 MiB is not
  explained by this: grpc-go did not object to the same traffic, which
  points at what Blood's server sends back or at how Blood's client reads
  it, and that was not looked into. With the wait in place, no run of
  `interop/transport.sh` or `interop/mixed.sh` showed either error.
- **A call without a deadline can block forever** in a write to a peer that
  has stopped reading. Every call here has a deadline, which is why the
  message stream is renewed by age.
- **`grpc.serve_reactor` cannot be stopped under the VM**, so the server is an
  accept loop over `ServerConnection.poll`, one task per connection.
- **A server handler must be an ordinary (droppable) value** and its methods
  cannot use services, so it cannot own a channel or a lock. The service holds
  `view`s of the transport's lock and inbox instead; the connection's task
  keeps the transport borrowed for as long as the service lives. `std.hot`
  boxes, which Blood's own tests use for this, are refused by the VM.
- **A task cannot be given a socket**, only borrow shareable values: accepted
  sockets reach their tasks through a channel.
- **A failed channel stays failed.** After any failure the transport dials
  again and never reuses the old channel.
