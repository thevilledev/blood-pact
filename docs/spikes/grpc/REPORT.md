# Spike report: gRPC over Blood's network simulator

**Bottom line:** gRPC works end to end on `SimNet` under `--engine vm`, but only with a small `Poll` wrapper I had to write, and it is expensive in VM steps. Unary, client-streaming, bidi, partition/reset/delay and real sockets all pass. The length-prefixed fallback also works and costs about 7.5× fewer VM steps per round trip.

Everything is in `/tmp/claude-0/s/172404196938/scratchpad/spike-grpc`. I did not touch `/home/user/blood-pact` or the blood-src clone.

## Verdicts

| # | Question | Verdict |
|---|---|---|
| 1 | Unary over SimNet + SimPoll, `Tasks.Deterministic`, forked client and server, `--engine vm` | **Works, with a wrapper.** Out of the box the client fails with `deadline exceeded`. |
| 2 | Client-streaming and bidi in the simulator | **Works.** Includes a stream held open across 36 s of virtual time and a 1 MiB chunked upload. |
| 3 | Partition / reset / delay mid-test | **Works**, with two modelling caveats (below). |
| 4 | Same code on real localhost sockets | **Works**, as native tests and as a built binary. |
| 5 | Fallback: length-prefixed frames over SimNet TCP | **Works** (proved anyway, for the cost comparison). |

Evidence (final runs):

```
$ blood test --engine vm -k "sim: "
ok listed=0 picked=8 executed=8 passed=8 failed=0 skipped=0 refused=0

$ blood test --engine native -k "live: "
ok listed=0 picked=2 executed=2 passed=2 failed=0 skipped=0 refused=0

$ blood test            # default engine: sim tests go to the VM, live ones native
ok listed=0 picked=11 executed=11 passed=11 failed=0 skipped=0 refused=0

$ blood check
ok: check

$ blood build spike.main -o .../spike-live && ./spike-live
port 38035 echoed: hello from a real socket     (exit 0)
```

`blood lint` exits 1 with spike-quality warnings (`silent_catch`, `sleep_in_test`, a naming advice). I did not fix them.

## Why question 1 needs a wrapper

- **SimNet never blocks.** `accept` and `recv` on an empty socket return `WouldBlock`, even on a "blocking" socket.
- **`SimPoll.wait(timeout)` does not yield.** With nothing ready it jumps the simulator clock straight to the deadline and returns. The client fiber therefore times out before the server fiber ever runs. The first naive test failed with `assertion_failed: "deadline exceeded" != ""`.
- **There are two virtual clocks.** `std.sim.ClockCtrl` drives SimNet, SimPoll and `std.sim.SimClock`. The VM fiber clock (`std.tasks.fiber_now()`, `fiber_sleep`) is separate, and nothing links them.

The fix is `CoopPoll` in `coop.blood`: probe with a zero timeout, and if nothing is ready, park the fiber with `fiber_sleep` and then pull `ClockCtrl` up to the fiber clock. The VM clock only jumps when no fiber can run, so time moves only when everyone is idle. It polls with exponential backoff (50 µs to 10 ms virtual); it is not event-driven.

## What the fault tests showed (question 3)

API: `std.sim.NetCtrl.partition_both(a, b)`, `partition(from, to)`, `heal_both`, `heal`, `heal_all()`, `set_faults(std.sim.NetFaults { ... })`, `reset_socket(fd: i32)`. Endpoints are `std.sim.Endpoint.any()`, `.loopback(port)`, `.host(addr)`, `.of(addr, port)`.

| Scenario | What the gRPC client sees |
|---|---|
| Call on an established channel during a partition | `Code.DeadlineExceeded: deadline exceeded`, exactly at the call deadline (1000 ms). With no deadline it would hang. |
| `Channel.open` during a partition | `Code.DeadlineExceeded: deadline exceeded` (SimNet `connect` fails `IoKind.TimedOut`). |
| Same old channel after heal | `ok`, and `Channel.failure()` is `none`. |
| New channel after heal | `ok`. |
| `NetFaults { base_delay_ns: 5_000_000 }` | Call succeeds; takes at least 10 ms virtual instead of under 5 ms. |
| `NetFaults { reset_one_in: 1 }` | `Code.Unavailable: network: Connection reset by peer`. `Channel.failure()` is sticky with the same status; later calls on that channel fail the same way. |
| New channel after `NetFaults.none()` | `ok`. |

Two caveats for the cluster harness:

- **A partition black-holes TCP bytes.** `send` succeeds and the bytes vanish; they are not retransmitted after heal. The old channel survived here only because whole HTTP/2 frames were lost. I would not rely on that: redial after any failed call, or have the harness reset sockets when it partitions.
- **SimNet is a single-host model.** A client socket's source address equals the destination address, with an ephemeral port. A rule can name the listener, but not which node dialled it. Listening on a separate port per directed link, or a `Net` wrapper that knows the current node, would get per-link partitions; I did not test either.

I injected reset through the global fault knob, not `reset_socket`, because `grpc.Channel` hides its fd.

## Runtime cost

- **Each `blood test` invocation has about 8 s of fixed overhead** with the grpc/http closure, even for one unchanged test. All 11 tests take about 22 s wall; the tests themselves sum to about 13 s.
- **The VM allows 200,000,000 steps per test case** (`VM_TEST_STEPS` in `compiler/runner/test_exec.blood`; I found no flag for it). Exceeding it reports `the VM stopped without a verdict (trap 7)`. The VM ran about 16M steps/s here.
- **Measured VM steps, both fibers together:**

| Operation | VM steps |
|---|---|
| `Channel.open` | ~15k |
| Unary call, 256-byte payload | ~198k |
| Round trip on an open bidi stream | ~142k |
| Round trip with raw length-prefixed frames | ~18.8k |
| 1 MiB client-streaming upload | ~56M (3.5 s wall) |

- **What that implies:** about 1,000 unary calls or 1,400 stream round trips fit in one VM test case. A 4 MiB snapshot would likely not fit (extrapolated from 1 MiB; not run).
- **Idle virtual time is not free.** My first 60 s idle-stream test blew the step budget. After raising the server poll slice to 1 s and the backoff cap to 10 ms, 36 s of virtual idle costs about 2 s wall.
- **Runs are deterministic:** the cost test's total was 17,028,679 steps on repeated runs.
- **Native live tests** take 2–7 ms each. The release binary took 18 s to build and is 2.0 MB.

Decision for you: gRPC-over-SimNet is fine for transport-level tests, but the 256-seed cluster sweeps will hit the step budget quickly. I'd put an in-memory or raw-framed transport behind the `Transport` interface for those and keep gRPC for a smaller set; say if you'd rather I measure a 3-node gRPC mesh first.

## Engine rules

- Tests that use `Tasks.Deterministic` with `fork` are VM-only. `--engine native` refuses them: "the test runs VM fibers … use --engine vm".
- SimNet tests without a fork are not VM tests. `--engine vm` refuses them with "host effects require native execution"; the default engine runs them natively.
- Live-socket and `PoolTasks` tests are native-only.
- Plain `blood test` routes each correctly.
- `grpc.serve_reactor` looks unusable under the VM: its stop check is `std.tasks.scope_cancelled()`, documented as always false under the VM, so it could never be stopped. This is from reading the source, not a run. The hand-written accept loop with `ServerConnection.poll` works on both engines.

## Manifests

`/tmp/claude-0/s/172404196938/scratchpad/spike-grpc/workspace.blood`:

```blood
Workspace {
    members: ["pkg/*"]
    toolchain: "0.0.24"
    grants: [
        Grant { via: ["grpc", "http"], caps: [.Clock, .Fs, .Net, .Process, .Random, .Scheduler] }
        Grant { via: ["grpc", "http", "schedule"], caps: [.Clock] }
        Grant { via: ["grpc", "http", "tls"], caps: [.Fs] }
        Grant { via: ["grpc", "http", "tls.io"], caps: [.Fs, .Net] }
    ]
}
```

`/tmp/claude-0/s/172404196938/scratchpad/spike-grpc/pkg/spike/package.blood`:

```blood
Package {
    name: "spike"
    entry: "spike.main"
    caps: [.Clock, .Fs, .Net, .Process, .Random, .Scheduler, .Stdio]
    deps: [
        Dep { name: "grpc", source: .Blood, caps: [.Clock, .Fs, .Net, .Process, .Random, .Scheduler] }
    ]
}
```

No `test_caps` and no `test_deps` were needed. `.Stdio` is only for `main`. `http`, `std.sim` and `std.tasks` resolve without a `Dep` of their own. `blood pkg lock` reported `pkg: 7 verified dependencies`.

## API cheat-sheet (as used)

**Simulated environment**

```blood
provide { std.tasks.Tasks = std.tasks.Tasks.Deterministic,
          std.sim.SimTapeStore, std.sim.SimClockStore, std.sim.SimNetStore,
          std.sim.NetEnv,          // bundle: std.sim.SimClock + SimNet + SimPoll
          CoopPoll,                // my wrapper; chains above SimPoll
          std.sim.SimRandom,       // Channel.open needs std.sys.Random
          http.LiteralLookup } {   // http.HostLookup for "127.0.0.1"
    ...
}
```

**Live environment**

```blood
provide { http.LiteralLookup, std.sys.Net.Live, std.sys.Poll.Live, std.sys.Clock.Live,
          std.sys.Random.Live, std.tasks.Tasks = std.tasks.PoolTasks } { ... }
// in main:
provide { std.sys.Host, http.LiteralLookup, std.tasks.PoolTasks } { ... }
```

**Sockets**

- `std.sys.Net.listen(std.sys.SocketAddr.localhost(port), std.sys.ListenOptions { backlog: 4 }) -> std.os.Fd`
- `std.sys.Net.local_port(fd) -> u16`
- `std.sys.Net.accept(listener) -> std.os.Fd` and `accept_nonblocking(listener)`
- `std.sys.Net.set_nonblocking(fd, true)`
- `std.sys.Net.connect(addr, .None) -> std.os.Fd`
- `std.sys.Net.send(fd, bytes: [u8])`
- `std.sys.Net.recv_upto(fd, mut into: std.bytes.Bytes, max) -> u64` (0 means EOF)
- `std.sys.Net.close_quiet(move fd)`
- `std.os.Fd` is linear. All of these fail `std.sys.IoError { kind: IoKind, path }`.

**Tasks**

- `scope { let t = fork { expr }; ... }`
- `std.tasks.Task.join(move t) -> Result<T, E>`; `std.tasks.Task.join_ok(move t) -> T` for infallible forks
- Stop signal: `std.sync.WaitFlag.new()`, `.notify_all()`, `.is_set()`; it is borrowed across forks

**Time**

- `std.sys.Clock.now() -> u64` in ns
- `std.tasks.fiber_sleep(ns)`, `std.tasks.fiber_now()`, `std.tasks.fiber_yield()`
- `std.sim.ClockCtrl.peek_ns()`, `.set_mono(ns)`, `.advance(ns)`
- `std.perf.steps()` is nonzero only under the VM

**gRPC server**

- `impl grpc.ServerHandler for H` with `start(mut h, mut call)`, `message(mut h, mut call, payload: Vec<u8>)`, `half_close(mut h, mut call)` (all `fails { grpc.Status }`) and `cancel(mut h, mut call, cause: grpc.CancelCause)`
- On the call: `call.path_eq(str)`, `call.id() -> u32`, `call.send_message(move Vec<u8>)?`, `call.finish(grpc.Status.ok())`
- `http.H2Socket.accept(move fd, http.H2Config.streaming())`
- `grpc.ServerConnection.new(move socket, handler)`, then `conn.poll(wait_until_ns)`, `conn.is_closed()`, `conn.close()`
- `poll` waits at least 1 ms. The handler field is private after `new`, so hand state out through a channel or shared value.

**gRPC client**

- `grpc.ChannelConfig.cleartext("127.0.0.1", port)?` with `.with_private_ips()`, `.with_connect_timeout_ms(n)`, and `.with_default_timeout_ms(n)` or `.without_default_timeout()`
- `grpc.Channel.open(move cfg)?` connects eagerly; `grpc.Channel.close(move ch)`; `grpc.Channel.failure(ch) -> Option<grpc.Status>`
- Unary: `grpc.Channel.unary(mut ch, path, req: [u8], grpc.CallOptions.default())? -> UnaryReply { payload, headers, trailers }`
- Streams: `grpc.Channel.client_stream` / `bidi_stream(mut ch, path, opts)? -> (CallSender, CallReceiver)`
- On a stream: `Channel.send(mut ch, tx, bytes)?`, `Channel.half_close(mut ch, tx)?`, `Channel.recv(mut ch, rx)? -> Option<Vec<u8>>` (`.None` after OK trailers), `Channel.release(mut ch, rx)`
- Per-call deadline: `grpc.CallOptions.default().with_timeout_ms(n)`
- `grpc.Status { code: grpc.Code, message: str }`; `"${s.code}"` prints `Code.Unavailable`

## Key files

All under `/tmp/claude-0/s/172404196938/scratchpad/spike-grpc/pkg/spike/`:

- `coop.blood` — `CoopPoll` and `coop_sleep` (pasted below)
- `echo.blood` — service, `serve_one`, `serve_many`, `open_channel`, `unary_once` (pasted below)
- `sim_unary_tests.blood` — question 1 (pasted below)
- `sim_stream_tests.blood` — question 2: `collect_call`, `chat_call`, three tests
- `sim_fault_tests.blood` — question 3: partition script and reset/delay script
- `sim_cost_tests.blood` — step-cost measurement
- `framed.blood`, `framed_tests.blood` — question 5 fallback, plus a native SimNet partition test
- `live_tests.blood`, `main.blood` — question 4

`coop.blood`:

```blood
/// Cooperative simulation glue: makes `std.sim.SimPoll` waits park the calling VM fiber so sibling
/// fibers (the peer end of a simulated connection) can run before virtual time moves.
namespace spike

/// First virtual-time slice a waiting fiber parks for between readiness probes.
pub const COOP_MIN_NS: u64 = 50_000
/// Longest slice: an idle waiter probes at least this often (bounds simulated delivery latency).
pub const COOP_MAX_NS: u64 = 10_000_000

/// Park this fiber for `ns` of VM virtual time, then pull the simulator clock
/// (`std.sim.ClockCtrl`, read by `SimNet`/`SimPoll`/`std.sim.SimClock`) up to the VM clock.
/// The VM clock only jumps once no fiber can run, so time moves only when everyone is idle.
pub fn coop_sleep(ns: u64) needs { std.sim.ClockCtrl } {
    std.tasks.fiber_sleep(ns)
    std.sim.ClockCtrl.set_mono(std.tasks.fiber_now())
}

/// `std.sys.Poll` wrapper for fiber-per-node simulations. `SimPoll.wait(timeout)` alone jumps
/// the virtual clock straight to the deadline without yielding; this probes with a zero timeout
/// and parks the fiber between probes with exponential backoff.
pub layer CoopPoll: std.sys.Poll needs { std.sys.Poll, std.sim.ClockCtrl } {
    fn wait(mut p: std.sys.Poller, mut out: Vec<std.sys.PollEvent>, timeout_ns: Option<u64>) -> u64 fails { std.sys.IoError } {
        let start: u64 = std.sim.ClockCtrl.peek_ns()
        let slice: u64 = COOP_MIN_NS
        loop {
            let n: u64 = std.sys.Poll.wait(mut p, mut out, .Some(0))?
            if n > 0 { break n }
            let nap: u64 = match timeout_ns {
                .Some(dt) => {
                    let used: u64 = std.sim.ClockCtrl.peek_ns() - start
                    if used >= dt { break 0 }
                    std.num.min(slice, dt - used)
                },
                .None => slice,
            }
            coop_sleep(nap)
            slice = std.num.min(slice * 2, COOP_MAX_NS)
        }
    }
    ..
}
```

`echo.blood`:

```blood
/// Shared gRPC test service + client helpers used by the simulator and live-socket tests.
/// Raw `bytes` payloads, no generated code: `grpc.ServerHandler` on the server side and the raw
/// `grpc.Channel` call primitives on the client side.
namespace spike

/// Unary: reply = request bytes.
pub const ECHO_PATH: str = "/spike.Transport/Echo"
/// Client streaming: N request messages, one reply `"<count>:<total bytes>"` at half-close.
pub const COLLECT_PATH: str = "/spike.Transport/Collect"
/// Bidi streaming: every request message is answered at once with `"ack:" + payload`.
pub const CHAT_PATH: str = "/spike.Transport/Chat"

@derive(Copy)
priv struct StreamTally {
    count: u64
    bytes: u64
}

/// One handler value per connection; per-call state is keyed by the HTTP/2 stream id.
pub struct SpikeService {
    priv tallies: Map<u32, StreamTally> = []
}

pub fn SpikeService.new() -> SpikeService { SpikeService {} }

impl grpc.ServerHandler for SpikeService {
    fn start(mut h: Self, mut call: grpc.ServerCall) fails { grpc.Status } {
        if call.path_eq(ECHO_PATH) || call.path_eq(CHAT_PATH) { return }
        if call.path_eq(COLLECT_PATH) {
            h.tallies.insert(call.id(), StreamTally { count: 0, bytes: 0 })
            return
        }
        fail grpc.Status.unimplemented("unknown method: ${call.path()}")
    }

    fn message(mut h: Self, mut call: grpc.ServerCall, payload: Vec<u8>) fails { grpc.Status } {
        if call.path_eq(ECHO_PATH) {
            call.send_message(payload.clone())?
            call.finish(grpc.Status.ok())
            return
        }
        if call.path_eq(COLLECT_PATH) {
            let t: StreamTally = h.tallies.lookup(call.id()) ?? StreamTally { count: 0, bytes: 0 }
            h.tallies.insert(call.id(), StreamTally { count: t.count + 1, bytes: t.bytes + payload.len() })
            return
        }
        // Chat: answer each frame immediately; the reply is flushed before half-close.
        let reply: Vec<u8> = std.bytes.of_str("ack:")
        reply.push_bytes(payload.view_of())
        call.send_message(move reply)?
    }

    fn half_close(mut h: Self, mut call: grpc.ServerCall) fails { grpc.Status } {
        if call.path_eq(COLLECT_PATH) {
            let t: StreamTally = h.tallies.remove(call.id()) ?? StreamTally { count: 0, bytes: 0 }
            call.send_message(std.bytes.of_str("${t.count}:${t.bytes}"))?
            call.finish(grpc.Status.ok())
            return
        }
        if call.path_eq(CHAT_PATH) { call.finish(grpc.Status.ok()) }
    }

    fn cancel(mut h: Self, mut call: grpc.ServerCall, cause: grpc.CancelCause) {
        let _ = h.tallies.remove(call.id())
    }
}

/// Accept one connection and serve it until the peer closes it or `budget_ns` passes.
/// `pause` runs between empty `accept` attempts: the simulator's `accept` never blocks (it
/// answers `WouldBlock`), so a simulated caller parks its fiber there; a live caller passes a
/// no-op because the live `accept` blocks. Returns whether the peer closed cleanly in time.
pub fn serve_one(listener: std.os.Fd, budget_ns: u64, pause: () -> ()) -> bool
    needs { std.sys.Net, std.sys.Poll, std.sys.Clock } {
    let started: u64 = std.sys.Clock.now()
    let peer: std.os.Fd = loop {
        let got: Option<std.os.Fd> = try { .Some(std.sys.Net.accept(listener)?) } catch { _ => .None }
        match move got {
            .Some(fd) => break fd,
            .None => (),
        }
        if std.sys.Clock.now() - started > budget_ns { return false }
        pause()
    }
    let socket: http.H2Socket = try { http.H2Socket.accept(move peer, http.H2Config.streaming())? } catch { _ => return false }
    let conn = grpc.ServerConnection.new(move socket, SpikeService.new())
    while !conn.is_closed() && std.sys.Clock.now() - started < budget_ns {
        conn.poll(std.sys.Clock.now() + 1_000_000_000)
    }
    let clean: bool = conn.is_closed()
    conn.close()
    clean
}

/// One cleartext (h2c prior-knowledge) channel to `127.0.0.1:port`. `call_timeout_ms == 0` means
/// calls have no default deadline (what a long-lived raft stream wants).
pub fn open_channel(port: u16, call_timeout_ms: u64) -> grpc.Channel
    needs { std.sys.Net, std.sys.Poll, std.sys.Clock, std.sys.Random, http.HostLookup }
    fails { grpc.Status } {
    let base = grpc.ChannelConfig.cleartext("127.0.0.1", port)?
        .with_private_ips()
        .with_connect_timeout_ms(2_000)
    let cfg = if call_timeout_ms == 0 { base.without_default_timeout() } else { base.with_default_timeout_ms(call_timeout_ms) }
    grpc.Channel.open(move cfg)?
}

/// Open a channel, make one unary echo call, close the channel.
pub fn unary_once(port: u16, payload: [u8]) -> Vec<u8>
    needs { std.sys.Net, std.sys.Poll, std.sys.Clock, std.sys.Random, http.HostLookup }
    fails { grpc.Status } {
    let ch = open_channel(port, 5_000)?
    let res = try grpc.Channel.unary(mut ch, ECHO_PATH, payload, grpc.CallOptions.default())
    grpc.Channel.close(move ch)
    match res {
        .Ok(reply) => reply.payload,
        .Err(e) => fail e,
    }
}

/// Accept loop for many connections on one task: accepts whatever is pending, gives each live
/// connection one bounded `poll` turn, drops closed ones, until `stop` is set. The listener is
/// switched to non-blocking so the same loop runs on live sockets and on the simulator.
/// `idle` runs when there is no connection to poll (park the fiber / sleep a little).
/// Returns how many connections were accepted.
pub fn serve_many(listener: std.os.Fd, stop: std.sync.WaitFlag, idle: () -> ()) -> u64
    needs { std.sys.Net, std.sys.Poll, std.sys.Clock } {
    let _ = try std.sys.Net.set_nonblocking(listener, true)
    let conns: Vec<grpc.ServerConnection<SpikeService>> = []
    let accepted: u64 = 0
    while !stop.is_set() {
        loop {
            let got: Option<std.os.Fd> = try { .Some(std.sys.Net.accept_nonblocking(listener)?) } catch { _ => .None }
            let .Some(peer) = move got else { break }
            match (try http.H2Socket.accept(move peer, http.H2Config.streaming())) {
                .Ok(socket) => {
                    conns.push(grpc.ServerConnection.new(move socket, SpikeService.new()))
                    accepted += 1
                },
                .Err(_) => (),
            }
        }
        if conns.is_empty() {
            idle()
            continue
        }
        let i: u64 = 0
        while i < conns.len() {
            conns[i].poll(std.sys.Clock.now() + 1_000_000)
            if conns[i].is_closed() {
                match (try conns.swap_remove(i)) {
                    .Ok(dead) => dead.close(),
                    .Err(_) => (),
                }
            } else {
                i += 1
            }
        }
    }
    for conn in move conns { conn.close() }
    accepted
}

/// `"<Code>: <message>"` for assertions and logs.
pub fn status_text(s: grpc.Status) -> str { "${s.code}: ${s.message}" }
```

`sim_unary_tests.blood`:

```blood
namespace spike

test "sim: grpc unary echo over SimNet with forked server and client" {
    provide { std.tasks.Tasks = std.tasks.Tasks.Deterministic, std.sim.SimTapeStore, std.sim.SimClockStore, std.sim.SimNetStore, std.sim.NetEnv, CoopPoll, std.sim.SimRandom, http.LiteralLookup } {
        let listener: std.os.Fd = std.sys.Net.listen(std.sys.SocketAddr.localhost(7001), std.sys.ListenOptions { backlog: 4 })?
        defer std.sys.Net.close_quiet(move listener)
        let port: u16 = std.sys.Net.local_port(listener)?
        let (served, echoed): (bool, Result<Vec<u8>, grpc.Status>) = scope {
            let server = fork { serve_one(listener, 10_000_000_000) { => coop_sleep(COOP_MIN_NS) } }
            let client = fork { unary_once(port, b"raft-msg-1")? }
            let got = std.tasks.Task.join(move client)
            let clean: bool = std.tasks.Task.join_ok(move server)
            (clean, got)
        }
        let payload: Vec<u8> = echoed?
        assert served
        assert std.bytes.eq(payload.view_of(), b"raft-msg-1")
        // Virtual time moved (connect + one round trip), but far less than any timeout.
        assert std.sys.Clock.now() < 1_000_000_000
        assert std.sim.NetCtrl.open_socket_count() == 1
    }
}
```

Streaming client core, from `sim_stream_tests.blood` (the start of a per-peer raft stream):

```blood
let ch = open_channel(port, 0)?                       // 0 = without_default_timeout()
let (tx, rx) = grpc.Channel.client_stream(mut ch, COLLECT_PATH, grpc.CallOptions.default())?
for i in 0..n {
    if i > 0 && gap_ns > 0 { coop_sleep(gap_ns) }
    grpc.Channel.send(mut ch, tx, chunk.view_of())?
}
grpc.Channel.half_close(mut ch, tx)?
let first: Option<Vec<u8>> = grpc.Channel.recv(mut ch, rx)?   // the single reply
if grpc.Channel.recv(mut ch, rx)? is .Some(_) { fail grpc.Status.internal("two replies") }
grpc.Channel.release(mut ch, rx)
grpc.Channel.close(move ch)

// bidi: same, with bidi_stream(...) and a recv after each send
let (tx, rx) = grpc.Channel.bidi_stream(mut ch, CHAT_PATH, grpc.CallOptions.default())?
grpc.Channel.send(mut ch, tx, std.bytes.of_str("m$i").view_of())?
let .Some(ack) = grpc.Channel.recv(mut ch, rx)? else { fail grpc.Status.internal("stream ended early") }
```

A long-lived stream must use `.without_default_timeout()`, otherwise the channel's 30 s default deadline kills it. `Channel.recv` blocks the calling task, so a reader needs its own fiber or a deadline.

## Gotchas that cost time

1. **One-line manifest fields need separators.** `Workspace { members: ["pkg/*"] toolchain: "0.0.24" }` fails with `1:32: expected comma, newline or }`. Put fields on separate lines.
2. **Test titles share the namespace with functions.** `test "add"` beside `fn add` fails `duplicate_definition: spike.add is declared in …`.
3. **`blood pkg add grpc` writes nothing.** It prints "authority approval required" and the `Dep` and `Grant` lines to paste; grants go in `workspace.blood`.
4. **`dbg(...)` and `--show-output` are refused under the VM** ("host effects require native execution"). To see a value, write `assert "a=$a b=$b" == ""`. The run stops at the first failed assert, and long strings are truncated.
5. **`std.os.Fd` is linear.** `if got is .Some(fd) { break fd }` fails with `view_escapes` and `linear_not_consumed`. Use `match move got { ... }` or `let .Some(fd) = move got else { ... }`.
6. **A `?` between two `fork`s and their joins leaves a task unconsumed** (`linear value 'server' must be consumed`). Join everything first, then use `?` outside the `scope`.
7. **You can only `fail` an owning struct or enum.** `fail "text"` and `fail std.test.fail_msg(..)` give `invalid_error_type`.
8. **`Vec.swap_remove` fails `std.NotFound`**, so it needs `try` or `?` (`unhandled_failure`).
9. **`ServerConnection.handler` is private** (`sealed_field_read`).
10. **Zero-argument trailing closures are written `f(args) { => body }`**; the parameter type is `() -> ()`.
11. **`provide { std.sys.Host }` in `main` charges `.Stdio`** when you use `Stdio`: "package does not declare capability `.Stdio`".
12. **Wrapping a service is easy:** `pub layer X: std.sys.Poll needs { std.sys.Poll, ... } { fn wait(...) { ... } .. }`, listed after the base in the same `provide`. The trailing `..` forwards every other op.
13. **`std.tasks.sleep(d)` with `d <= 0` returns without yielding.** Use `std.tasks.fiber_sleep(ns)`. A loop that only calls `fiber_yield()` never lets virtual time advance.
14. **`grpc.Code` derives `Show` as `Code.DeadlineExceeded`**, not `DeadlineExceeded`.

## Not done

- No seed sweep; the tests take no `(seed: u64)` parameter.
- No 4 MiB snapshot run, no `reset_socket(fd)` run, no `serve_reactor` run under the VM.
- No multi-node mesh; all tests are one client and one server on loopback.
- TLS not touched; everything is cleartext h2c.
- The built binary `spike-live` is left in the spike directory.
- One tool run printed a kernel out-of-memory notice (the session shares a memory limit); the test output of that run was unaffected.
