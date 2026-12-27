# The durable store (M4)

`pkg/pact/store` (package `pact.store`) is the durable `Storage` for the core,
on Blood's `kv`. This file holds the section for `docs/design.md` on the store
as built, and the rows for the tables in `docs/compat.md`.

Both gates pass:

- **The cut sweep passes every edge.** 80 edges with `kv`'s defaults and 417
  with a memtable small enough to make `kv` roll its log, flush and compact;
  every edge cut before and after, 16 crash seeds each in the default run and
  64 in the slow run; no check refused or wrong. Numbers are under
  [Tests](#tests).
- **The `Storage` contract tests pass on both stores**: etcd's
  `storage_test.go` tables, on `MemoryStorage`, on the durable store, and on
  the durable store after a reopen.

No file of the core was changed.

## Section for `docs/design.md`: the durable store

### Shape: a store and a mirror

The store is two values.

- `Store` owns the `kv` database and makes every write. It is linear (it holds
  a `kv.KvDb`) and its functions need `std.sys.Fs`.
- `Mirror` implements `pact.Storage`. It holds, in memory, the hard state, the
  latest snapshot and every entry since the last compaction: what
  `MemoryStorage` holds. The `RawNode` owns it, as it owns a `MemoryStorage`.

`Store.open` returns both. Every write takes the mirror by `mut` and updates
it only after the batch is durable.

Why a mirror, and not reads from `kv`: a trait method cannot need a service
in Blood 0.0.24 (`impl method 'last_index' cannot declare 'needs'; traits are
strictly pure`), and `pact.Storage` is a trait of a package that must stay
`caps: []`. Of the two ways out the brief allowed, this is the first: no
change to the core. It is also what etcd's server does (`MemoryStorage` beside
its WAL). The second reason is that `RawNode<S>` needs a type that can be
dropped, and a store holding a `kv.KvDb` cannot be.

The mirror cannot drift: only this package can change one, the store owns
every write, and a mirror that is not the store's current one (another
directory's, one from before a restart, a stale copy) is refused with
`Error.Mismatch`.

Size: the mirror holds what `MemoryStorage` would. `Mirror.log_bytes()` is the
encoded size of the entries held; compaction is what bounds it, and
`Options.max_log_bytes` makes the bound hard (an append past it fails
`LogFull` and writes nothing). The latest snapshot is held whole, data
included.

### For the application

```blood
let (store, log) = pact.store.Store.open(dir, pact.store.Options {})?
defer pact.store.Store.close_quiet(move store)
let snap = log.snapshot()?                      // restore the state machine
let node = pact.RawNode.new(pact.Config { applied: snap.index(), .. }, move log)?

let rd = node.ready()
store.save_ready(mut node.raft.raft_log.storage, rd)?   // one synced batch
// send rd.messages, apply rd.committed_entries
node.advance()

let _ = store.create_snapshot(mut node.raft.raft_log.storage, applied, .Some(conf), .Some(data))?
store.compact(mut node.raft.raft_log.storage, applied)?
```

There is no call that writes entries without the hard state of the same
`Ready`, or the reverse.

### On disk

```
<dir>/db/      the kv database
<dir>/snap/    snap-<number, 16 hex digits>.data: the data of the latest snapshot
```

| Key | Value |
|---|---|
| `e` + index, 8 bytes big-endian | `raftpb.Entry`, wire encoding |
| `h` | `raftpb.HardState`, wire encoding |
| `s` | `raftpb.Snapshot` without its `data`, wire encoding |
| `m` | meta record, 57 bytes: `PSM1`, then big-endian: index and term of the last compacted entry, last index, snapshot file counter, one byte for the snapshot data (0 absent, 1 empty, 2 in a file), file number, file length, file CRC-32C |

Every value is the `pact.pb` encoding, which `interop/go` pins to Go's bytes;
no wire format was added or changed. A new store has no `m` key and reads as
`MemoryStorage.new()`. Blob files are off (`blob_threshold: 0`): entries are
deleted soon after they are written, and inline values are reclaimed by
`kv`'s compaction without a separate collection pass.

### One batch per call

Every write is one `kv` batch with `Durability.Stable`: one WAL frame, one
fsync, done before the call returns.

| Call | The batch |
|---|---|
| `save` (one `Ready`) | puts of the new entries; deletes of every stored entry at or past the first new index that is not overwritten; `h` if the hard state changed; and, with a snapshot, `s`, deletes of every entry the snapshot replaces, and `m`. `m` whenever the last index changes |
| `create_snapshot` | `s`, `m` |
| `compact` | deletes of the compacted entries, `m` |

`save` follows `MemoryStorage`: a snapshot is applied first
(`SnapOutOfDate` as there), then entries are appended (those already compacted
are skipped; appending at index `i` discards every entry `>= i`), then the
hard state is set.

**The held-back commit index.** When `must_sync` is false and the only change
in a `Ready` is the hard state's commit index, `save` writes nothing: the
mirror takes the new hard state and the store keeps it to add to the next
batch, to `sync`, or to `close`. This is what etcd's `MustSync` allows, and it
costs no safety: the commit index that arrives *with* entries is in the same
batch as the entries, which is the case the torn-append model
(`docs/verification-confchange.md`) needs. A new term or vote is never held
back.

**Why every batch is synced.** Because each batch is durable before the next
begins, at most one WAL frame is ever unacknowledged, and it is the last in
the file. The recovery below depends on that.

### Snapshot data files

Order: the data is written to `snap-<n+1>.data.tmp`, synced, renamed, and the
directory synced; then the batch that names file `n+1` (number, length,
CRC-32C) is committed; then file `n` is removed, best effort. Numbers only go
up, so a new file never has the name of the one in use.

A crash can therefore leave a file that no batch names, never a name without
its file. At open the file the meta record names is read and checked (missing,
short or changed: `Corrupt(SnapshotFile)`), and every other file in `snap/` is
removed. Data that is absent or empty has no file; the meta record says which,
so Go's nil and empty `data` survive a restart.

### Open and recovery

1. Create `db/` and `snap/`.
2. Open `kv`. If it refuses the directory as `Corrupt`, look at the active WAL
   once (below); if its last frame is holed, keep the cut bytes beside the log
   and truncate; open `kv` again. Anything else stays refused.
3. `kv` replays its log and cuts a torn tail itself.
4. Rebuild the mirror: `m`, `h`, `s`, the snapshot file, and a scan of the `e`
   prefix that must give exactly the entries `offset + 1 ..= last`, each
   decoding and each under its own index. Anything else is
   `Corrupt(Meta | HardState | Snapshot | SnapshotFile | Entries)`.
5. Remove snapshot files the meta record does not name.

Nothing needs manual repair after a power cut. A refused store is left as it
was, with one exception: step 2 may have cut a holed frame (kept in
`wal-<id>.log.holed-<seq>`) before a later step refused.

### Failures

- Checks come before any write. A call `MemoryStorage` answers with an error
  gets the same error (`Error.Storage(..)`). A call it panics on (an append
  that leaves a gap, a snapshot or compaction past the last index) gets
  `Error.OutOfBound`; so do entries that are not consecutive. Nothing is
  written.
- A snapshot file that cannot be written fails the call with `Error.Io`
  before anything reaches `kv`; the store stays usable.
- A failed `kv` write leaves the store `Failed`: `kv` cannot always say
  whether the frame will survive, so the store refuses every later call. The
  mirror is not changed; the application must not `advance`, and restarts
  from a fresh `open`, which finds the batch whole or not at all.

### How the open risk was settled

**The risk** (M0, spike 4): `kv` can refuse to reopen with `Error.Corrupt`
after a power cut between a WAL write and its fsync.

**Reproduced with the store's workload.** The sweep workload with 600-byte
entries and `kv`'s default settings, repair switched off: 12 of 2,576 checks
refused, none wrong. The first: power cut after edge 31, which is the WAL
write of the first `save` (three entries, the hard state and the meta record:
one frame of 2,001 bytes), crash seed 7. On disk afterwards:

```
db/CURRENT, db/LOCK, db/MANIFEST-00000001, db/MANIFEST-00000003
db/wal-00000002.log   2033 bytes
  sector 0  bytes    0..511   written (32-byte segment header, frame header, start of the body)
  sector 1  bytes  512..1023  written
  sector 2  bytes 1024..1535  all zero
  sector 3  bytes 1536..2032  written (end of the body, checksum)
manifest: wal_id 2, flushed_seq 0, next_seq 1
```

`kv` accepts a frame cut short and a frame whose last sectors are zero, and
cuts either off. A zero sector *before* written bytes it reads as damage.

**Is the fault real?** Yes. A write larger than a sector is not atomic, and
nothing orders its sectors before the fsync: the page cache, the I/O
scheduler and a drive's write cache may each put a later block on the disk
before an earlier one, and a file system may have extended the file over
blocks that never arrived. etcd's WAL has code for exactly this
(`decoder.isTornEntry` in its `wal/decoder.go`: a last record with an
all-zero 512-byte chunk is a torn write). So the store treats it as an
ordinary power cut. Only one of the simulator's 16 crash seeds (seed 7)
lands a later sector without an earlier one, which is why the spike saw it
in 1 seed of 16.

**The fix** is the brief's first choice: a step in `pact.store`'s open path,
on `kv`'s public surface (`kv.internal.manifest_load`,
`kv.internal.wal_frame_at`, the two header-length constants, `std.hash.xxh64`
and file operations). `kv`'s sector layout and frame header are restated in
`repair.blood`, about 90 lines, since those helpers are private in `kv`.
`kv` validates the whole log again after the cut, so a mistake in the restated
layout can refuse a repair but cannot make `kv` accept a bad log. The
fallback (our own WAL) was not needed.

`classify_wal` answers `Holed` only when all of this holds:

- the segment header is the one the manifest names, and whole frames follow
  each other in sequence from the start;
- after the last whole frame, every sector is either all zero or starts with
  `kv`'s sector mark, and a zero one comes before a written one;
- the tail is one frame and the last: either its header survived, checks out
  and names the next sequence, and the file ends within the frame; or part of
  the header is in a lost sector and no whole frame follows anywhere.

**Why this cannot discard an acknowledged write.** Every batch is synced
before the next is written. So when power fails, every acknowledged frame is
on disk whole, the whole-frame walk passes all of them, and what follows is
the one frame in flight. Cutting it discards nothing acknowledged.

**Shown by test.**

- The sweep: without the repair 12 checks are refused, with it none are and
  12 opens repair; and no check anywhere found an acknowledged write missing.
  One test rebuilds the state above byte for byte (`-k "sector by sector"`).
- Every way a power cut can hole the last frame: all 32 subsets of the five
  sectors of an in-flight frame, lost. With the repair every one opens, at
  the state before the frame. Without it `kv` refuses exactly the subsets
  with a lost sector before a written one.
- Deliberate damage to synced frames stays refused, with the file untouched:
  every subset of the sectors of a frame with a whole frame after it, zeroed;
  one byte changed in every sector of the log in turn, the last frame's
  included; a holed last frame with bytes after its end.
- A second power cut during the repair: every edge of every repairing open.

**The limit**, stated as a test too. The argument above assumes that a sync
which returned is durable. If a synced sector later reads back as zeros (a
drive that lies about flushes), it looks exactly like a sector a power cut
never wrote, and the store takes it for one in two cases: the zeroed sector is
inside the last frame; or zeroed sectors hold the header of every frame after
some point. No log can tell these apart at its tail without a second synced
write per batch. etcd's WAL has the same limit, and a wider one: it reads a
zeroed record length as the end of the log wherever it is. `kv` has it for
zero sectors at the very end.

### Differences from `MemoryStorage`

- Go's panics are `Error.OutOfBound` (above).
- `append` requires consecutive indices; `MemoryStorage` does not check.
- There is no `set_hard_state` on its own; the hard state travels with `save`.

### Tests

`blood test --skip-tag slow pkg/pact/store/` runs 40 tests in about 30 s in a
dev build (the sweeps are most of it). `blood test --release --tag slow
pkg/pact/store/` runs 5 more in about 2 minutes.

**The sweep.** The workload is 18 calls making every kind of write: appends,
an overwrite of a conflicting suffix, hard states alone and held back,
snapshots with data files (created, replaced, installed from a leader with
and without entries after), compactions. Power is cut before and after every
mutating file-system operation of a run from an empty disk, and after the
completed run; the simulator then decides from a seed what of the unsynced
writes survives. Each check reopens the store and requires: the state is
exactly the model's after the acknowledged calls, or that plus the call in
flight, whole (a held-back commit index counts as not yet acknowledged); the
log is contiguous, terms do not decrease, the commit index
is inside the log, the snapshot agrees with the log; no stray snapshot file;
the rest of the workload then runs and ends in the uncut run's end state. A
cut that never fires is counted, and the tests require the count to be zero
and `checks == seeds × (2 × edges + 1)`. They also require every writing call
to have been seen both whole and absent after a cut.

| Sweep | Edges | Seeds | Checks | Result |
|---|---|---|---|---|
| `kv` defaults | 80 | 16 | 2,576 | all sound; 12 needed the repair |
| same, repair off | 80 | 16 | 2,576 | 2,564 sound, 12 refused by `kv`, 0 wrong |
| tiny memtable (7 WAL rolls, 7 flushes, compaction), default run | 417 | 2 | 1,670 | all sound; 14 repairs |
| second cut during each of the 12 repairing opens | 100 | 16 | 3,200 | all sound |
| *slow:* tiny memtable | 417 | 64 | 53,440 | all sound; 76 repairs |
| *slow:* `kv` defaults | 80 | 64 | 10,304 | all sound; 70 repairs |
| *slow:* 24 random workloads, half with the tiny memtable | 4,550 | 4 | 36,496 | all sound; 192 repairs |
| *slow:* second cut anywhere after 24 first cuts, `kv` defaults | 1,050 | 4 | 8,400 | all sound |
| *slow:* second cut during the open after 98 first cuts, tiny memtable | 801 | 2 | 3,204 | all sound |
| *slow:* tears inside a sector, `kv` defaults | 80 | 64 | 10,304 | 10,302 sound, 2 refused, 0 wrong |
| *slow:* tears inside a sector, tiny memtable | 417 | 16 | 13,360 | all sound |

**Other groups.**

- `-k contract`: etcd's `storage_test.go` (Term, Entries, LastIndex,
  FirstIndex, Compact, CreateSnapshot, Append, ApplySnapshot) and the port's
  snapshot-encoding test, each on `MemoryStorage`, the durable store and the
  durable store reopened; 720 random writes on both stores with every
  `term` and `entries` answer compared after each, across reopens; the calls
  Go panics on.
- `-k fault`: EIO on each of the 57 writes, syncs and truncates of the
  workload (also with the unsynced pages dropped, as Linux does), on each of
  54 metadata operations, a short write at each of 24 writes, and a full disk
  at 87 sizes; each with and without a power loss afterwards. 646 rounds: the
  call fails, the mirror is unchanged, the store refuses further writes or
  (when nothing reached `kv`) takes the retry, and a reopen finds a sound
  state and finishes the workload.
- `-k restart`: three voters, node 1 a real `RawNode` on the store. It is
  elected, proposes, changes the configuration, snapshots and compacts,
  loses the leadership, follows, is partitioned until the leader has to send
  it a snapshot, and is elected again. Node 1 is stopped before each phase in
  turn, cleanly and by power cut, and once before every phase. Every run ends
  with the same applied commands and configuration on all nodes. Where node 1
  is a follower when stopped (6 of the 11 points) its store ends identical to
  the uninterrupted run's, entry for entry. Where it is the leader it has to
  be elected again, which costs a term and an empty entry, so only the state
  machine is compared.
- The rest (`repair:`, `wire:`, `keys:` and `store:` tests): the repair on
  built disk images; the stored bytes against `pact.pb` encodings; held-back
  hard states, foreign mirrors, `max_log_bytes`, locking, orphan and damaged
  snapshot files, databases that are not a whole store, 5 MiB entries, and
  the real file system in a temporary directory.

### Not covered

- **The crash model is the simulator's.** Sectors of 512 bytes land whole or
  not at all. With its option to tear a write *inside* a sector, which disks
  do not do and `kv` does not claim to survive, 2 of 10,304 checks were
  refused (never a wrong state). The one examined was a tear that ends
  inside the 8-byte checksum closing a frame. `kv` refuses that and the store
  leaves it refused: a frame with a nearly whole checksum is too close to a
  damaged synced frame to cut. Such a store needs the tail of its WAL removed
  by hand.
- **Seeds, not every outcome.** 16 or 64 seeds per cut do not reach every
  subset of sectors at every write. Every subset is covered for one
  five-sector frame only.
- **Second cuts** are exhaustive only for repairing opens with `kv`'s
  defaults; elsewhere every 5th or 7th first cut is taken. Cuts are not
  combined with injected I/O errors beyond a power loss after the error.
- **No real power cut.** The real file system gets a smoke test only.
- **Disks that lose synced data**: see the limit above.
- **Left behind after a crash**: `kv` keeps a cut tail as
  `wal-<id>.log.torn-<seq>` and the store as `wal-<id>.log.holed-<seq>`;
  neither is ever removed. One small file per crash.
- **Performance** was not measured. Open reads every entry since the last
  compaction into memory.

## Rows for `docs/compat.md`

"Durability, transport, runtime", replacing the first row:

| Claim | Check | State |
|---|---|---|
| The durable store keeps the `Storage` contract across power cuts: every acknowledged write is there, the write in flight is whole or absent, the store reopens without repair | cut sweep in `pkg/pact/store`: every mutating file-system edge, before and after, 16 seeds (80 edges with `kv` defaults; 417 with a tiny memtable at 2 seeds, and at 64 seeds in the `slow` run) | shown in simulation |
| A power cut that leaves a hole in the last WAL frame is recovered; a damaged synced frame is refused | `-k repair`: all 32 loss patterns of an in-flight frame; zeroed sectors and changed bytes in synced frames | shown in simulation. Limit: a synced sector that later reads as zeros at the tail of the log is taken for a torn write, as in etcd's WAL |
| `MemoryStorage` and the durable store answer every `Storage` call alike | `-k contract`: etcd's `storage_test.go` on both, and 720 random writes compared answer by answer | shown |
| I/O errors fail closed | `-k fault`: EIO, short writes and a full disk at every operation of the workload, 646 rounds | shown in simulation |
| A node restarted from the store carries on | `-k restart`: a `RawNode` stopped at 11 points of an election, proposal, conf-change, snapshot, follower and snapshot-install scenario | shown in simulation |
| Writes torn inside a 512-byte sector | `slow` sweep with the simulator's sub-sector tears | not claimed: the store never opens wrong, but 2 of 10,304 cuts needed the WAL tail removed by hand |
| Behaviour on a real disk under a real power cut | none | unproven |

"Consensus core", replacing the row on torn appends:

| Claim | Check | State |
|---|---|---|
| No split after a crash between writing entries and writing HardState | not true of etcd's rules: the application must write both in one batch (`docs/verification-confchange.md`, "Torn appends"). `pact.store` has no call that writes one without the other, and the cut sweep checks after every cut that a `Ready`'s entries, hard state and snapshot are all there or all absent | shown for `pact.store` in simulation |
