# Running a cluster

A runbook for `pactd` and `pactctl`. What the server promises and how that
was tested is in [kv.md](kv.md).

**Read this first.** There is no TLS, no authentication and no
authorisation. Anyone who can reach a node's client port can read, write and
change the membership; anyone who can reach its peer port can disturb the
cluster. By default, both ports bind to the addresses in the initial cluster list. To run nodes on
several machines, put them on a network you trust or inside a tunnel
(WireGuard, an SSH forward), and bind the ports to that. Nothing here is
released; Blood is pre-alpha.

## Building

Blood 0.0.28 on `PATH` ([installation](../README.md#try-it-locally)). From the repository
root:

```sh
blood build pact.pactd.main    -o bin/pactd
blood build pact.pactctl.main  -o bin/pactctl
blood build pact.pactload.main -o bin/pactload    # only for load tests
bin/pactd --version                               # pactd 0.1.0
```

Every member of a cluster must run the same build: the store's limits and
the format of its commands are part of the replicated state machine.

### Upgrading from Blood 0.0.25

Use fresh data directories for a new cluster. Blood changed the `kv`
table format in 0.0.26. Opening a directory containing v3 SSTables with
the v4 reader fails with `kv.Error.Corrupt`. WAL repair cannot convert
those files. There is no supported rolling upgrade or snapshot import
across this change.

Keep existing clusters on the previous build with their original data
directories until you can rebuild the data from an independent source.
Keep the matching binary with [offline backups](#backup). Never roll
one member back to an old copy in a live cluster.

## A node's settings

`pactd --help` lists them. The ones that matter:

| Flag | Meaning |
|---|---|
| `--id N` | The node's id, from 1 through 18446744073709551613. **Used once**: a node that was removed never comes back under its id, and a new node never takes an old id. |
| `--data-dir DIR` | Where the node keeps its log and state. One node per directory; a second `pactd` on the same directory is refused. |
| `--initial-cluster ID=PEER/CLIENT,...` | For the first members of a new cluster: every first member's id, the address its peers dial and the address its clients dial. The same list on every first member. |
| `--join ID=PEER,...` | For a node that is being added to a running cluster: members to answer to. |
| `--listen-peer`, `--listen-client` | Addresses to bind. Default: this node's own entry in the list, else `127.0.0.1:2380` and `127.0.0.1:2379`. |
| `--advertise-client` | The address clients are sent to for this node, if it differs from the one it binds. |
| `--cluster-id N` | A number that keeps two clusters apart: a node refuses peers and data directories of another cluster. Default 1; give every cluster its own. |
| `--tick-ms`, `--election-ticks`, `--heartbeat-ticks` | A tick is 100 ms; a follower that hears no leader for 10 to 20 ticks (drawn anew each time) stands for election; a leader sends a heartbeat every tick. The same on every member. Raise `--tick-ms` on slow or far-apart machines; an election timeout should be at least ten round trips plus a disk sync. |
| `--snapshot-every`, `--keep-entries` | A snapshot every 10,000 applied entries; 5,000 entries stay behind it for followers to catch up from without a snapshot. |
| `--request-timeout-ms` | The longest a request waits at this node (5,000). |
| `--max-connections` | Client connections served at once (128). |

Pre-vote and check-quorum are on; `--no-pre-vote` and `--no-check-quorum`
exist for tests and should not be used.

Once a data directory holds a node, `--initial-cluster` and `--join` are not
read for the membership again: the node is what its directory says. A
directory of another node or another cluster is refused (exit 3). The
addresses a node **listens** on always come from the command line, though:
restart a node with the command line it was first started with, or with
`--listen-peer` and `--listen-client`. A node that listens on another port
than the cluster has for it hears nobody, and says so:
`msg="this node listens for its peers on another port than the cluster has
for it; ..."`.

## Starting a new cluster

Three nodes; the same list on each.

```sh
C='1=10.0.0.1:2380/10.0.0.1:2379,2=10.0.0.2:2380/10.0.0.2:2379,3=10.0.0.3:2380/10.0.0.3:2379'
pactd --id 1 --data-dir /var/lib/pact --cluster-id 7 --initial-cluster "$C"   # on 10.0.0.1
pactd --id 2 --data-dir /var/lib/pact --cluster-id 7 --initial-cluster "$C"   # on 10.0.0.2
pactd --id 3 --data-dir /var/lib/pact --cluster-id 7 --initial-cluster "$C"   # on 10.0.0.3
```

On one machine, for trying it out:

```sh
C='1=127.0.0.1:2381/127.0.0.1:2391,2=127.0.0.1:2382/127.0.0.1:2392,3=127.0.0.1:2383/127.0.0.1:2393'
mkdir -p /tmp/pact
for i in 1 2 3; do bin/pactd --id $i --data-dir /tmp/pact/n$i --initial-cluster "$C" 2> /tmp/pact/n$i.log & done
export PACTCTL_ENDPOINTS=127.0.0.1:2391,127.0.0.1:2392,127.0.0.1:2393
bin/pactctl status
bin/pactctl put greeting hello && bin/pactctl get greeting
```

The cluster is ready when `pactctl status` shows one `role=leader` and the
same `leader=` on every line, and `pactctl member list` shows a client
address for every member (the leader writes them into the log in its first
second).

Under a supervisor (systemd, runit): restart on exit code 1, not on 2 or 3
(see [Exit codes](#exit-codes)); stop with SIGTERM and allow ten seconds.

## pactctl

```sh
pactctl --endpoints 10.0.0.1:2379,10.0.0.2:2379,10.0.0.3:2379 COMMAND
```

or `PACTCTL_ENDPOINTS`. Give all members: the client tries them in turn and
follows redirects to the leader. `--timeout MS` bounds the whole command
(10,000); `--json` prints one JSON object. `pactctl --help` lists the
commands.

| Exit | Meaning | For a script |
|---|---|---|
| 0 | done | |
| 1 | the answer is no: `get` found no such key, `cas` did not match | a result, not a fault |
| 2 | bad command line | fix the call |
| 3 | refused; nothing was done (invalid, too large, store full, learner not ready) | do not retry unchanged |
| 4 | no answer in time; nothing was done | retry later |
| 5 | a write whose outcome is unknown: done once, or not at all | read before writing again (`kv.md`, "What a caller can conclude") |

`status` and `snapshot` go to every endpoint and print one line each; an
endpoint that does not answer is a line that says so, and the exit code is
then 4.

## Adding a member

One at a time. Do not start the next membership change before every member
has applied the previous one (`applied=` in `pactctl status` on every line is
at or beyond the revision the change printed).

1. Choose an id that was never used and the node's two addresses.
2. Tell the cluster. The node becomes a **learner**: it receives the log and
   does not vote, so a node that never comes up cannot cost the quorum.

   ```sh
   pactctl member add 4 10.0.0.4:2380 10.0.0.4:2379
   ```

3. Start it with an empty data directory and the peer addresses of the
   members (at least the leader's, best all):

   ```sh
   pactd --id 4 --data-dir /var/lib/pact --cluster-id 7 \
         --join 1=10.0.0.1:2380,2=10.0.0.2:2380,3=10.0.0.3:2380 \
         --listen-peer 10.0.0.4:2380 --listen-client 10.0.0.4:2379
   ```

   Steps 2 and 3 can be done in either order.
4. Promote it when it has caught up. Until it has acknowledged replication
   and is within 64 entries of the leader the promotion is refused (exit 3, "learner 4 has N of M entries");
   try again.

   ```sh
   until pactctl member promote 4; do sleep 1; done
   pactctl member list
   ```

Repeat `member add` with the same id and peer address to correct a client
address. A different peer address returns `INVALID`. To correct a learner's
peer address, remove it and add it with a fresh id.

## Removing a member

1. If the member leads, move the leadership first: the leader refuses to
   remove itself.

   ```sh
   pactctl transfer-leader 2
   ```

2. Remove it.

   ```sh
   pactctl member remove 3
   ```

3. **Keep the removed node running until every remaining member has applied
   the removal.** A member that is behind may still need the removed node to
   reach a quorum of the old configuration. Write one more key and wait
   until every remaining member shows its revision as applied:

   ```sh
   pactctl put ops/removed-3 done          # prints: OK version=1 revision=12345
   pactctl status                          # every line: applied >= 12345
   ```

4. Stop the removed node (SIGTERM) and delete its data directory. Its log
   says `this node has been removed from the cluster; it serves nothing more
   and can be stopped`. A removed node does not stop by itself, and one that
   was removed while it could not hear the others does not even know: it
   keeps asking for votes, which the members ignore. Stop it.

Never go below three voters on purpose except on the way to replacing one:
two voters need both to make progress.

## Replacing a failed node

A node whose machine or disk is gone, in a cluster that still has a quorum.

1. Make sure the old process is really gone and will not come back with its
   old directory.
2. Remove the dead member (`pactctl member remove ID`). With three voters
   and one dead this leaves two, both needed, until step 4; do it at a quiet
   time and do not restart the others meanwhile.
3. Add a new node **under a new id** with an empty directory ([Adding a
   member](#adding-a-member)).
4. Promote it.

Never give a new, empty node the id of the lost one, and never bring a member
back from an old copy of its data directory: a node that has forgotten a
vote or an entry it acknowledged can make the cluster lose acknowledged
writes. The directory and the id are one thing.

If a majority of the voters is lost for good, the cluster cannot make
progress and **this release has no tool to force a new cluster from the
survivors**. What is left is the data in a surviving node's directory (see
[Backup](#backup)).

## Restarting, and rolling changes

A node restarts on its directory with the same command line as before (the
same `--id`, `--data-dir` and addresses; the member lists are not read
again). Its place in the cluster is unchanged. It reads its snapshot and
log, rejoins, and catches up from the leader. The others dial a member that
was down with a growing pause of up to five seconds, so it can take that
long before a node that returns is heard.

To restart all nodes (a new build, new flags): one at a time, followers
first, the leader last after `pactctl transfer-leader`. After each, wait
until `pactctl status` shows the node with the same `leader=` as the others
and its `applied=` near theirs. Clients ride through it: writes are retried
under their sessions and are still exactly-once.

Stopping a node: SIGTERM or SIGINT. It stops accepting connections, answers
the requests it has in hand (up to five seconds), closes its store and exits
0. A second signal during that time is logged and changes nothing.

## Unclean shutdown

SIGKILL, a crash, a power cut, a full disk at the wrong moment.

- **Just start the node again.** The store recovers by itself: whatever the
  node had acknowledged to its peers was synced before it was acknowledged,
  and a write that was cut off in the middle is detected and dropped.
- Clients that were waiting for an answer from the node get none. A write is
  retried by the client library under its session and is carried out exactly
  once; a caller with its own client sees an unknown outcome (`kv.md`).
- If the node led, the others elect a new leader after an election timeout
  (1 to 2 seconds with the defaults). Requests in that window fail or wait.
- If all nodes went down together, start them all; the cluster is back when
  two of three are up.
- If the node exits again with **code 3**, its store did not open or failed:
  the directory is damaged, unreadable, on a failed disk, or belongs to
  another node. **Do not restart it in a loop.** Read the last log lines;
  if the disk is at fault, treat the node as lost ([Replacing a failed
  node](#replacing-a-failed-node)).

This was tested with real processes by `scripts/kill_test.sh` (SIGKILL of
single nodes and of all at once, under load) and, for power cuts, in
simulation; `kv.md` has the numbers and says what SIGKILL does not show.

## Backup

What exists:

- `pactctl snapshot` has every member named in `--endpoints` write a
  snapshot of its state now, into its own data directory, and prints the
  index. It shortens the log that a restart replays; it is **not** a file
  you can carry away.
- A **copy of a stopped member's data directory** is a full backup of the
  cluster's data as of the moment the member stopped. Stop a follower with
  SIGTERM, copy the directory, start it again. (Copying a running node's
  directory is not supported.)

What a restore would need, and what is missing: a tool that reads the latest
snapshot and log from such a copy and writes a **new** data directory for a
**new** cluster (new cluster id, one first member, the member table
rewritten), from which the cluster is then grown by adding members, as
`etcdutl snapshot restore` does. **That tool does not exist in this
release.** Without it, a copy can only be started as the member it was, in
the cluster it was in, which is right in exactly one case: every member's
directory is lost and every member is restored from its own copy. The
cluster then continues from the oldest state a majority holds, and writes
acknowledged after that are gone.

Never restore a single member of a living cluster from a copy (see
[Replacing a failed node](#replacing-a-failed-node)).

Snapshots are built in memory: a node needs room for its state twice while
it takes or installs one (the store is limited to 256 MiB of keys and
values for that reason).

## Logs

One line per event on stderr, `key=value` (logfmt), UTC time first:

```
ts=2026-12-27T08:19:05.342588345Z level=info node=1 msg="signal: stopping" signal=SIGTERM
```

`level` is `debug`, `info`, `warn` or `error`; `--log-level` sets the lowest
written. Lines with `src=raft` are the consensus core's own (the same text
etcd's raft library logs).

| `msg` | Level | Meaning |
|---|---|---|
| `serving` | info | the node is up: version, cluster, ports, how often it has started (`boots`), where its log stands |
| `raft state` | info | role, leader or term changed. Many of these mean elections: look at the network and the disk |
| `members` | info | the configuration this node has applied changed |
| `client address recorded` | info | the leader wrote a member's client address into the log |
| `the leader is not in this node's member table yet; ...` | info | this node is behind and follows a leader that was added after the point it has applied; it answers the leader at the address the leader gave and is catching up |
| `the leader is a member this node has no address for; ...` | warn | as above, but the leader gave no address: see [A member that does not know its leader](#a-member-that-does-not-know-its-leader) |
| `this node has been removed from the cluster; ...` | warn | stop it ([Removing a member](#removing-a-member)) |
| `this node listens for its peers on another port than the cluster has for it; ...` | warn | it was started without the addresses it had before; restart it with them |
| `signal: stopping`, `stopping: no new connections, ...`, `stopped: the store is closed` | info | an orderly stop, in this order; exit 0 follows |
| `failed: the node stopped by itself` | error | the store failed under the node (`phase`, `cause`); exit 3 follows |
| `cannot start: ...` | error | why the node did not start; exit 1, 2 or 3 follows |

## Exit codes

| Code | Meaning | Restart? |
|---|---|---|
| 0 | stopped on SIGTERM or SIGINT | as you wish |
| 1 | could not start, or stopped, for a reason that may pass: an address in use, signals that could not be watched | yes |
| 2 | bad command line or settings; a data directory that holds no node and neither `--initial-cluster` nor `--join` | no: fix the call |
| 3 | the store failed or did not open, or the data directory belongs to another node or cluster, or is held by another process | **no: look first** |

## What to watch

`pactctl status` (or `--json status` for all fields) on every member:

| Field | Watch for |
|---|---|
| `role`, `leader` | exactly one leader, the same `leader` everywhere. A member with `leader=0` hears nobody. |
| `term` | grows with every election. Steady growth means a flapping network, an overloaded disk or ticks that are too short. |
| `applied`, `commit`, `last` | on a follower, `applied` far below the leader's is lag. In JSON, the leader's `progress` shows each member's `matched` index and whether it is `active`. |
| `voters`, `learners` | what you believe the membership is, on every member. A learner left unpromoted protects nothing. |
| `removed` (JSON) | a removed node that is still running. |
| `boots` | starts of this node on its directory: unexpected growth is a crash loop. |
| `bytes` | against the 256 MiB limit: beyond it writes are refused (`STORE_FULL`, exit 3 in `pactctl`). |
| `sessions` | against 10,000: beyond it the least recently used session is evicted, and a client that comes back to an evicted session gets an unknown outcome for a write in flight. |
| `connections` | against `--max-connections`. |
| `pending` (JSON) | requests waiting at the node; a number that stays high is overload. |
| `ticks_skipped` (JSON) | the node's loop fell behind its clock (a stall: disk, CPU, a suspended machine). |
| `snapshot`, `installs` (JSON) | `installs` counts snapshots this node received from a leader because it was too far behind for the log. |
| `digest` (`status --digest`) | members with the same `applied` must show the same digest. A difference is corruption or a bug: stop writing and keep the directories. |

And from outside: the process exit code, `level=warn` and `level=error` lines,
free disk space, and a write-and-read probe through `pactctl` with a short
`--timeout`.

## A member that does not know its leader

A member that was down or cut off while a new member was added does not have
the new member in its table. If the new member is the leader when the old
one returns, the leader says where it listens and the old member answers it
there (`msg="the leader is not in this node's member table yet; ..."`),
catches up and learns the address the ordinary way. Nothing to do.

The `warn` form of the line means the leader gave no address, which a
current build always does. If you see it and the member stays behind
(`applied` not moving), move the leadership to a member the stuck one knows:

```sh
pactctl transfer-leader ID
```

## Mixed clusters

`interop/go/cmd/gopactd` is a Go node built on the unmodified etcd-io/raft
that takes `pactd`'s command line and can be a member of a `pactd` cluster.
It exists to test that the two implementations interoperate
([interop.md](interop.md)). **A mixed cluster is for testing, not for
running**: the Go node ignores `--max-connections`, keeps its own log format
(a data directory belongs to the program that made it, so a node changes
implementation by being removed and added again, never by a restart on the
other program), and is exposed to malformed peer messages where `pactd` is
not.

## Limits

| | |
|---|---|
| Key, value | 4,096 bytes, 1 MiB |
| Store | 256 MiB of keys and values. Snapshots include 32 extra bytes per key and are held in memory. The KV transport accepts up to 3 GiB |
| Sessions | 10,000 |
| Range answer | 1,000 pairs, 2 MiB; page with `--from` the `next` key |
| Members | up to 12 (the runtime's `max_members`); tested with 3 to 5 |
| Membership changes | one at a time; an id is used once |
| Client connections | 128 per member by default, one request at a time on each |
| Security | none: trusted network or tunnel only |
| Recovery from a lost majority, restore from backup | not implemented |
| Platforms | built and tested on Linux x86-64 |
