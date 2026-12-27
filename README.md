# Blood Pact

Blood Pact brings [etcd Raft](https://github.com/etcd-io/raft) v3.7.0 to
[Blood](https://github.com/anomalyco/blood). You can embed the Raft core in
your application or run `pactd`, a replicated key-value server, and use
`pactctl` to read and write keys.

Blood and Go nodes can share a cluster using Pact’s gRPC transport and
the same `raftpb` messages. Pact has its own client API and does not
implement etcd’s v3 API or `rafthttp`.

**Experimental and unreleased.** Blood is pre-alpha. Anyone who can reach
`pactd` can change data or cluster membership. Keep it on loopback, a
trusted network or a secure tunnel. It has no TLS or authentication.

## Try it locally

Install [Blood 0.0.24](https://github.com/anomalyco/blood/blob/v0.0.24/tools/install/install.sh).
Native builds require Clang 16 or newer. If your default compiler is older,
set `BLOOD_CC` to the path of a newer Clang executable.
From the repository root, build both programs and start one node.

```sh
export PATH="$HOME/.blood/bin:$PATH"
blood pkg fetch
mkdir -p bin
blood build pact.pactd.main -o bin/pactd
blood build pact.pactctl.main -o bin/pactctl
data=$(mktemp -d)
bin/pactd --id 1 --data-dir "$data" --initial-cluster 1=127.0.0.1:2380/127.0.0.1:2379
```

In a second terminal, run these commands from the same checkout.
Wait for `status` to show `role=leader` before writing.

```sh
export PACTCTL_ENDPOINTS=127.0.0.1:2379
bin/pactctl status
bin/pactctl put greeting hello
bin/pactctl get greeting
bin/pactctl cas greeting hi --value hello
bin/pactctl get greeting
```

The first read returns `hello`. The second returns `hi` because the previous
value matched. Press Ctrl+C in the first terminal to stop the node.

## Next steps

- [Run a three-node cluster](docs/operations.md#starting-a-new-cluster), change membership and troubleshoot failures. A single node has no redundancy.
- [Understand reads, writes and retries](docs/kv.md). Reads are linearizable by default. The server keeps up to 256 MiB of keys and values in memory.
- [Embed the node driver](docs/node.md) with the [durable store](docs/store.md), [transport](docs/net.md) and [runtime](docs/runtime.md).
- [Check compatibility](docs/compat.md), [run mixed Blood and Go clusters](docs/interop.md) or [run the tests](docs/testing.md).

There is no supported backup restore or lost-majority recovery tool.
Power failures have been tested in simulation only.

## Licence

Apache-2.0. The core and the test data derive from etcd-io/raft; see [NOTICE](NOTICE).
