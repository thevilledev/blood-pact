#!/bin/sh
# Planted bugs for the node runtime: plants one bug at a time in
# pkg/pact/runtime/runtime.blood, runs the deterministic tests
# (`blood test pkg/pact/runtime/ -k mem: --seeds 0:2`), and reports which
# tests failed. Each bug names the test that must catch it. The file is
# restored after each bug, also when interrupted.
#
# usage: scripts/planted_runtime.sh [NAME...]
#
#   unsent       the messages of a turn are not handed to the transport
#   stale-peers  the peer table is not brought in step after a change
#   early-ack    a proposal is answered "applied" when it is appended
#   mute-stop    a stop leaves the waiting requests without an answer
#
# The exit status is 0 only if every bug run was caught by its test.
# docs/runtime.md records the last full run. Needs python3.
set -u
root=$(cd "$(dirname "$0")/.." && pwd)
PATH="$HOME/.blood/bin:$PATH"
export PATH
exec python3 - "$root" "$@" <<'PY'
import os, signal, subprocess, sys

root = sys.argv[1]
only = sys.argv[2:]
path = os.path.join(root, "pkg/pact/runtime/runtime.blood")
clean = open(path).read()

BUGS = [
    ("unsent",
     "        pact.net.Transport.send(t, move msgs)\n",
     "        let _ = msgs.len()\n",
     "mem: three nodes elect a leader and know each other's addresses"),
    ("stale-peers",
     "    if rt.node.state_machine().epoch != rt.epoch_seen { rt.sync_peers(t) }\n",
     "    let _ = rt.epoch_seen\n",
     "mem: a fourth node starts empty and catches up from the log"),
    ("early-ack",
     "            rt.stats.proposals += 1\n            .Ok(.Proposal { index, term })\n",
     "            rt.stats.proposals += 1\n            .Err(Answer.Applied { index, term, result: [] })\n",
     "mem: a leader cut off from the others answers no request as a success"),
    ("mute-stop",
     "        let a: Answer = if what is .Proposal { .. } { Answer.Unknown } else { Answer.ShuttingDown }\n        rt.reply(move reply, move a)\n",
     "        let _ = what\n        std.sync.Sink.release(move reply)\n",
     "mem: a stop answers every request: done, unknown for what was in the log, shutting down for the rest"),
]

def restore(*_):
    open(path, "w").write(clean)
    sys.exit(130)

signal.signal(signal.SIGINT, restore)
signal.signal(signal.SIGTERM, restore)

ok = True
for name, old, new, must in BUGS:
    if only and name not in only:
        continue
    if clean.count(old) != 1:
        print(f"BROKEN    {name}: the text to replace is there {clean.count(old)} times")
        ok = False
        continue
    open(path, "w").write(clean.replace(old, new))
    try:
        run = subprocess.run(["blood", "test", "pkg/pact/runtime/", "-k", "mem:", "--seeds", "0:2"],
                             cwd=root, capture_output=True, text=True)
    finally:
        open(path, "w").write(clean)
    failed, current = [], None
    for line in (run.stdout + run.stderr).splitlines():
        if line.startswith("pact.runtime."):
            current = line.split(" (depth")[0][len("pact.runtime."):]
        elif line.strip().startswith(("fail", "timeout")) and current:
            failed.append(current)
        elif line.startswith("refused") or "definition(s) refused" in line:
            failed = None
            break
    if failed is None:
        print(f"BROKEN    {name}: did not compile")
        ok = False
    elif must in failed:
        print(f"CAUGHT    {name}: {len(failed)} tests failed, among them \"{must}\"")
    else:
        print(f"MISSED    {name}: {len(failed)} tests failed, but not \"{must}\"")
        ok = False
sys.exit(0 if ok else 1)
PY
