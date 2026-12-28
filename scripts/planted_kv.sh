#!/bin/sh
# Planted bugs for the key-value server: plants one bug at a time in
# pkg/pact/kv, runs the nemesis sweep of the simulation seed by seed until a
# run fails (`blood test pkg/pact/kv/ --tag planted`, at most 400 seeds), and
# reports the seed that caught the bug and which checks failed. The files are
# restored after each bug, also when interrupted.
#
# usage: scripts/planted_kv.sh [NAME...]
#
#   local-read    a linearizable read is served from the node's own state,
#                 without a read index
#   double-apply  the state machine ignores the session's record: a write
#                 that is sent again is carried out again
#   early-ack     a put whose proposal is in the leader's log and has not
#                 been applied when the server's time runs out is
#                 acknowledged all the same, with the version it would get
#                 if it were applied next
#   none          no bug: the sweep must pass
#
# The exit status is 0 only if every planted bug was caught and, for `none`,
# the sweep passed. docs/kv.md records the last full run. Needs python3.
set -u
root=$(cd "$(dirname "$0")/.." && pwd)
PATH="$HOME/.blood/bin:$PATH"
export PATH
exec python3 - "$root" "$@" <<'PY'
import os, re, signal, subprocess, sys, time

root = sys.argv[1]
only = sys.argv[2:]
exchange = os.path.join(root, "pkg/pact/kv/exchange.blood")
store = os.path.join(root, "pkg/pact/kv/store.blood")
clean = {p: open(p).read() for p in (exchange, store)}

BUGS = [
    ("none", []),
    ("local-read", [
        (exchange,
         "    if local { .Ask(.LocalRead { query: q.encode() }) } else { .Ask(.Read { query: q.encode() }) }\n",
         "    let _ = local\n    .Ask(.Peek { query: q.encode() })\n"),
    ]),
    ("double-apply", [
        (store,
         "    if seq == last.0 {\n",
         "    if false && seq == last.0 {\n"),
    ]),
    ("early-ack", [
        (exchange,
         "    priv info: Info = Info {}\n}\n",
         "    priv info: Info = Info {}\n    priv guess: u64 = 0\n}\n"),
        (exchange,
         "    Proposed\n",
         "    Proposed\n    Guessed\n"),
        (exchange,
         "        .Propose(c) => e.propose(c, .Proposed),\n",
         "        .Propose(c) => {\n"
         "            if e.call is .Put { .. } {\n"
         "                e.stage = .Guessed\n"
         "                let key: Vec<u8> = match e.call {\n"
         "                    .Put { key, .. } => key.clone(),\n"
         "                    _ => [],\n"
         "                }\n"
         "                return .Ask(.Peek { query: Question.Get { key }.encode() })\n"
         "            }\n"
         "            e.propose(c, .Proposed)\n"
         "        },\n"),
        (exchange,
         "            let .Applied { result, .. } = a else { return e.refused(a) }\n",
         "            if a is .TimedOut && e.guess != 0 {\n"
         "                return .Reply(Reply { header: e.header(e.info.applied, e.info.term), body: .Put { version: e.guess } })\n"
         "            }\n"
         "            let .Applied { result, .. } = a else { return e.refused(a) }\n"),
        (exchange,
         "        .Asked => {\n",
         "        .Guessed => {\n"
         "            let .Read { result, .. } = a else { return e.refused(a) }\n"
         "            let .Some(r) = (try Reading.decode(result)).ok() else { return e.fail(.Unavailable, \"unreadable\") }\n"
         "            e.guess = match r.found {\n"
         "                .Get(.Some(p)) => p.version + 1,\n"
         "                _ => 1,\n"
         "            }\n"
         "            e.info.applied = r.index + 1\n"
         "            e.info.term = r.term\n"
         "            match first_of(e.set, e.call) {\n"
         "                .Propose(c) => e.propose(c, .Proposed),\n"
         "                _ => e.fail(.Unavailable, \"not a write\"),\n"
         "            }\n"
         "        },\n"
         "        .Asked => {\n"),
    ]),
]

def restore_all():
    for p, text in clean.items():
        open(p, "w").write(text)

def interrupted(*_):
    restore_all()
    sys.exit(130)

signal.signal(signal.SIGINT, interrupted)
signal.signal(signal.SIGTERM, interrupted)

ok = True
for name, edits in BUGS:
    if only and name not in only:
        continue
    texts = dict(clean)
    broken = False
    for path, old, new in edits:
        if texts[path].count(old) != 1:
            print(f"BROKEN    {name}: the text to replace is in {os.path.basename(path)} {texts[path].count(old)} times")
            broken = True
            break
        texts[path] = texts[path].replace(old, new)
    if broken:
        ok = False
        continue
    began = time.time()
    try:
        for p, text in texts.items():
            open(p, "w").write(text)
        run = subprocess.run(["blood", "test", "pkg/pact/kv/", "--tag", "planted", "--show-output"],
                             cwd=root, capture_output=True, text=True)
    finally:
        restore_all()
    out = run.stdout + run.stderr
    took = int(time.time() - began)
    first = re.search(r"FIRST FAILURE at seed (\d+) after (\d+) runs", out)
    line = re.search(r"^seed \d+: (checks failed: .*?; first: .*)$", out, re.M)
    passed = re.search(r"passed=1 failed=0", out) is not None
    if "refused" in out and "refused=0" not in out:
        print(f"BROKEN    {name}: did not compile")
        ok = False
    elif name == "none":
        if passed:
            print(f"PASSED    none: 400 seeds, no failure ({took}s)")
        else:
            print(f"FAILED    none: the sweep fails without a planted bug ({took}s)")
            print(out[-3000:])
            ok = False
    elif first:
        detail = line.group(1)[:400] if line else ""
        print(f"CAUGHT    {name}: at seed {first.group(1)}, run {first.group(2)} of the sweep ({took}s); {detail}")
    else:
        print(f"MISSED    {name}: 400 seeds passed ({took}s)")
        ok = False
sys.exit(0 if ok else 1)
PY
