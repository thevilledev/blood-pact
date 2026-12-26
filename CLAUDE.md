# Working in this repository

Blood Pact is a port of etcd-io/raft v3.7.0 to Blood. The plan, milestones and
gates are in `README.md` and `docs/design.md`.

## Blood

Blood is a pre-alpha language you have probably not seen. Read its skill before
writing any `.blood`:

- `~/.blood/toolchains/v0.0.24/share/skill/SKILL.md`, then
  `references/language.md` and `references/traps.md` beside it.
- `blood guide list` for topic guides; `blood map --sig 'pact.*'` for
  signatures; `blood show --docs NAME` for one definition.

The workspace pins toolchain `0.0.24`. Do not bump it as a side effect.

## Commands

```sh
blood test                          # everything
blood test pkg/pact/pb/             # one package
blood test -k "majority"            # by test name
blood check && blood lint           # finish gate, once at the end
blood pkg lock                      # after changing any deps
(cd interop/go && go test ./...)    # Go harness
scripts/check_testdata.sh DIR       # vendored test data matches upstream
```

## Rules

- **Behaviour must match etcd-io/raft v3.7.0.** When porting, keep function
  names, order of operations and log/describe output identical to the Go
  source; the vendored test data records that output and is compared byte for
  byte. Cite the Go file in a doc comment when a function is a direct port.
- **Never edit `testdata/etcd/`.** If a data file fails, the port is wrong.
- `pkg/pact` and `pkg/pact/pb` stay `caps: []`: no I/O, no clock, no global
  randomness. Time is `tick()`, randomness is a seeded generator in `Config`.
- Tests live in sibling `*_tests.blood` files. Every package declares `caps`.
- Wire-format changes need a matching Go vector in `interop/go`.
