# Provenance

Every `.txt` file under this directory is copied, unmodified, from
[etcd-io/raft](https://github.com/etcd-io/raft) at tag `v3.7.0`
(commit `b867cf13f6bc0dae21204302df97bc2355c3af55`), Apache-2.0.

| Here | Upstream |
|---|---|
| `interaction/*.txt` (28 files) | `testdata/*.txt` |
| `quorum/*.txt` (4 files) | `quorum/testdata/*.txt` |
| `confchange/*.txt` (9 files) | `confchange/testdata/*.txt` |

These files are the expected output of etcd's data-driven tests. Blood Pact
replays the same commands and must reproduce the recorded output byte for
byte. Do not edit them. To refresh, copy again from a newer upstream tag and
update this file and `NOTICE`.

`scripts/check_testdata.sh` verifies the copies against a checkout of the
upstream tag.
