#!/bin/sh
# Verifies testdata/etcd against a checkout of etcd-io/raft.
# usage: scripts/check_testdata.sh /path/to/etcd-raft-checkout
set -eu
up=${1:?usage: check_testdata.sh ETCD_RAFT_CHECKOUT}
here=$(cd "$(dirname "$0")/.." && pwd)/testdata/etcd
diff -r "$up/testdata" "$here/interaction"
diff -r "$up/quorum/testdata" "$here/quorum"
diff -r "$up/confchange/testdata" "$here/confchange"
echo "testdata/etcd matches $up"
