#!/bin/sh
# Generates the code that is derived from proto/pact/v1/transport.proto (the
# transport between nodes) and proto/pact/v1/kv.proto (the client API).
#
#   scripts/gen_proto.sh          write the Blood code under pkg/pact/net/pact/v1
#                                 and pkg/pact/kv/pact/v1
#   scripts/gen_proto.sh check    fail if that code is not what the generator writes
#   scripts/gen_proto.sh go       write interop/go/transportpb/transport.pb.go
#
# The Blood code comes from Blood's own proto.gen, run by tools/protogen. The
# Go code needs protoc and protoc-gen-go on PATH (PROTOC names another protoc,
# for example "python3 -m grpc_tools.protoc"); the Go test
# TestGeneratedCodeMatchesProto notices when it is stale, so CI needs neither.
set -eu
cd "$(dirname "$0")/.."
proto=pact/v1/transport.proto
case "${1:-generate}" in
generate | check)
    blood run pact.protogen.main -- "${1:-generate}" --proto-path proto --out pkg/pact/net "$proto"
    blood run pact.protogen.main -- "${1:-generate}" --proto-path proto --out pkg/pact/kv pact/v1/kv.proto
    ;;
go)
    out=interop/go/transportpb
    tmp=$(mktemp -d)
    trap 'rm -rf "$tmp"' EXIT
    ${PROTOC:-protoc} -I proto --go_out="$tmp" --go_opt=paths=source_relative \
        --go_opt="M$proto=github.com/thevilledev/blood-pact/interop/go/transportpb" "$proto"
    mv "$tmp/pact/v1/transport.pb.go" "$out/transport.pb.go"
    echo "wrote $out/transport.pb.go"
    ;;
*)
    echo "usage: scripts/gen_proto.sh [generate|check|go]" >&2
    exit 2
    ;;
esac
