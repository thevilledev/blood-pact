#!/bin/sh
# Generates the code that is derived from proto/pact/v1/transport.proto (the
# transport between nodes) and proto/pact/v1/kv.proto (the client API).
#
#   scripts/gen_proto.sh          write the Blood code under pkg/pact/net/pact/v1
#                                 and pkg/pact/kv/pact/v1
#   scripts/gen_proto.sh check    fail if that code is not what the generator writes
#   scripts/gen_proto.sh go       write the Go messages and grpc-go stubs under
#                                 interop/go/transportpb and interop/go/kvpb
#
# The Blood code comes from Blood's own proto.gen, run by tools/protogen. The
# Go code needs protoc, protoc-gen-go and protoc-gen-go-grpc on PATH (PROTOC
# names another protoc, for example "python3 -m grpc_tools.protoc"); the Go
# tests TestGeneratedCodeMatchesProto notice when it is stale, so CI needs
# none of them.
set -eu
cd "$(dirname "$0")/.."
proto=pact/v1/transport.proto
case "${1:-generate}" in
generate | check)
    blood run pact.protogen.main -- "${1:-generate}" --proto-path proto --out pkg/pact/net "$proto"
    blood run pact.protogen.main -- "${1:-generate}" --proto-path proto --out pkg/pact/kv pact/v1/kv.proto
    ;;
go)
    mod=github.com/thevilledev/blood-pact/interop/go
    tmp=$(mktemp -d)
    trap 'rm -rf "$tmp"' EXIT
    ${PROTOC:-protoc} -I proto --go_out="$tmp" --go_opt=paths=source_relative \
        --go-grpc_out="$tmp" --go-grpc_opt=paths=source_relative \
        --go_opt="M$proto=$mod/transportpb" --go-grpc_opt="M$proto=$mod/transportpb" "$proto"
    for f in transport.pb.go transport_grpc.pb.go; do
        mv "$tmp/pact/v1/$f" "interop/go/transportpb/$f"
        echo "wrote interop/go/transportpb/$f"
    done
    ${PROTOC:-protoc} -I proto --go_out="$tmp" --go_opt=paths=source_relative \
        --go-grpc_out="$tmp" --go-grpc_opt=paths=source_relative \
        --go_opt="Mpact/v1/kv.proto=$mod/kvpb" --go-grpc_opt="Mpact/v1/kv.proto=$mod/kvpb" pact/v1/kv.proto
    mkdir -p interop/go/kvpb
    for f in kv.pb.go kv_grpc.pb.go; do
        mv "$tmp/pact/v1/$f" "interop/go/kvpb/$f"
        echo "wrote interop/go/kvpb/$f"
    done
    ;;
*)
    echo "usage: scripts/gen_proto.sh [generate|check|go]" >&2
    exit 2
    ;;
esac
