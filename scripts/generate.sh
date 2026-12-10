#!/bin/bash
# Regenerates synapsepb/ and api_version.go from the synapse-api submodule.
# Needs protoc 37.0, protoc-gen-go and protoc-gen-go-grpc on PATH. Install the
# plugins with Go 1.27: they format their output with the Go that built them,
# and CI checks that the result matches what is checked in.
#   go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
#   go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2
set -euo pipefail
cd "$(dirname "$0")/.."

MODULE=github.com/sciencecorp/synapse-go
OUT=synapsepb
PROTO_DIR=synapse-api

PROTOS=$(cd "${PROTO_DIR}" && find api -name '*.proto' | LC_ALL=C sort)

# The protos carry no go_package option, so every file is mapped here. They all
# share the proto package "synapse" and land in one Go package.
OPTS=()
for proto in ${PROTOS}; do
    OPTS+=("--go_opt=M${proto}=${MODULE}/${OUT};synapsepb")
    OPTS+=("--go-grpc_opt=M${proto}=${MODULE}/${OUT};synapsepb")
done

rm -rf "${OUT}" && mkdir -p "${OUT}"
protoc -I "${PROTO_DIR}" \
    --go_out=. --go_opt=module="${MODULE}" \
    --go-grpc_out=. --go-grpc_opt=module="${MODULE}" \
    "${OPTS[@]}" \
    ${PROTOS}

VERSION=$(tr -d '[:space:]' < "${PROTO_DIR}/VERSION")
cat > api_version.go <<GOEOF
// Code generated from synapse-api/VERSION by scripts/generate.sh. DO NOT EDIT.

package synapse

// APIVersion is the version of the Synapse API this module was generated from.
const APIVersion = "${VERSION}"
GOEOF
gofmt -l -w api_version.go "${OUT}" >/dev/null

echo "generated $(ls "${OUT}" | wc -l) files in ${OUT}"
