#!/bin/sh
set -eu

cd "$(dirname "$0")"
googleapis_dir="${GOOGLEAPIS_PROTO_DIR:?Set GOOGLEAPIS_PROTO_DIR to the googleapis checkout containing google/api/annotations.proto}"
generator_dir="$(mktemp -d)"
trap 'rm -rf "$generator_dir"' EXIT

GOWORK=off go mod download github.com/luminyra/trans/proto
trans_proto_dir="$(GOWORK=off go list -m -f '{{.Dir}}' github.com/luminyra/trans/proto)"
GOWORK=off go build -o "$generator_dir/protoc-gen-go-trans" github.com/luminyra/trans/proto/cmd/protoc-gen-go-trans
GOWORK=off GOBIN="$generator_dir" go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
GOWORK=off GOBIN="$generator_dir" go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1
PATH="$generator_dir:$PATH" protoc -I "." -I "$googleapis_dir" -I "$trans_proto_dir" \
  --go_out=paths=source_relative:. \
  --go-grpc_out=paths=source_relative:. \
  --go-trans_out=paths=source_relative:. \
  "journal/v1/journal.proto"
