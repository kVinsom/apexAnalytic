#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [ -n "${APEX_LINUX_GO_BIN:-}" ]; then
  export PATH="$APEX_LINUX_GO_BIN:$PATH"
elif [ -x .cache/linux-go/go/bin/go ]; then
  export PATH="$PWD/.cache/linux-go/go/bin:$PATH"
fi
export GOCACHE="${GOCACHE:-/tmp/apex-go-build}"
export GOMODCACHE="$PWD/.cache/linux-mod"
export CGO_ENABLED=1
go version
go test -race -count=1 ./...
go vet ./...
