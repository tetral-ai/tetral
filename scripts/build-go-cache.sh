#!/usr/bin/env bash
set -euo pipefail

if [[ ! -f go.mod || ! -f deploy/dependencies.lock.json ]]; then
  echo "run from the repository root" >&2
  exit 2
fi

go test -race -count=1 -run '^$' -exec /bin/true ./...

helper_directory="$(jq -er '.envoy_gateway.secret_helper.module_directory' deploy/dependencies.lock.json)"
helper_toolchain="$(jq -er '.envoy_gateway.secret_helper.go_toolchain' deploy/dependencies.lock.json)"
(cd "$helper_directory" && GOTOOLCHAIN="$helper_toolchain" go build -mod=readonly -p 2 -o /dev/null .)

go install github.com/bufbuild/buf/cmd/buf@v1.70.0

go build -o /dev/null ./internal/testinfra/cmd/tetral-test
