#!/usr/bin/env bash
set -euo pipefail

if [[ ! -f go.mod ]]; then
  echo "run from the repository root" >&2
  exit 2
fi

go test -race -count=1 -run '^$' -exec /bin/true ./...

go install github.com/bufbuild/buf/cmd/buf@v1.70.0

go build -o /dev/null ./internal/testinfra/cmd/tetral-test
