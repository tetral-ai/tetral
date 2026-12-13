.PHONY: build engine-programs code-mode-host test test-go test-runtime test-gateway test-db test-gateway-db lint lint-go lint-runtime lint-gateway vulncheck integration-test api-breaking run-agent-controller

GO_PROGRAMS := \
	tetral-server:./cmd/tetral-server \
	tetral-entry:./services/entry/cmd/tetral-entry \
	tetral-auth-policy:./services/entry/cmd/tetral-auth-policy \
	tetral-agent-controller:./services/agent-controller/cmd/tetral-agent-controller

BIN ?= bin

build: engine-programs
	cd services/agent-runtime && cargo build --locked --release --bin tetral-agent-runtime
	cp services/agent-runtime/target/release/tetral-agent-runtime $(BIN)/
	python3 services/script-host/scripts/build_codex_host.py --out $(abspath $(BIN))/codex-code-mode-host
	cd services/script-host && cargo build --locked --release --bin tetral-script-host
	cp services/script-host/target/release/tetral-script-host $(BIN)/

code-mode-host:
	python3 services/script-host/scripts/build_codex_host.py

engine-programs:
	@mkdir -p $(BIN)
	@for program in $(GO_PROGRAMS); do go build -o $(BIN)/$${program%%:*} $${program#*:} || exit 1; done
	cd services/gateway && bun install --frozen-lockfile && \
		bun build packages/gateway/src/command.ts --target bun --outfile $(abspath $(BIN))/gateway.js
	cd integration/fakeprovider && bun install --frozen-lockfile

GO_UNIT_PACKAGES = go list -test -f '{{.ImportPath}} {{join .Deps " "}}' ./... | \
	awk '$$1 ~ /\.test$$/ && $$1 !~ /\/integration\/transporttest\.test$$/ && !/\/internal\/storage\/storagetest( |$$)/ { sub(/\.test$$/, "", $$1); print $$1 }'
GO_OBJECT_STORE_TESTS = ^(TestS3BlobStoreMinIODeleteRemovesOnlyTheExactKey|TestTheS3StoreBehavesAsTheFolderStore)$$

test: test-go test-runtime test-gateway

test-go:
	cd services/gateway && bun install --frozen-lockfile
	go test -count=1 -skip '$(GO_OBJECT_STORE_TESTS)' $$($(GO_UNIT_PACKAGES))

test-runtime: code-mode-host
	cd services/agent-runtime && cargo nextest run --locked
	cd services/script-host && cargo nextest run --locked

test-gateway:
	cd services/gateway && bun install --frozen-lockfile && bun run test --path-ignore-patterns='**/*-postgresql.test.ts'

test-db:
	cd services/gateway && bun install --frozen-lockfile
	go test -race -count=1 ./internal/... ./services/... ./cmd/...

test-gateway-db:
	cd services/gateway && bun install --frozen-lockfile && \
		bun test $$(find packages -name '*-postgresql.test.ts' -not -path '*/node_modules/*')

lint: lint-go lint-runtime lint-gateway

lint-go:
	go vet ./...
	golangci-lint run ./...

lint-runtime:
	cd services/agent-runtime && cargo fmt --check && cargo clippy --locked --all-targets -- -D warnings
	cd services/script-host && cargo fmt --check && cargo clippy --locked --all-targets -- -D warnings

lint-gateway:
	cd services/gateway && bun install --frozen-lockfile && bun run typecheck

vulncheck:
	"$$(go tool -n govulncheck)" ./...

run-agent-controller:
	go run ./services/agent-controller/cmd/tetral-agent-controller

integration-test:
	cd services/gateway && bun install --frozen-lockfile
	cd integration/fakeprovider && bun install --frozen-lockfile
	@record="$$(mktemp)" && trap 'rm -f "$$record"' EXIT && \
		TETRAL_API_COVERAGE_FILE="$$record" go test -race -count=1 -timeout 40m ./integration && \
		go run ./api/unreached "$$record"

api-breaking:
	go run ./api/breaking -base-commit "$(BASE)"
