.PHONY: build release engine-programs runtime-programs code-mode-host gateway-deps test test-go test-go-unraced test-runtime test-rust test-gateway test-fakeprovider test-db test-db-pr test-gateway-db test-full lint lint-go lint-runtime lint-gateway vulncheck audit integration-deps integration-pr integration-test api-breaking run-agent-controller

GO_PROGRAMS := \
	tetral-server:./cmd/tetral-server \
	tetral-entry:./services/entry/cmd/tetral-entry \
	tetral-auth-policy:./services/entry/cmd/tetral-auth-policy \
	tetral-agent-controller:./services/agent-controller/cmd/tetral-agent-controller

BIN ?= bin
TEST_JOBS ?= 2
DIST ?= dist
GIT_VERSION ?=
CLI_MINIMUM ?=
CLI_RECOMMENDED ?=
VERSION_LDFLAGS = $(if $(GIT_VERSION),-ldflags "-X github.com/tetral-ai/tetral/internal/buildinfo.Version=$(GIT_VERSION)")
VERSION_DEFINE = $(if $(GIT_VERSION),--define TETRAL_BUILD_VERSION='"$(GIT_VERSION)"')
CARGO_HOME_DIR := $(or $(CARGO_HOME),$(HOME)/.cargo)
REMAP_RUSTFLAGS := --remap-path-prefix=$(CURDIR)=/tetral --remap-path-prefix=$(CARGO_HOME_DIR)=/cargo
REMAP_CFLAGS := -ffile-prefix-map=$(CURDIR)=/tetral -ffile-prefix-map=$(CARGO_HOME_DIR)=/cargo
REMAPPED = RUSTFLAGS="$(REMAP_RUSTFLAGS)" CFLAGS="$(REMAP_CFLAGS)" CXXFLAGS="$(REMAP_CFLAGS)"
export TETRAL_BUILD_VERSION := $(GIT_VERSION)

# Make schedules suites. Cargo schedules compilation within a suite and
# cannot use the jobserver descriptors that Make closes in non-make recipes.
runtime-programs code-mode-host test-rust lint-runtime: export MAKEFLAGS :=

build: engine-programs runtime-programs

runtime-programs:
	@mkdir -p $(BIN)
	cd services/agent-runtime && $(REMAPPED) cargo build --locked --release --bin tetral-agent-runtime
	cp services/agent-runtime/target/release/tetral-agent-runtime $(BIN)/
	python3 services/script-host/scripts/build_codex_host.py --out $(abspath $(BIN))/codex-code-mode-host
	cd services/script-host && $(REMAPPED) cargo build --locked --release --bin tetral-script-host
	cp services/script-host/target/release/tetral-script-host $(BIN)/

release:
	@test -n "$(GIT_VERSION)" || { echo "make release needs GIT_VERSION, the name of the release"; exit 1; }
	@test -z "$$(git status --porcelain)" || { echo "make release needs a clean tree: the archive is built from what is committed"; exit 1; }
	rm -rf $(DIST)/stage
	mkdir -p $(DIST)/stage/bin
	$(MAKE) build BIN=$(DIST)/stage/bin GIT_VERSION=$(GIT_VERSION)
	cp -R deploy $(DIST)/stage/deploy
	cp docs/bootstrap.md $(DIST)/stage/bootstrap.md
	go run ./cmd/tetral-release --stage $(DIST)/stage --version "$(GIT_VERSION)" --cli-minimum "$(CLI_MINIMUM)" --cli-recommended "$(CLI_RECOMMENDED)"
	$(DIST)/stage/bin/tetral-server verify-install

code-mode-host:
	python3 services/script-host/scripts/build_codex_host.py

engine-programs:
	@mkdir -p $(BIN)
	@for program in $(GO_PROGRAMS); do go build -trimpath $(VERSION_LDFLAGS) -o $(BIN)/$${program%%:*} $${program#*:} || exit 1; done
	cd services/gateway && bun install --frozen-lockfile && \
		bun build packages/gateway/src/command.ts --target bun $(VERSION_DEFINE) --define __dirname='"."' --define __filename='"gateway.js"' --outfile $(abspath $(BIN))/gateway.js
	cd integration/fakeprovider && bun install --frozen-lockfile

GO_UNIT_PACKAGES = go list -test -f '{{.ImportPath}} {{join .Deps " "}}' ./... | \
	awk '$$1 ~ /\.test$$/ && $$1 !~ /\/integration\/transporttest\.test$$/ && !/\/internal\/storage\/storagetest( |$$)/ { sub(/\.test$$/, "", $$1); print $$1 }'
GO_UNRACED_UNIT_PACKAGES = $(GO_UNIT_PACKAGES) | awk '$$1 !~ /^github\.com\/tetral-ai\/tetral\/(internal|services|cmd)\//'
GO_RACE_PACKAGES := ./internal/... ./services/... ./cmd/...
GO_OBJECT_STORE_TESTS = ^(TestS3BlobStoreMinIODeleteRemovesOnlyTheExactKey|TestTheS3StoreBehavesAsTheFolderStore)$$

test:
	$(MAKE) -j$(TEST_JOBS) test-runtime test-gateway test-go

gateway-deps:
	cd services/gateway && bun install --frozen-lockfile

test-go: gateway-deps
	go test -count=1 -skip '$(GO_OBJECT_STORE_TESTS)' $$($(GO_UNIT_PACKAGES))

test-go-unraced: gateway-deps
	go test -count=1 $$($(GO_UNRACED_UNIT_PACKAGES))

test-runtime: code-mode-host
	$(MAKE) test-rust

test-rust:
	cd services/agent-runtime && cargo nextest run --locked
	cd services/script-host && cargo nextest run --locked

test-gateway: gateway-deps
	cd services/gateway && bun run test --path-ignore-patterns='**/*-postgresql.test.ts'

test-fakeprovider: gateway-deps
	cd integration/fakeprovider && bun install --frozen-lockfile && bun run typecheck && bun run test

test-db: gateway-deps
	go test -race -count=1 $(GO_RACE_PACKAGES)

# Only the launcher needs engine-bin. Its PR job waits for the Engine build.
test-db-pr: gateway-deps
	@packages=$$(go list -f '{{if ne .ImportPath "github.com/tetral-ai/tetral/internal/launcher"}}{{.ImportPath}}{{end}}' $(GO_RACE_PACKAGES)) && \
		test -n "$$packages" && go test -race -count=1 $$packages

test-gateway-db: gateway-deps
	cd services/gateway && \
		bun test $$(find packages -name '*-postgresql.test.ts' -not -path '*/node_modules/*')

lint:
	$(MAKE) -j$(TEST_JOBS) lint-go lint-runtime lint-gateway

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

audit: vulncheck
	./scripts/run-bun-audit.sh services/gateway integration/fakeprovider
	cd services/agent-runtime && cargo deny --locked check
	cd services/script-host && cargo deny --locked check

run-agent-controller:
	go run ./services/agent-controller/cmd/tetral-agent-controller

integration-deps: gateway-deps
	cd integration/fakeprovider && bun install --frozen-lockfile

integration-pr: integration-deps
	@record="$$(mktemp)" && trap 'rm -f "$$record"' EXIT && \
		TETRAL_API_COVERAGE_FILE="$$record" go test -race -count=1 -timeout 25m -skip 'Storm' ./integration && \
		go run ./api/unreached "$$record"

integration-test: integration-deps
	@record="$$(mktemp)" && trap 'rm -f "$$record"' EXIT && \
		TETRAL_API_COVERAGE_FILE="$$record" go test -race -count=1 -timeout 40m ./integration && \
		go run ./api/unreached "$$record"

api-breaking:
	go run ./api/breaking -base-commit "$(BASE)"

# Script Host tests always look in bin/, including when BIN points elsewhere.
test-full: build $(if $(filter-out $(CURDIR)/bin,$(abspath $(BIN))),code-mode-host)
	TETRAL_TEST_ENGINE_BIN="$(abspath $(BIN))" $(MAKE) -j$(TEST_JOBS) test-rust test-gateway test-go-unraced test-fakeprovider
	TETRAL_TEST_ENGINE_BIN="$(abspath $(BIN))" $(MAKE) -j1 test-db test-gateway-db integration-test
