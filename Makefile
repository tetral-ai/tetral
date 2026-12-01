.PHONY: build engine-programs test-runner test test-affected test-full lint vulncheck integration-test run-agent-controller

GO_PROGRAMS := \
	tetral-server:./cmd/tetral-server \
	tetral-entry:./services/entry/cmd/tetral-entry \
	tetral-auth-policy:./services/entry/cmd/tetral-auth-policy \
	tetral-agent-controller:./services/agent-controller/cmd/tetral-agent-controller

BIN ?= bin

build: engine-programs
	cd services/agent-runtime && cargo build --locked --release --bin tetral-agent-runtime
	cp services/agent-runtime/target/release/tetral-agent-runtime $(BIN)/

engine-programs:
	@mkdir -p $(BIN)
	@for program in $(GO_PROGRAMS); do go build -o $(BIN)/$${program%%:*} $${program#*:} || exit 1; done
	cd services/gateway && bun install --frozen-lockfile && \
		bun build packages/provider-gateway/src/command.ts --target bun --outfile $(abspath $(BIN))/provider-gateway.js && \
		bun build packages/mcp-connector/src/command.ts --target bun --outfile $(abspath $(BIN))/mcp-connector.js

TEST_RUNNER := .test-results/bin/tetral-test

test-runner:
	go build -o $(TEST_RUNNER) ./internal/testinfra/cmd/tetral-test

test: test-runner
	$(TEST_RUNNER) --profile fast

test-affected: test-runner
	$(TEST_RUNNER) --profile affected

test-full: test-runner
	$(TEST_RUNNER) --profile full

lint:
	go vet ./...
	golangci-lint run ./...
	cd services/agent-runtime && cargo fmt --check && cargo clippy --locked --all-targets -- -D warnings

vulncheck:
	"$$(go tool -n govulncheck)" ./...

run-agent-controller:
	go run ./services/agent-controller/cmd/tetral-agent-controller

integration-test:
	go test -race ./integration
