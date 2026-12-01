.PHONY: build engine-programs test-runner test test-affected test-full lint vulncheck integration-test run run-api run-bridge-api run-job-runner run-cleanup run-event-stream run-computer-hub

GO_PROGRAMS := \
	tetral-server:./cmd/tetral-server \
	tetral-entry:./services/entry/cmd/tetral-entry \
	tetral-auth:./services/auth/cmd/tetral-auth \
	tetral-auth-policy:./services/auth/cmd/tetral-auth-policy \
	tetral-api:./services/api/cmd/tetral-api \
	tetral-event-stream:./services/event-stream/cmd/event-stream \
	tetral-computer-hub:./services/computer-hub/cmd/tetral-computer-hub \
	tetral-bridge:./services/bridge/cmd/bridge-api \
	tetral-queue:./services/queue/cmd/tetral-queue \
	tetral-job-runner:./services/job-runner/cmd/job-runner \
	tetral-cleanup:./services/cleanup/cmd/tetral-cleanup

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

run: run-api

run-api:
	go run ./services/api/cmd/tetral-api

run-bridge-api:
	go run ./services/bridge/cmd/bridge-api

run-job-runner:
	go run ./services/job-runner/cmd/job-runner

run-cleanup:
	go run ./services/cleanup/cmd/tetral-cleanup

run-event-stream:
	go run ./services/event-stream/cmd/event-stream

run-computer-hub:
	go run ./services/computer-hub/cmd/tetral-computer-hub

run-auth:
	go run ./services/auth/cmd/tetral-auth

run-queue:
	go run ./services/queue/cmd/tetral-queue

integration-test:
	go test -race ./integration
