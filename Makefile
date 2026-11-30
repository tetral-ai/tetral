.PHONY: build test-runner test test-affected test-full lint vulncheck integration-test run run-api run-bridge-api run-job-runner run-git-proxy run-cleanup run-event-stream run-computer-hub

build:
	go build ./...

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
	python3 scripts/check-envoy-secret-helper.py

run: run-api

run-api:
	go run ./services/api/cmd/tetral-api

run-bridge-api:
	go run ./services/bridge/cmd/bridge-api

run-job-runner:
	go run ./services/job-runner/cmd/job-runner

run-git-proxy:
	go run ./services/git-proxy/cmd/git-proxy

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
