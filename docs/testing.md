# Testing and verification

The repository holds two products, Engine and the Tetral CLI, and each is
verified by its own commands:

- Engine: `make build`, `make lint`, `make test`
  and the `go test` commands below, at the repository root. Engine is four
  processes ([architecture](architecture.md)): `tetral-entry`,
  `tetral-agent-controller`, the Runtime and the Gateway, started by
  `tetral-server`.
- The CLI, `cli/`: `python3 scripts/verify-cli.py <profile> --evidence-dir <dir>`
  at the repository root, described in
  [`cli/README.md`](../cli/README.md#build-and-test).

Each product tests its side of the public protocol and releases independently.
[Before a push](#before-a-push) describes the local checks, also available to
coding agents as the `verify` skill. [CI](#ci) describes how GitHub selects
the products and when it can reuse a verified result.

## Test layers

A test sits at the lowest layer that reproduces its claim. Its layer is judged
by what it really touches, never by its directory or its name:

- Layer 1 touches nothing outside the test process.
- Layer 2 has exactly one real component of ours, real local infrastructure
  (PostgreSQL, MinIO, Docker) and stand-ins for the rest.
- Layer 3 has two or more components of one product over their deployed
  interfaces. The CLI is one component and has no layer 3.

The behaviour of a process itself (crash, kill, restart, startup
configuration) is tested only with that component running as a separate
process that the test kills for real.

## Engine's commands

| Command | What it runs | What it needs |
| --- | --- | --- |
| `make build` | Builds the four Go programs, the Gateway's bundle, the Runtime's release program, the code-mode host (through its builder) and the script host's release program into `bin/`, and installs the fake provider's packages. | Go, Bun, `rustup`, Python 3 |
| `make lint` | `make lint-go` (`go vet` and golangci-lint over the root module), `make lint-runtime` (`cargo fmt --check` and `cargo clippy --locked --all-targets -- -D warnings` in the Runtime's workspace and in the script host) and `make lint-gateway` (`bun run typecheck` in the Gateway). | golangci-lint v2.11.4 |
| `make test` | The tests that need no infrastructure, below: `make test-go` (after `make test-scripts`, the tests of `scripts/`), `make test-runtime` (after `code-mode-host` puts `bin/codex-code-mode-host` in place from its cache) and `make test-gateway`. | cargo-nextest (`./scripts/install-cargo-nextest.sh`), Python 3, and for `integration/static` Bun, npm, Buf v1.70.0 and `protoc-gen-prost` and `protoc-gen-tonic` (`./scripts/install-rust-proto-plugins.sh`) |
| `make test-db` | `go test -race` over `./internal/... ./services/... ./cmd/...`, every Go test that needs a database and the object store tests. | `TETRAL_TEST_DATABASE_URL`, `TETRAL_TEST_MINIO_ENDPOINT`, Docker, Bun |
| `make test-gateway-db` | All Gateway files named `*-postgresql.test.ts`. | `TETRAL_TEST_DATABASE_URL` |
| `make test-fakeprovider` | The fake provider's typecheck and tests. | Bun |
| `make vulncheck` | `govulncheck` over the root module. | network access |
| `make audit` | `make vulncheck`, `bun audit` of the Gateway's and the fake provider's lockfiles (`scripts/run-bun-audit.sh`), and `cargo deny --locked check` in the Runtime's workspace and in the script host, each against its own `deny.toml`. | network access, cargo-deny (`./scripts/install-cargo-deny.sh`) |
| `make integration-pr` | The Gateway's and the fake provider's packages, then `go test -race -skip 'Storm' ./integration` (every deterministic whole-system test) with a new record of what the developer client checked, then the gate of the API file over that record ([api](../api/README.md#keeping-it-true)). | a PostgreSQL, the programs of `make build`, Docker, Bun |
| `make integration-test` | The Gateway's and the fake provider's packages, then `go test -race ./integration`, the whole-system tests (including the storms) and the connection tests below, with a new record of what the developer client checked, then the gate of the API file over that record ([api](../api/README.md#keeping-it-true)). | a PostgreSQL, the programs of `make build`, Docker, Bun |
| `make test-full` | `make build`, then the Rust, Go, Gateway and fake-provider suites, then `make test-gateway-db` and `make integration-test` on the programs it built. Each Go package runs once, with the race detector for `cmd`, `internal`, `services` and the whole-system tests. | all the dependencies above |

The Go version is the one `go.mod` names, the Bun version the one each Bun
workspace's `packageManager` names, and each Rust toolchain the one its
workspace's `rust-toolchain.toml` names, which `rustup` installs at the first
`cargo` command there.

### `make test`

`make test`, `make lint` and the first batch of suites in `make test-full`
run up to two independent targets at a time. Use `TEST_JOBS=1` to run
them serially on a smaller machine. The Gateway install finishes before
any target reads its dependencies. The full run separates Rust compilation
from PostgreSQL checkpoints. The Go database, Gateway database and
whole-system suites then run in that order. `make -j2 build` can build Go
and the Gateway alongside Rust.

`make test` starts no Docker container and reads no database or object store.
The Rust tests depend on `bin/codex-code-mode-host`, built from the pinned
Codex commit on a cache miss. The four parts are:

- `go test`, after `bun install --frozen-lockfile` in `services/gateway`,
  over every package of the root module whose test program does
  not depend on `internal/storage/storagetest`, the package that gives a test
  its database, but `integration/transporttest`, which needs Docker.
  `integration/static` is one of them: it reads the Gateway's TypeScript
  parser with Bun and runs the three `buf generate` templates. The two tests left in those packages
  that need a service of their own, the MinIO tests of `internal/blob`, are
  left out by name.
- `cargo nextest run --locked` in `services/agent-runtime`.
- `cargo nextest run --locked` in `services/script-host`: the real host and
  supervisor processes, as [its README](../services/script-host/README.md#build-and-test)
  lists them.
- `bun run test` in `services/gateway`, after `bun install --frozen-lockfile`,
  excluding `*-postgresql.test.ts`. The database suite runs those files
  with `TETRAL_TEST_DATABASE_URL` set.

`integration/static` holds the rules of the repository that are checked
without running it. When one fails, the failing test is the rule's text.

### Go tests that need a database

A package whose tests depend on `internal/storage/storagetest` needs
`TETRAL_TEST_DATABASE_URL`, the URL of a PostgreSQL account that may create
databases and roles. Each test receives a private cloned database and a
runtime role of its own, never a shared writable schema
([storagetest](../internal/storage/storagetest/README.md)). The repository's
compose file gives such a PostgreSQL:

```sh
docker compose up -d --wait
export TETRAL_TEST_DATABASE_URL='postgres://postgres:postgres@127.0.0.1:7799/postgres?sslmode=disable'
go test -race -count=1 ./internal/... ./services/... ./cmd/...
```

The compose file sets `max_connections=300`, enough for six Engine stacks.
PostgreSQL reads it when it starts, and the data in the volume stays: `docker
compose up -d --wait` replaces the container of an older checkout and keeps
its volume. A container that was only restarted still has the old limit, as
has any other PostgreSQL. `scripts/chain.py run` prints the server's real
limit, and by hand it is:

```sh
docker compose exec postgres psql -U postgres -Atc 'SHOW max_connections'
```

A limit written into `postgresql.auto.conf` with `ALTER SYSTEM` does not count
here, because the command line wins. When the volume itself must go, for
example after a change of PostgreSQL's major version, `docker compose down -v`
deletes it with all its data.

A test that finds no free connection fails with `SQLSTATE 53300` (`remaining
connection slots are reserved`) and the limit it could read, or `unread`.

For disposable tests on Linux, the Go database job and the four CI
integration shards put PostgreSQL data on a bounded tmpfs. Cloning and
dropping databases then avoid contention with the compiler for disk I/O.
PostgreSQL still uses its normal WAL, checkpoints and commit settings.
To use the same storage locally, run a separate container on an unused
port. Leave the persistent Compose database in place. Stopping this
test container discards all its data.

```sh
docker run --rm -d --name tetral-test-pg -p 127.0.0.1:7800:5432 \
  --tmpfs /var/lib/postgresql:rw,size=4g -e POSTGRES_PASSWORD=postgres \
  -e POSTGRES_INITDB_ARGS='-c max_connections=300' \
  ghcr.io/tetral-ai/mirror/postgres:18-alpine
export TETRAL_TEST_DATABASE_URL='postgres://postgres:postgres@127.0.0.1:7800/postgres?sslmode=disable'
docker exec tetral-test-pg pg_isready -h 127.0.0.1 -U postgres
```

Run the suites once PostgreSQL accepts connections. This example allows up
to six concurrent Engine stacks. With spare CPU and memory, set
`max_connections=400` at initialization for up to eight. The harness budgets
50 connections per stack and also respects the CPU and Go test parallelism
limits. Each CI shard caps concurrent stacks at two with `-max-engine-stacks=2`.
Its 300-connection database leaves room for bursts during restarts.
Stop the disposable database with `docker stop tetral-test-pg` when finished.

Without the variable a test that asks for a database fails, and a few tests
of `internal/httpapi` and `services/entry/eventstream` skip. The two MinIO
tests of `internal/blob` and three tests of `internal/imagestore` need
`TETRAL_TEST_MINIO_ENDPOINT` naming a MinIO, and `TETRAL_TEST_MINIO_ACCESS_KEY`,
`TETRAL_TEST_MINIO_SECRET_KEY` and `TETRAL_TEST_MINIO_REGION` its account and
region, which the tests of `internal/blob` alone take as `tetralminio`,
`tetralminio123` and `us-east-1` when they are unset. Without the endpoint
they fail, but for one of `internal/blob`, which skips. `make test-db` runs
all of them.

### Whole-system tests

The tests of `integration/` start the built Engine on real PostgreSQL, call
the public address as a developer does and read the resulting rows.
[The integration guide](../integration/README.md) covers setup and individual
tests. Set `TETRAL_TEST_ENGINE_BIN` to the absolute path of the `bin/` directory
of `make build`. A test runs the programs in that directory, so rebuild after
changing them. Missing programs fail the check in CI.

`make integration-pr` runs the deterministic suite and its API gate locally.
CI compiles the same suite once with `-race` alongside the Engine build and
runs four shards for a PR. A tag adds two shards for the storms. Each
runner has its own PostgreSQL 18 and starts with an empty API record.
With the Engine and database ready, reproduce shard 2 with these commands.

```sh
make integration-deps
python3 scripts/integration-shards.py build
python3 scripts/integration-shards.py 2
```

The script lists top-level tests from the built suite. Names containing
`Storm` go to shards 5 and 6. All other tests go to shards 1 through 4.
It assigns the longest tests first to the shard with the lowest estimated
total time. Ties use the test name and then the shard number. Subtests stay
with their parent. [The timing estimates](../scripts/integration-weights.json)
keep the median in seconds and the outliers above twice the median. Unlisted
tests use the median. Only the compiled test list controls membership.
Each shard's `tests.json` pairs each test name with a scheduling weight in
seconds or `null` for a skip. At each level the weight is the larger of the
test's elapsed time and its children's combined weights. This includes work
that Go omits from a parent while parallel children run. If shards drift apart,
refresh the estimates from the corresponding files of a successful run.
Ignore skips, round to tenths of a second and commit the updated table
with the change.
The scheduler reads the table from the checkout, so replays use the same inputs.

After running all four shards, `python3 scripts/integration-shards.py check`
compares actual results with the suite's test list, then checks the union of
the four API records with `api/unreached`. For a tag, run all six shards
and use `python3 scripts/integration-shards.py check --release`. That check
requires the entire binary's test list, including the storms and the database
upgrade rehearsal, exactly once. Missing or duplicate results fail either
check. Only the transport probe test may skip when its separate binary
is absent. Each shard keeps its results in `.test-results/integration-shard-N/`
locally and in the matching artifact on GitHub. A failed shard keeps its log.

### Connection tests and their Docker fixture

`integration/transporttest` holds the fixture of the tests that need a
container of their own: a PostgreSQL and a MinIO with TLS, and a pinned Bun.
It needs Docker and no other setup:

```sh
go test -race -count=1 ./integration/transporttest
go test -race -count=1 -run '^TestPostgreSQLProtectedStoreConnections$' ./integration
```

- Every container and network the fixture creates carries labels that name
  the test process by its PID and start time. A fixture removes what it
  created when its test ends, and a new fixture first removes the containers
  and networks whose process no longer runs, so a killed run leaves nothing
  for the next one.
- With `TETRAL_TEST_EVIDENCE_DIR` naming a directory, a fixture whose test
  failed writes each container's log to
  `<directory>/container-logs/<test>/<image>-<container>.log` before it
  removes the container, and the log of a container left by a dead process
  to `container-logs/orphaned/` of the directory that process named.
- The Bun image is named by digest. `TestPinnedTransportImagesRunCanonicalRuntimes`
  pulls it when it is missing, checks the digest and runs `bun --version` in
  it.

The tests of `integration/transport_probe_*` drive the transport probe of the
Runtime's `crates/testkit`, which reads one JSON step a line from its standard
input and writes one JSON line of what it observed for each step. They take
the built program's path from `TETRAL_TEST_TRANSPORT_PROBE` and skip without
it.

### The Runtime's Rust workspace

Every `cargo` command of Engine runs in `services/agent-runtime` or
`services/script-host` with `--locked`, except `cargo fmt`, which has no such
flag:
`TestEngineCargoCommandsRunWithTheLockedLockfile` reads Engine's Makefile and
scripts for it, and any workflow or action added later. `make lint` runs
`cargo fmt --check` and `cargo clippy --locked --all-targets -- -D warnings`;
`make test` runs `cargo nextest run --locked`, each test in a process of its
own. cargo-nextest is the one `./scripts/install-cargo-nextest.sh` installs.
The test profiles retain debug assertions and line numbers. The Runtime
still uses optimization level 1, with level 2 for dependencies. Its testkit
uses level 0 to avoid optimizing each test executable separately.

The workspace's lints are the tables at `forbid` in each crate's
`Cargo.toml` and the lists of `clippy.toml`. `crates/testkit/tests/lints.rs`
copies the workspace, checks that the copy passes clippy, and then examines
one crate at a time, so the crates it depends on stay compilable: it writes a
probe of each forbidden item and an `allow` of each forbidden lint into that
crate alone, checks that clippy refuses each one by its lint's name, or by
`E0453` for an `allow`, and that no error comes from another crate, and checks
that the lists leave `crates/kernel` and `internal/rs-observability` alone and
accept the controls: a read from an in-memory `Cursor` in `crates/core` and
the generated gRPC clients' asynchronous `connect` in `crates/ports`.
`crates/testkit/tests/crate_graph.rs` holds each crate's dependencies on the
other crates of the workspace to the table of layers in the Runtime's README.

### Shared test vectors

A file under `testdata/` is input to the tests of more than one service;
[testdata/README.md](../testdata/README.md) names each file's writer and
readers and how a vector is rewritten.

## The CLI's tests

The CLI is one component of its own, so its tests have two layers and no
third. A layer 1 test touches nothing outside its test process; most unit
tests inside the crates of `cli/crates/` are of this kind. A layer 2 test runs
the CLI's real code on the host's real file system, mounts, Git and sandbox,
with a stand-in for everything that is not the CLI: the reference control
server of `cli/reference` in place of Engine, and the test seams for the
clock and for the operating system's answers. The tests of `cli/tests/tests/`
are layer 2 and start the real `tetral` program in processes of its own
(`cli/tests/README.md` holds their rules); a crate's test that mounts a drive
or starts a command in its own process is layer 2 as well. No test of the CLI
starts Engine or reads its code. What a process does when it crashes, is
killed or starts again is claimed only by a test that kills the real process.

Local verification, CI and CLI releases run on Linux only. macOS maintenance
is paused. The macOS code and tests remain in the tree. Do not run them
locally or allocate macOS runners.

Run each profile at the repository root on Linux:

```sh
python3 scripts/verify-cli.py <profile> --evidence-dir <directory>
```

| Profile | What it runs | Development host |
|---|---|---|
| `functional` | workspace unit and integration tests including full-ledger replay, except for the two tests below | 2 min |
| `release` | the release build and its one test, that the build holds no test seam | 1 min |
| `task-capacity` | the one test of 5,000 tasks on one stream | 4 min |
| `reference` | `go vet`, `golangci-lint run` and `go test -race` inside `cli/reference` | 20 s |

Each run ends with its result and names every case that did not run, with the
reason and where it can run. `verification.json` holds the same list as
`not_run`. A case that did not run is no pass.

Run these four profiles before pushing a CLI change. Use `full-ledger`
only for a focused replay check. It already runs in `functional`.
The command needs the
pinned Rust toolchain of `cli/rust-toolchain.toml`, Go, cargo-nextest
(`./scripts/install-cargo-nextest.sh`), bubblewrap 0.13.0 or later
(`./scripts/install-bubblewrap.sh`) and unprivileged user namespaces, and for
`reference` golangci-lint. The durations are those of a 12-core development
host with the workspace already built; a first build adds about 2 min to
`functional`.
`cargo test` inside `cli/` stays the edit loop for one test or one crate and
is not the check before a push.

The script builds the programs the tests start, lists the tests with
cargo-nextest and checks the profile's selection against the listing, then
runs each test in a process of its own. A test still running at its limit in
`cli/.config/nextest.toml`, five minutes or fifteen for the tests listed
there, is terminated and reported by name. The `drive-bulk` group runs the
two large commit cases and the thousand-file enrollment case one at a time.
On Linux, the App Server's Drive idle and transfer cases share this group
and run at low priority to avoid competing for disk flushes after the build.
Their three-second watchdog remains in force. Other tests can run alongside
the group.

Nextest starts the long ledger replay and late-ACK cases early so shorter
tests can fill the remaining slots. Each dedicated profile selects its
test target within the same Cargo workspace as `functional`. This keeps
the dependency features identical and lets Cargo reuse the test binary.
The exact test-name filters, the separate `drive-bulk` group and the time
limits apply regardless of run order.

`--evidence-dir` is required by every profile, `reference` included. The
script creates the directory, with its parents, when it is missing, and
writes there:

- `verification.json`: the profile; the revision (`GITHUB_SHA`, or `local`);
  the platform and architecture; on Linux the tests' `bwrap` and its version;
  each command with its arguments, exit code and seconds; the selected tests;
  for `reference`, `tests`, each test that `go test` reported with its
  package, result and seconds, a test still running without them;
  `success`; for a run that did not pass, `error` with its message; and
  `cleared_of_ended_runs`, `cleared` and `left`, below. It is written after
  each step, so a run that is killed leaves the steps it reached.
- `<step>.log`, the output of each command it ran: `build`, `seams`,
  `reference-server`, `digest`, `list` and `test`, as far as the profile runs
  them; for `reference`, `vet`, `lint` and `test`.
- `junit.xml`, each test's result and time, once the tests have run, also
  when they failed.
- `acceptance/`, the acceptance records of the tests of `cli/tests/tests/`.

A run replaces the files of an earlier run that have the same name and
keeps the others, an earlier run's acceptance records and a `junit.xml` it
did not reach among them, so each run gets a directory of its own.

Each run keeps what its tests create below a directory of its own in the
runs directory, `/tmp/tetral-cli-runs-<uid>` or the directory
`TETRAL_CLI_RUNS` names, and below a directory of the same name in
`/dev/shm`. The directory is short because the tests' Unix sockets live
below it. A state root's task parent, `tetral-<8 hex>` in `/tmp`, lies
outside it: the tests add each one they make to `task-parents` in the run's
directory, named by `TETRAL_TESTS_TASK_PARENTS`, and clearing the run
removes the task parents listed there, and no other. Ctrl-C or SIGTERM to
the script stops the run: the script ends
the tests, kills every process the run started, unmounts the drives they
mounted, removes the run's directories, writes `stopped by <signal>` as
`error` in `verification.json`, with `success` false, and exits 1, within
seconds.
Each command before the tests, and each of the `reference` profile, runs in
a process group of its own, which a stop ends whole, so a build's children
end with it. The `reference` profile stops its whole run at 480 s, with
`stopped by the run's limit of 480 s` as `error`.
The other profiles stop at 2,700 s (45 min) and report
`stopped by the run's limit of <seconds> s`. `--run-limit <seconds>` sets another limit for
one run. A run killed with SIGKILL leaves its files behind. The next run
clears every run that has ended, and names what it cleared in
`cleared_of_ended_runs`. Of an ended run it kills the processes of its
tests' session, unless the host has restarted since or the session's ID now
names a process started later, and the processes without a terminal whose
working directory is below the run's directories, so never a shell. A run that cannot clear something lists it in
`left` and fails. The tests create no volume or Docker network, and one container at a time
only in `tests/container_tool_user.rs`: an `ubuntu:24.04` container named
`tetral-tests-<label>-<pid>-<time>`, started with `--rm` and removed with
`docker rm --force` when its test ends, so that an App Server that runs as
root can drop its tasks to another user, which a user namespace allows only
with `newuidmap`. It needs Docker. A run killed with SIGKILL can leave that
container running; `docker rm --force` of its name ends it.

### Cases that need passwordless sudo

A few cases put files of root in the way of the CLI. Without `sudo -n` they
report `not run`. Run them in a container whose user is not root and has
passwordless sudo, never by giving your own account that right:

```sh
docker build -t tetral-cli-sudo --build-arg USER_ID="$(id -u)" - <<'EOF'
FROM ubuntu:24.04
ARG USER_ID
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates fuse3 gcc git libc6-dev libssl-dev pkg-config procps python3 sudo \
 && { getent passwd "$USER_ID" || useradd --uid "$USER_ID" tests; } \
 && echo 'ALL ALL=(ALL) NOPASSWD: ALL' > /etc/sudoers.d/tests
EOF
go_root=$(go env GOROOT) records=$(mktemp -d)
checkout=$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")
docker run --rm --user "$(id -u):$(id -g)" --device /dev/fuse \
  --cap-add SYS_ADMIN --cap-add SYS_PTRACE --security-opt seccomp=unconfined \
  --security-opt apparmor=unconfined --security-opt systempaths=unconfined \
  -e HOME="$HOME" -e PATH="$HOME/.cargo/bin:$go_root/bin:/usr/bin:/bin" \
  -e GOTOOLCHAIN=local -e TETRAL_ACCEPTANCE_DIR="$records" \
  -v "$HOME/.cargo:$HOME/.cargo" -v "$HOME/.rustup:$HOME/.rustup:ro" \
  -v "$HOME/go:$HOME/go" -v "$HOME/.cache/go-build:$HOME/.cache/go-build" \
  -v "$go_root:$go_root:ro" -v /usr/bin/bwrap:/usr/bin/bwrap:ro \
  -v "$checkout:$checkout" -v "$records:$records" -w "$PWD/cli" tetral-cli-sudo \
  cargo nextest run --locked --no-fail-fast -E 'test(=close_reports_root_owned_residuals_and_replays_the_same_loss_and_cleanup_result)
    | test(=an_unsafe_socket_directory_is_refused_and_changes_nothing)
    | test(=an_unsafe_socket_directory_stops_server_run_and_stays_as_it_is)
    | test(=each_bwrap_offer_runs_the_command_rejects_the_call_or_has_the_helper_refuse_it)'
grep -H 'Result: not run' "$records"/*.md
```

Run it at the repository root. The last command prints nothing when every case
ran. The container mounts your Cargo and Go caches, so it needs no second
download.

## Manual compatibility check

Engine tests use a simulated client. The CLI tests use their own
[reference control server](../cli/reference/README.md) over HTTP and SSE.
For an optional check of two real binaries, run `scripts/smoke-engine-cli.py`
by hand on Linux. Both products can merge and release independently of it.

It checks, in this order, and stops at the first check that fails:

1. **Strict mode.** A persistent `sandboxed` instance registered through the
   public API, with a `tetral` configured from its credential in a state
   root of its own, connects; its accepted ready declares no container
   isolation and both network modes. A command the model calls on a
   computer of that instance writes and reads back a file inside the
   working directory, and its write outside the working directory, to a
   directory the smoke has just written to itself, is refused by the
   sandbox: the tool result holds both outcomes and the outside file does
   not exist.
2. **No bubblewrap, no container switch.** The same binary in an
   `ubuntu:24.04` container, which has no `bwrap`, as a second persistent
   `sandboxed` instance started without the container switch, refuses the
   model's command with `sandbox_unavailable`: the call is settled as not
   executed, the Session shows a `computer_sandbox_error`, and the file the
   command would have made in a directory mounted from the host does not
   exist.
3. **Container mode.** A Session's ephemeral computer makes Engine open an
   instance request; the smoke plays the Computer Controller, claims it
   through the public API, and starts `tetral` with the container switch in
   an `ubuntu:24.04` container, the credentials on standard input and held
   in memory. Its accepted ready declares `container_permissive` and only
   the `direct` network mode, the model's command runs and its output comes
   back, and no `credentials.json` exists under the container's state root.
4. **An `https` Engine address without CA certificates.** The same binary
   in an `ubuntu:24.04` container, whose image holds no CA certificate,
   given a credential whose `server_url` is `https`, starts nothing: it
   exits 1 with one `io_failed` error whose message names the CA
   certificates, and does not panic.
5. **Local MCP sync** on the instance of check 1, reading
   `instance_mcp_tool_lists` after each step: a server added with
   `tetral mcp add` leaves exactly its row; a connection of an older client,
   whose ready declares `local_mcp` without `servers`, keeps the row; after
   `tetral mcp remove` the CLI's ready carries `servers: []` and the instance
   has no row. The instance is never deregistered.

Engine runs as the whole-system tests run it: a fresh database owned by a
fresh account that is neither a superuser nor `BYPASSRLS`, a home and a
block of 50 ports of its own, `tetral-server init`, `provider-key add`,
`workspace create` and `start`. Every program of `tetral-server start` is the
one `make build` built, but the Gateway, which is the Gateway's own code
bundled by `integration/fakeprovider/gateway/build.ts` with its provider
transport pointed at the fake provider of `integration/fakeprovider`
([its README](../integration/fakeprovider/README.md)), which the smoke
scripts with each model reply. No request reaches a real model provider.

It needs Linux with Docker and the image `ubuntu:24.04`, a working `bwrap`
on the host, `psql`, Bun on `PATH` with the fake provider's packages
installed (`make integration-deps` installs them), and `TETRAL_TEST_DATABASE_URL`, the
variable of [the database tests](#go-tests-that-need-a-database), naming an
account that creates databases and roles and reads past row-level security,
as a superuser does: the compose file's `postgres` account is one. Its
password goes to `psql` and to `tetral-server` only in their environment,
never on a command line, and appears in no output.

It takes the release `tetral`, built without test seams, and the CLI's
test MCP server `mcp-test-server`, a program of the `tetral-tests` package,
both built in `cli/`:

```sh
(cd cli && cargo build --locked --release -p tetral \
  && cargo build --locked -p tetral-tests --bin mcp-test-server)
python3 scripts/smoke-engine-cli.py --engine-bin "$PWD/bin" \
  --tetral "$PWD/cli/target/release/tetral" \
  --mcp-server "$PWD/cli/target/debug/mcp-test-server" \
  --evidence-dir <directory> [--port-base <port>]
```

`--port-base` is the first of the 50 ports, 9400 when left out; a block
that reaches 7700 to 7799 is refused, the whole-system tests draw theirs
from 10000 to 31999, and every port of the block must be free. The smoke
records the MCP server with one argument, the path of a scenario it writes
for `mcp-test-server` that lists one tool, `echo`. Each container gets the
binary read-only, the host's network and no AppArmor profile, as the CLI's
own container tests do, and no CA certificate: the image holds none, and
checks 2 and 3 reach Engine at its `http` address without one.

The smoke prints one line for each check it passes and, at a failure, what
it saw and what it wanted, and exits 1. It writes
`smoke-engine-cli.json` into the evidence directory after each check: each
check with its status, its seconds and the values it observed, the error,
and what the teardown could not remove; after a failure, the processes'
logs go to `logs/` beside it. API keys, connection keys, credentials and
database passwords are masked in all of it. Whether it passes, fails or is
stopped by SIGINT or SIGTERM, it ends what it started: the CLI and
the fake provider by their process IDs, Engine with `tetral-server stop`,
the containers it named `tetral-smoke-<hex>`, the database and the account
it named `tetral_smoke_<hex>`, its temporary directory
`tetral-smoke-*` in `TMPDIR`, and what the CLI on the host keeps in `/tmp`
for the state root of check 1, its task parent and a socket left behind,
which the evidence names as `cli_files_removed_from_tmp`; a thing it could
not remove fails the run and is named.

## Before a push

The checks have two speeds: the fast ones while you work, and the full gate
once, on the commit you open a pull request with. Coding agents reach both as
the `verify` skill, whose default is the fast one.

### Before a commit

The cheapest checks of what changed:

| What changed | What runs |
| --- | --- |
| a Go package | `go vet` and `golangci-lint run` over it, and `go test -race -count=1` of it, with `TETRAL_TEST_DATABASE_URL` set when its tests need a database |
| `services/agent-runtime/`, `internal/rs-observability/` | `make lint-runtime`, and `cargo nextest run --locked -p <crate>` of each changed crate |
| `services/gateway/` | `make lint-gateway`, `bun test` of each changed package, and `make test-gateway-db` when a store changed |
| `cli/`, `protocol/` | `cargo test` of the changed crate inside `cli/`, with `TETRAL_ACCEPTANCE_DIR` set |
| `scripts/` | `make test-scripts` |
| a path through several processes | the programs rebuilt, then `python3 scripts/chain.py run TestName` with the one or two tests of that path |

`python3 scripts/chain.py find WORD...` names the tests of a path
([how both work](../integration/README.md#find-a-test-and-run-it)).

### Before a pull request

**1. Engine**, when anything but the CLI changed: `make build`, `make lint`
and `make test`, and the tests that need a database of each changed package.
When `api/` changed, `make api-breaking BASE=<base>` compares the final API
file with the file of the base CI uses: the pull request's base commit
(`gh pr view <number> --json baseRefOid`), which is the tip of `main` when the
pull request was last updated and can be newer than the merge base. Before a
pull request exists, use the fetched tip of `origin/main`.

**2. The five processes**, when a change reaches one of them. Run every new
and changed whole-system test together, and in every case the shortest one,
about 3 s:

```sh
python3 scripts/chain.py run \
  TestAMessageIsAnsweredByTheModelThroughTheFourProcessesAndTheSessionRestsIdle \
  TestNewOne TestChangedOne
```

They share one `-race` process and two Engine stacks, as in a CI shard, so a
test that only passes alone or on a larger machine fails here. The run starts
`tetral-server` in a home and on ports of its own. When it ends, it ends the
processes and removes their directory. `pgrep -l '^tetral-'` then lists no
process the run started.

**3. The CLI**, when `cli/` or `protocol/` changed:
`python3 scripts/verify-cli.py <profile> --evidence-dir <dir>` with the four
profiles of [the CLI's tests](#the-clis-tests). Read the cases it lists as not
run.

**4. The record.** The `Tests` heading of the pull request names each command
that ran, with its counts and its time, and what did not run and why.

## CI

The workflows in `.github/workflows/` run the commands above on GitHub.
None calls a paid model, and none runs a failed step again; the one place
that does call paid models is
[the paid probe](../services/gateway/README.md#the-paid-probe), which no
workflow runs. A release is rehearsed with no model costs on its server through
[the free endpoint](../integration/fakeprovider/README.md#the-free-endpoint-of-a-releases-rehearsal).

- `pull-request-verification` starts on every pull request and push to
  `main`. A newer revision cancels the previous run on that pull request.
  [The selector](../scripts/ci-gate.py) reads the full Git diff, including
  both paths of a move. The CLI owns `cli/`, its `cli-*.yml` workflows,
  `scripts/verify-cli.py` and `scripts/install-bubblewrap.sh`. Both products
  use `protocol/`, `scripts/install-cargo-nextest.sh`, the selector and its
  workflow. Other paths select Engine. An empty or unavailable diff selects
  both. A PR requires the complete regular suite of each selected product.

  If the runner failed and the commit is unchanged, use **Re-run failed
  jobs** after diagnosing the failure. GitHub reruns those jobs and their
  dependants. A code fix needs a new push. The selector checks the preceding
  head of the same PR against its recorded base, tested tree and run attempt.
  It can retain a complete Engine result on a CLI-only update. When the
  CLI's regular test inputs are unchanged it verifies previous CLI reports
  against their original revision, one profile at a time. It keeps the run ID
  of each report and reopens the original evidence across successive fixes.
  The gate requires all four Linux reports with the expected platform and
  architecture, including the full-ledger case in `functional`. For CLI,
  selector or verification guide changes, the selector can retain an Engine
  result after checking the original run and every path changed since then.
  Release workflows are separate from CLI PR verification.

  For CI-only fixes, the selector also compares the definitions and GitHub
  results of the Runtime, Script Host, Gateway, fake provider and Go database
  checks. Both database shards must have passed. Changes to Engine code,
  shared protocol or shared test tools invalidate this reuse. The build,
  launcher, whole-system shards, static checks and audit run together on a
  new Engine verification. The summary links the direct source of reused
  results. If the evidence is unavailable, CI runs the checks.

  `Merge Gate` is the only required check. A selected product that fails,
  is cancelled or gets skipped without verified evidence blocks the PR.
  The gate checks evidence against the revision that produced it. Engine supplies
  a conclusion and the CLI supplies four profile reports.
  On a pull request the gate also verifies the current head,
  base and GitHub Actions check identity. It retains a verdict for 14 days.

  On `main`, the selector looks up the merged PR and its successful workflow
  run. It reuses that run only when the recorded PR, base commit, complete
  Git tree and selected products match the push. A squash can change the
  commit ID while preserving the tree. If the evidence is missing, expired
  or different, the selected suites run on the pushed commit.
- `engine-pr` verifies the Engine for PRs and releases. On a PR or push it
  checks API compatibility with the PR base or the commit before the push
  (`make api-breaking`) and runs the Go, Rust and Gateway linters. In both
  modes the Go job runs `make test-go-unraced`, including the static checks
  with Bun, Buf and the Rust generators. Packages under `internal/`,
  `services/` and `cmd/` run once with the race detector. Two `make test-db-pr`
  jobs split the live package list at `internal/runtimeapistore`, so that
  package and `internal/httpapi` run on different machines. Both have MinIO
  and Docker. The launcher runs separately with `-race -count=1` against
  the same programs as the [whole-system shards](#whole-system-tests).
  Each database job has its own PostgreSQL 18.

  Go and Gateway programs, the Runtime, the script host and the pinned
  code-mode host build in parallel. The script host tests use that same
  code-mode host. The test runner restores the source, V8 inputs and host
  manifest for the tamper checks, rebuilding on a cold cache, and compares
  the verified host with the one from the build job. The Runtime tests,
  Gateway suites with and without a database, fake provider tests and
  `make audit` have separate jobs.
  A PR runs four whole-system shards. Both `nightly-chaos` and `release`
  also run the storms. CI caches Rust dependencies, the code-mode host and
  its inputs, Bun downloads keyed by version and lockfiles, and static tools
  keyed by toolchain and version. The conclusion checks every declared job.
  A missing, failed, unexpectedly skipped or cancelled job fails the workflow.
- `cli-pr` runs the four Linux profiles in parallel on Ubuntu x86-64.
  Each job saves its own evidence. The Go reference job skips Rust setup.
  `functional` populates the dependency cache that `task-capacity` also
  reads. Dev builds omit debug symbols. The release check uses a separate
  nextest report directory. Both CLI verification and packaging use the
  runner's Ubuntu package sources only. Local installs keep the host's
  configured sources.
- To time a release before tagging, open **Actions**, select **release**
  (Engine) or **cli-release**, choose **Run workflow** and select the branch.
  Each uses its regular release build, tests and final download checks.
  Engine uses `v0.0.0-rehearsal.<run-id>`. The CLI uses its manifest version
  and reports the native Cargo cache status per platform. The summary times
  the attempt through the last checksum check. Compare like cache states
  and inspect runner waits separately. The archives expire after three days.
  Manual runs have read-only repository permissions even on a tag. They
  never create tags, publish releases or deploy.
- `cli-release` runs on a pushed tag `cli-v…`. It refuses a tag whose version
  differs from `cli/Cargo.toml`, checks `cargo deny --locked check advisories
  licenses sources`, builds Linux x86-64 and ARM64 natively with
  `cli/scripts/package.sh <target>`, verifies each archive with
  `cargo test --locked --test release_archive -- --ignored`, and publishes both
  archives, their `.sha256` files and `SHA256SUMS` as the tag's GitHub
  Release (marking prerelease tags with `--prerelease`). Each runner
  compiles the verification binary alongside packaging and runs its
  test once against the completed archive. Manual runs can save Cargo
  dependencies for later runs. Tags can restore a cache from `main` without
  writing a tag-only cache.
- `nightly-chaos` runs each night, and by hand with one seed of one's choice:
  the storms of `integration/`, whose log, seed and the SHA-256 of each
  program they ran the run keeps, and the five state machines of the Runtime's
  testkit on a seed drawn for the night, which the run's summary names with
  the cells each state machine reached, and whose reports the run keeps. The
  night's seed is held to every rule; what a run must reach is judged on the
  own seeds that each pull request runs; the
  transport probe, the protected connections, `integration/transporttest`
  and the MinIO tests of `internal/blob`; and `make vulncheck`.
- `run-selected-test` runs by hand the tests that a `-run` pattern selects in
  one package, a chosen number of times, at least one, with a chosen seed, on
  programs it builds, and fails when the pattern selects no test. Its summary
  names each test with how many of its runs passed, failed and were skipped,
  and the run keeps the log and the SHA-256 of each program.
- `release` runs on a pushed tag `v…`. It calls `engine-pr` in release mode
  to run the suites of `make test-full` and `make audit`. Each program is
  built once with the tag as `GIT_VERSION`. `make pack-release` assembles
  the production archive with `TETRAL_CLI_MINIMUM` and
  `TETRAL_CLI_RECOMMENDED` from the repository variables. Locally,
  `make release` builds the programs and calls this same packaging step.
  `scripts/check-release.sh` checks file digests, build paths,
  `tetral-server --version` and `verify-install`. Each of the six shards
  and the launcher checks the archive digest before using the extracted
  programs. The database upgrade rehearsal runs in that suite. Once every
  job passes, the publisher downloads the same archive, verifies its
  SHA-256 again and publishes it with the checksum.
- `promote` runs by hand on the environment `dev` or `prod`, each with the
  secrets `TETRAL_HOST`, `TETRAL_HOST_SSH_KEY` and `TETRAL_HOST_KNOWN_HOSTS`;
  `dev`, whose server is reachable only on the tailnet, also with either
  `TETRAL_TAILNET_AUTHKEY` (a reusable, ephemeral `tag:ci` auth key pre-signed
  with `tailscale lock sign` when Tailnet Lock is enabled, using
  `statedir: /tmp/tailscale-state`) or `TETRAL_TAILNET_OAUTH_CLIENT_ID` and
  `TETRAL_TAILNET_OAUTH_SECRET`, an OAuth client that may add nodes with the
  tag `tag:ci` only, with which the job joins the tailnet before it connects. A missing secret, a host key
  other than the pinned one, a server it cannot reach or an account that
  needs a password for `sudo` fails the job before anything changes. To
  promote, it fetches the release that a tag names, refuses it unless it has
  the SHA-256 given, checks the SHA-256 again on the server and runs the
  `deploy/promote.sh` taken from that archive
  ([bootstrap](bootstrap.md#upgrade-and-rollback)); to roll back, it runs
  `deploy/rollback.sh` of the release the server runs.

`TestEngineCargoCommandsRunWithTheLockedLockfile` reads the workflows but
`cli-*` for a `cargo` command without `--locked`.

## Diagnosis

Do not treat a rerun as erasing an earlier failure. Keep the first result,
tell a failure of the test's own apparatus from a failure of the product, and
read the failing test's message and the lines it names before running
anything again.
