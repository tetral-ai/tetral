# Tetral AI Engine

Open-source agent control-plane: durable sessions, sandboxed agent runtime,
provider gateway. This file is the index — where things are and how to work
here. Detailed rules live in the documents and tests that own them; nothing
is restated here.

## Doc index

| Doc | What it holds |
|-----|---------------|
| `README.md` | The front page: what Tetral is, how to run it on one machine, where to go next. |
| `docs/architecture.md` | The map: the five processes, where each responsibility lives, how work reaches a Runtime, what a developer is told, what is not proven yet. Read it before the service READMEs. |
| `services/<name>/README.md` | Per-process contract: `services/entry` and `services/agent-controller` each have one for the process and one for each of their parts. `services/entry/api` also holds the boot environment, the workspace isolation model, and `/v1` surface status. |
| `internal/protocol/README.md` | The protocol package's responsibilities, decoding and encoding rules, file map and update dependencies. |
| `internal/<name>/README.md` | Shared-package contracts: process lifecycle and diagnostics (`internal/workload`), Runtime configuration and control, the computer-hub steps that span packages (`internal/hubflow`), the launcher (`internal/launcher`), TypeScript observability and database pools. |
| `integration/README.md` | The whole-system tests: how to start the five processes in a test, run the tests and add one. `integration/<name>/README.md` holds the other harnesses: the test clients (`integration/enginetest`). |
| `cli/README.md` | The Tetral CLI: its Cargo workspace, crates, state owners, dependencies, and build and test commands; each crate's own `README.md` is its orientation. |
| `protocol/README.md` | The protocol between the CLI and Engine: connections, tool execution, the MCP proxy, drive transfer and drives on a machine, with every limit, timeout and error code; its schemas and fixtures sit beside it. |
| `docs/*.md` | Cross-service guides, for example testing, authentication (`docs/authentication.md`) and reading a Session's events (`docs/session-events.md`). |
| `docs/bootstrap.md` | The operator's handbook: installing a release on a server under systemd, the reverse proxy, upgrade and rollback, backup and restore. The unit and proxy templates it installs are in `deploy/`. |
| `CONTRIBUTING.md` | The pre-PR self-check every contribution runs. |

## Service map

| Service | Role |
|---------|------|
| `cmd/tetral-server` | The launcher and the operator's commands: `init`, `migrate`, `start`, `stop`, `status`, `exec`, workspaces, API keys, provider keys, `export`, `verify-install`, `verify-restore` (`internal/launcher`). |
| `cmd/tetral-release` | Packs a built release: `MANIFEST.json`, `checksums.txt` and the archive (`internal/release`, `make release`). |
| `services/entry` | The public entry: one process and the one address clients use. Its four parts are the packages `auth`, `api`, `eventstream` and `computerhub` below. |
| `services/entry/auth` | API-key and federated bearer authentication; current workspace authority; the admission of every public request; token exchange and `/v1/api_keys`. |
| `services/entry/api` | Public REST control plane (sessions and their computers, drives, agents, vaults). |
| `services/agent-controller` | Agent Controller: the one process between the database and the Runtimes. Its four parts are the packages below. |
| `services/agent-controller/runtimeapi` | The gRPC service the Runtime and the gateway call: context loading, declaration and result settlement, attachment reads. |
| `services/agent-controller/delivery` | Finds what a Session is owed from its rows and delivers it to a Runtime: scan, decide, send, store. |
| `services/agent-controller/upkeep` | The periodic work: idle Sessions released, the computer side's clock, retention, daily drive cleanup. |
| `services/agent-controller/runtimes` | Commands to a Runtime, and the retirement of one that stopped reporting. |
| `services/agent-runtime` | The Runtime process (agent loop, tools): the Rust workspace (`Cargo.toml`, `crates/`) and the files other services read beside it. |
| `services/gateway` | The gateway: one Bun process for everything that calls out. Its two parts are the packages `provider-gateway` (model providers) and `mcp-connector` (MCP servers); `packages/gateway` is the process. |
| `services/script-host` | The script host: `tetral-script-host`, which runs one isolated Codex code-mode host per Engine Session for the Runtime, and the pinned commit, patch and builder of that host (`codex-code-mode-host`). |
| `services/entry/eventstream` | Read-only public event list and SSE. |
| `services/entry/computerhub` | The machine side: CLI connections under `/v1/client/`, instances and their connection credentials, instance requests and Session preparation reports. |

## Build and test

Engine and the CLI build, test and release independently. Changes to `cli/`
or CLI-only CI run the CLI suite. Changes to `protocol/`, shared tooling or
the gate run both suites. Other paths run Engine. The only required check,
`Merge Gate`, verifies each selected product once. A push to `main` can
reuse a passing PR verdict for the same base, Git tree and products.
Before a push, run the check of
[Before a push](docs/testing.md#before-a-push), which coding agents reach as
the `verify` skill; on GitHub, the workflows of `.github/workflows/` run
the commands again ([CI](docs/testing.md#ci)).

- Engine: `make build`, `make lint`, `make test`, and the whole-system tests
  as [integration/README.md](integration/README.md) gives them.
- The CLI: run `python3 scripts/verify-cli.py <profile> --evidence-dir <dir>`
  from the repository root; `--help` lists the profiles and `cli/README.md`
  describes them.

Local test prerequisites include Python 3 (`python3` on PATH) and `jq` for the
release command fixtures, in addition to Go (the version `go.mod` names) and
Bun (the version each Bun workspace's `packageManager` names, 1.4.5; the
commands use the `bun` on PATH without checking it), and `rustup` for the CLI
and the Runtime's Rust workspace. `make lint` needs golangci-lint v2.11.4,
`make test` cargo-nextest (`./scripts/install-cargo-nextest.sh`), and the
connection tests of `integration/` start their containers in Docker.

Go (the root module, run from the repository root; the CLI's reference control
server is a module of its own, see `cli/README.md`): `make build` / `make test` /
`make lint` / `make vulncheck`, each stack's part of the last three as
`make test-go`, `make lint-runtime` and the like, `make test-db` for the tests
that need a database, and `make integration-test` for the whole-system tests
and the gate of the API file; `make run-<workload>` boots one workload
locally. `make test` needs no Docker, PostgreSQL or MinIO: it runs the Go
packages whose tests need none of them, `integration/static` among them, the Runtime's
`cargo nextest run --locked`, the script host's (after the builder has put
`bin/codex-code-mode-host` there from its cache) and the gateway's
`bun run test` without its three database tests. A package whose
tests need a database is run with `go test` and `TETRAL_TEST_DATABASE_URL`
set to an administrative DSN; each test receives a private cloned database
and runtime role rather than a shared writable schema.

TypeScript (Bun; run inside the `services/gateway` package dirs): `bun install --frozen-lockfile`,
`bun run typecheck`, `bun run test`, `bun run build`.

Rust (the Tetral CLI, a Cargo workspace with its own toolchain; run every
`cargo` command inside `cli/`, never with `--manifest-path` from the root):
`cargo build`, `cargo test`; `cargo test` writes its acceptance records into
the directory that `TETRAL_ACCEPTANCE_DIR` names and fails without it. That
is the edit loop; a CLI change is checked with `scripts/verify-cli.py` as
above, which needs cargo-nextest (`./scripts/install-cargo-nextest.sh`), and
[the testing guide](docs/testing.md#the-clis-tests) gives its layers,
durations and stopping.

Rust (the Runtime, a Cargo workspace with its own toolchain; run every `cargo`
command inside `services/agent-runtime`, each with `--locked` except `cargo
fmt`): `cargo build --locked`, `cargo fmt --check`, `cargo clippy --locked
--all-targets -- -D warnings`, `cargo nextest run --locked` (cargo-nextest
from `./scripts/install-cargo-nextest.sh`). `make lint` runs the format and
clippy checks and `make test` the tests;
[the testing guide](docs/testing.md#the-runtimes-rust-workspace) describes
them, and `services/agent-runtime/AGENTS.md` the rules of the code.

Rust (the script host, a crate with its own toolchain and lock file; run every
`cargo` command inside `services/script-host`, each with `--locked` except
`cargo fmt`): `cargo build --locked`, `cargo fmt --check`, `cargo clippy
--locked --all-targets -- -D warnings`, `cargo nextest run --locked`. The
tests need `bin/codex-code-mode-host`, which
`python3 services/script-host/scripts/build_codex_host.py` builds or delivers
from its cache; the repository holds no Codex source.
[services/script-host/README.md](services/script-host/README.md) gives the
service, its isolation and its tests.

Repository-wide
architecture guards live in `integration/static`; when a check fails, the
failing test is the rule's authoritative text — read it.

## Contributing

Any authorship is welcome — human, AI, or both. Contributions nobody
understands are not. Before opening a PR, run the self-check in
[CONTRIBUTING.md](CONTRIBUTING.md) and paste the filled answer sheet into the
PR description — the PR template carries its headings. A PR without the sheet
gets the short review path. Coding agents reach the same procedure as a
`pr-selfcheck` skill, and the check before a push as a `verify` skill
(`.agents/skills/` for Codex, `.claude/skills/` for Claude Code); each pair
points at the same text.

- Commits: [Conventional Commits](https://www.conventionalcommits.org/),
  `<type>(<scope>): <description>`, with the types `feat`, `fix`, `test`,
  `docs`, `refactor`, `perf`, `build`, `ci` and `chore`. The scope is the
  changed component's directory name: `computer-hub` for
  `services/entry/computerhub/`, `instance` for `internal/instance/`, and `cli` for
  anything under `cli/`; a change across several components has no scope. A
  body only when the reason is not evident from the change. PR titles take
  the same form.
- PRs: the answer sheet filled; validation green; tests accompany behavior
  changes; docs move in the same PR as the behavior they describe; no secrets
  in code, logs, or responses.
