# Tetral AI Engine

Open-source agent control-plane: durable sessions, sandboxed agent runtime,
provider gateway. This file is the index: where things are and how to start.
The rules live in the documents and tests that own them.

## Start here

| You want to | Go to |
|---|---|
| find the test behind a symptom, a log line or a subject | `python3 scripts/chain.py find WORD...` |
| trace a failure to its owner | the `investigate` skill |
| add a model or replace one | the `add-model` skill |
| run whole-system tests as a CI shard does | `python3 scripts/chain.py run TestName[/case]...` |
| check a change before a commit, and once before a pull request | the `verify` skill, [docs/testing.md](docs/testing.md#before-a-push) |
| review a change | [REVIEW.md](REVIEW.md), the `engine-review` skill |

The skills are in `.agents/skills/`. `.claude/skills/` links to them.

## Doc index

| Doc | What it holds |
|-----|---------------|
| `README.md` | The front page: what Tetral is and how to run it on one machine. |
| `docs/architecture.md` | The map: the five processes, where each responsibility lives, how work reaches a Runtime, what a developer is told, what is not proven yet. Read it before the service READMEs. |
| `services/<name>/README.md` | The contract of each process, and of each part of `services/entry` and `services/agent-controller`. `services/entry/api` also holds the boot environment, the workspace isolation model and `/v1` surface status. |
| `internal/<name>/README.md` | The contracts of shared packages, for example process lifecycle and diagnostics (`internal/workload`), the steps that span packages (`internal/hubflow`), the launcher (`internal/launcher`) and the wire protocol's package (`internal/protocol`). |
| `integration/README.md` | The whole-system tests: the fixture, how to find, run and add a test. `integration/<name>/README.md` holds the other harnesses. |
| `cli/README.md` | The Tetral CLI: its workspace, crates, state owners and commands. Each crate has its own `README.md`. |
| `protocol/README.md` | The protocol between the CLI and Engine, with every limit, timeout and error code. |
| `docs/testing.md` | Test layers, every command and what it needs, the checks before a push, CI. |
| `docs/authentication.md`, `docs/session-events.md` | Guides across services. |
| `docs/bootstrap.md` | The operator's handbook: installation under systemd, upgrade and rollback, backup and restore. Its templates are in `deploy/`. |
| `REVIEW.md` | What a review asks of a change, by path. |
| `CONTRIBUTING.md` | What a pull request carries. |

## Service map

| Service | Role |
|---------|------|
| `cmd/tetral-server` | The launcher and the operator's commands (`internal/launcher`). |
| `cmd/tetral-release` | Packs a built release (`internal/release`, `make release`). |
| `services/entry` | The public entry: one process and the one address clients use. Its parts are the next four packages. |
| `services/entry/auth` | API-key and federated bearer authentication, workspace authority, the admission of every public request. |
| `services/entry/api` | Public REST control plane: sessions and their computers, drives, agents, vaults. |
| `services/entry/eventstream` | Read-only public event list and SSE. |
| `services/entry/computerhub` | The machine side: CLI connections under `/v1/client/`, instances, their credentials and requests. |
| `services/agent-controller` | The one process between the database and the Runtimes. Its parts are the next four packages. |
| `services/agent-controller/runtimeapi` | The gRPC service the Runtime and the gateway call: context loading, declaration and settlement of results. |
| `services/agent-controller/delivery` | Finds what a Session is owed from its rows and delivers it to a Runtime. |
| `services/agent-controller/upkeep` | The periodic work: idle release, the computer side's clock, retention, drive cleanup. |
| `services/agent-controller/runtimes` | Commands to a Runtime, and the retirement of one that stopped reporting. |
| `services/agent-runtime` | The Runtime process (agent loop, tools), a Rust workspace. Its `AGENTS.md` holds the rules of the code. |
| `services/gateway` | One Bun process for everything that calls out: `provider-gateway` (model providers) and `mcp-connector` (MCP servers). |
| `services/script-host` | Runs one isolated Codex code-mode host per Engine Session for the Runtime. |
| `cli` | The Tetral CLI, a product of its own: built, tested and released apart from Engine. |

## Commands

Run these from the repository root. [docs/testing.md](docs/testing.md#engines-commands)
gives what each runs and needs.

| | |
|---|---|
| Build Engine | `make build`. `make engine-programs` builds the Go programs and the Gateway only, never the Runtime or the script host. |
| Check Engine | `make lint`, `make test` (no Docker, no database) |
| One Go package | `go test -race -count=1 ./path`, with `TETRAL_TEST_DATABASE_URL` when its tests need a database |
| One Gateway package | `bun run typecheck` and `bun test`, in its folder |
| One Rust crate | `cargo nextest run --locked -p <crate>`, inside `services/agent-runtime` or `services/script-host` |
| The CLI | `python3 scripts/verify-cli.py <profile> --evidence-dir <dir>`; `cargo test` inside `cli/` is its edit loop |

Use the Go version of `go.mod` (`GOTOOLCHAIN=go<version>`), the Bun version of
`packageManager` and the Rust toolchain of each workspace. Run `cargo` inside
its workspace, never with `--manifest-path`.

Repository-wide architecture guards live in `integration/static`. When one
fails, the failing test is the rule's text.

## Contributing

Any authorship is welcome: human, AI, or both. Contributions nobody
understands are not. [CONTRIBUTING.md](CONTRIBUTING.md) gives the three
headings of a pull request.

- Commits and PR titles: [Conventional Commits](https://www.conventionalcommits.org/),
  `<type>(<scope>): <description>`, with the types `feat`, `fix`, `test`,
  `docs`, `refactor`, `perf`, `build`, `ci` and `chore`. The scope is the
  changed component's directory name (`computer-hub` for
  `services/entry/computerhub/`, `cli` for anything under `cli/`); a change
  across several components has no scope. A body only when the reason is not
  evident from the change.
- Tests accompany behavior changes. Docs move in the same PR as the behavior
  they describe. No secrets in code, logs, or responses.
