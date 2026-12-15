<p align="center">
  <img src=".github/logo.svg" alt="Tetral" width="140" />
</p>

<h3 align="center">
Scaling agents for everyone
</h3>

<p align="center">
| <a href="https://tetral.ai"><b>Website</b></a> | <a href="https://github.com/tetral-ai/tetral-sdk-typescript"><b>TypeScript SDK</b></a> | <a href="#getting-started"><b>Getting Started</b></a> | <a href="AGENTS.md"><b>Contributing</b></a> | <a href="LICENSE"><b>License</b></a> |
</p>

---

## About

Tetral is an open-source platform for scaling AI agents. The agent loop runs
in Tetral's own Runtime processes — sessions are durable resources that sleep
when idle, wake on input, and keep going when a Runtime dies — behind an
Anthropic-compatible API. Cost follows active compute.

Tetral scales agents with:

- **A durable runtime**: sessions sleep and wake; settlement is durable and
  replay-safe; a Runtime that stops reporting is retired by the database and
  its sessions move to another one.
- **Computers as the execution surface**: a session's tools run on its
  computers — machines running the Tetral CLI, requested from your own
  Computer Controller or connected directly — while the agent loop stays in the
  Runtime.
- **One database**: sessions, full event history, owed work, memory,
  credentials — everything durable lives in PostgreSQL. One system to
  operate and back up, and the complete audit trail is a SQL query.

Tetral is compatible and complete:

- **Anthropic-compatible API**: sessions, agents, vaults, and
  models served under `/v1` in the upstream shape; the
  [TypeScript SDK](https://github.com/tetral-ai/tetral-sdk-typescript) is a
  maintained fork of the official Anthropic SDK, and every deviation is a
  registered compatibility case with a test.
- **Bring your own model**: request lowering, stream raising, and the model
  catalog live in one gateway package — adding a model or provider is a
  catalog-and-lowering change.
- **A full agent toolbelt**: per-session computers, drives that carry files,
  memory and skills, and MCP connectors.
- **Storage you choose**: objects go to a folder on the machine by default, or
  to one S3-compatible store (Cloudflare R2, AWS S3, MinIO, B2).

## Getting Started

Tetral runs on one machine. You need Go 1.26.12, Rust (the toolchain in
`services/agent-runtime/rust-toolchain.toml`), Bun 1.4.5, and PostgreSQL 18 —
from Docker Compose, as below, or your own.

**1. Dependencies.** Start PostgreSQL with the repository's compose file:

```bash
docker compose up -d --wait
```

It listens on `127.0.0.1:7799` (set `TETRAL_POSTGRES_PORT` to change it) with
an ordinary account `tetral`, password `tetral`, that owns the database
`tetral`. To use your own PostgreSQL instead, create an account that is neither
a superuser nor `BYPASSRLS` and give it an empty database it owns.

**2. Build** every program into `bin/`:

```bash
make build
```

**3. Bring the system up** with two commands:

```bash
./bin/tetral-server init
./bin/tetral-server start
```

`init` writes its files to `.tetral-server/` in the current directory
(`--home` chooses another), makes the keys, and applies the schema to the
compose database (`TETRAL_DATABASE_URL` in the environment names another, so
its password stays off the command line; `--database-ca` makes every
connection verify the server against a CA, for the DNS name the address gives
as its host). It creates nothing you own and can
be repeated. `start` starts every process, each with its own log in
`.tetral-server/logs/` and listening on `127.0.0.1` ports 7700–7799
(`init --port-base` moves them), and returns when all are ready; the public
API is `http://127.0.0.1:7700`. It is plain HTTP and API keys travel in each
request, so anywhere but this machine put a TLS terminator in front of it.
`./bin/tetral-server stop` ends what `start` started.

**4. Get an API key.** The public API refuses every request until a workspace
exists:

```bash
./bin/tetral-server workspace create my-team
```

prints the workspace's first API key, once; it is stored nowhere readable.
Run it again with another name for another workspace. It needs the database,
not the running system.

**5. Use it** with the key, as with Anthropic's API:

```bash
curl -s http://127.0.0.1:7700/v1/models -H "X-Api-Key: $KEY"
```

A model answers only after its provider's key is in the platform key pool:

```bash
./bin/tetral-server provider-key add openai < openai-key.txt
```

**More Runtimes.** `init` writes the first Runtime's file,
`.tetral-server/runtimes/runtime-1.json`. Copy it under another name with
another `id`, `grpc_address` and `http_address` (and `capacity`, the number of
Sessions it takes), and the next `start` starts that Runtime too.

To run it on a server, under systemd and behind a reverse proxy, with
upgrade, rollback, backup and restore, follow the
[operator's handbook](docs/bootstrap.md).

The processes speak to each other without encryption: keep them on one
machine or a private network. Stored objects go to `.tetral-server/objects/`, a folder
for one machine.

Configure client API keys or explicit OIDC federation with the
[authentication guide](docs/authentication.md); `./bin/tetral-auth-policy`
imports a federation policy ([Auth](services/entry/auth/README.md#administrative-policy-changes)).

A client that shows a Session's conversation reads its events as the
[Session events guide](docs/session-events.md) describes: the list after a
reload, the stream while connected, one copy per event ID, and the attachment
lifetime.

The [architecture](docs/architecture.md) is the map of the five processes.
Each one's contract lives in `services/<name>/README.md`; the
[service map](AGENTS.md#service-map) names their packages. The tests that
start the whole system are in [integration](integration/README.md).

## Contributing

Contributions are welcome from any authorship — human, AI, or both — as
long as you can explain them. Start with [AGENTS.md](AGENTS.md) for the
repository map and build commands, then [CONTRIBUTING.md](CONTRIBUTING.md)
for the pre-PR self-check every contribution runs.

## Contact

Questions, bug reports, and proposals go to
[GitHub Issues](https://github.com/tetral-ai/tetral/issues). If you are
building on Tetral or want to collaborate more deeply, we would like to
hear from you.

## Acknowledgment

Tetral learned from and builds with:
[OpenCode](https://github.com/sst/opencode),
[Codex](https://github.com/openai/codex),
[Effect](https://effect.website),
[Daytona](https://www.daytona.io),
[Cloudflare](https://www.cloudflare.com), and
[Anthropic](https://www.anthropic.com).

## License

[Apache-2.0](LICENSE). Commercial use is welcome; if Tetral or its design shows up
in your work, a credit is appreciated.
