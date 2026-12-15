# script-host

The process that runs the scripts a model writes in code mode. It is two
programs:

- `codex-code-mode-host`, the code-mode host of Codex at the commit in
  `CODEX_COMMIT` with `codex.patch` applied. It runs scripts in V8 and speaks
  the gRPC service `codex.code_mode.v1.CodeModeHost` on its standard input and
  output. The repository holds no Codex source: `scripts/build_codex_host.py`
  builds the host from the pinned commit into a verified cache.
- `tetral-script-host`, the supervisor in this crate. It is the service the
  Runtime calls: it checks the caller, starts one host process per Engine
  Session, relays the Engine Session's calls to that process only, and ends
  the process when its sessions are gone.

## The process

`tetral-script-host` serves, on `TETRAL_SCRIPT_HOST_GRPC_ADDR`, the service
`codex.code_mode.v1.CodeModeHost` and `grpc.health.v1.Health`, and on
`TETRAL_SCRIPT_HOST_HTTP_ADDR` the paths `/health` (200 while the process
answers, draining or not), `/ready` (200 `ready`, 503 `draining`) and
`/metrics`. Frames up to 64 MiB pass both ways, the host's own
limit (`MAX_FRAME_BYTES`). `codex-code-mode-host` must lie beside it.

### Settings

| Setting | Default | Meaning |
| --- | --- | --- |
| `TETRAL_SCRIPT_HOST_GRPC_ADDR` | `127.0.0.1:9090` | gRPC address |
| `TETRAL_SCRIPT_HOST_HTTP_ADDR` | `127.0.0.1:9464` | `/health`, `/ready` and `/metrics` |
| `TETRAL_ROLE_PUBLIC_KEY` | required | the role key that verifies callers |
| `TETRAL_SCRIPT_HOST_IDLE_SESSION_CLOSE_MS` | 7,200,000 | a session with no request, running script or unread result for this long is closed |
| `TETRAL_SCRIPT_HOST_PEER_TIMEOUT_MS` | 120,000 | an Engine Session that sends no request for this long loses its process |
| `TETRAL_SCRIPT_HOST_DRAIN_LIMIT_MS` | 600,000 | how long a stop waits for open sessions |
| `TETRAL_SCRIPT_HOST_MAX_HOSTS` | 32 | Engine Sessions that have a process at once |
| `TETRAL_SCRIPT_HOST_MAX_HOST_SESSIONS` | 16 | code-mode sessions one Engine Session holds at once |
| `TETRAL_SCRIPT_HOST_ENGINE_HOME` | unset | a folder the supervisor must be unable to read; it refuses to start when it can |
| `TETRAL_SCRIPT_HOST_ALLOW_UNSANDBOXED_DEV` | unset | `1` lets it start without isolation where Linux isolation does not exist |

A time or a count is a positive whole number; any other value stops the
start with a configuration failure.

### Callers

Every `CodeModeHost` call needs a role token of the role `runtime`
(`authorization: Bearer …`, verified with `TETRAL_ROLE_PUBLIC_KEY`): without
one, or with one that does not verify, the call ends `UNAUTHENTICATED`; with
another role `PERMISSION_DENIED`. It also needs `tetral-session-id`, the
Engine Session it belongs to (visible ASCII, at most 256 bytes), or ends
`INVALID_ARGUMENT`. Each call is a server span, a child of the caller's
`traceparent`; the call to the host carries that span as its `traceparent`,
with the caller's `tracestate`.

`grpc.health.v1.Health/Check` answers anyone for the service `""` or
`codex.code_mode.v1.CodeModeHost`: `SERVING`, or `NOT_SERVING` while it
drains. With `tetral-session-id` it needs the runtime token too, and it counts
as a request of that Engine Session. `Watch` is `UNIMPLEMENTED`.

## States and lifecycle

### One process per Engine Session

`OpenSession` of an Engine Session with no process starts one; every later
call of that Engine Session goes to that process and to no other, so a session
or cell ID of another Engine Session ends `NOT_FOUND`. The process ends when
its last session has closed and no call of it is in flight. Each process is
reaped by the supervisor.

An `OpenSession` past either limit of the settings is refused
`RESOURCE_EXHAUSTED` before any process starts, and is taken again once a
session of that Engine Session, or the last session of another, has closed.
The Runtime tells its script what it tells it when the host cannot be
reached. The counts bound processes and sessions, not memory: each code-mode
session has its own heap limit (the Runtime's
`TETRAL_RUNTIME_CODE_MODE_MAX_HEAP_BYTES`, 256 MiB), and the memory of all
script processes together is bounded by the unit (`MemoryMax`,
`docs/bootstrap.md`).

| Event | Its sessions | Its process | Record |
| --- | --- | --- | --- |
| `CloseSession`, or the caller drops the `OpenSession` stream | that session closes | ends with its last session | none |
| No request, running script or unread result for the idle time | that session's streams end `ABORTED` | ends with its last session | `scripthost.sessions_closed`, reason `idle` |
| No request of the Engine Session for the peer timeout | all its streams end `ABORTED` | killed | `scripthost.sessions_closed`, reason `peer_timeout` |
| The process exits on its own | all its streams end with the transport error | reaped; the next `OpenSession` starts a new one | `scripthost.host_exited` (ERROR) with the Engine Session, the exit status and the sessions it held |
| Stop, sessions close within the drain limit | as above | ends with its last session | none |
| Stop, drain limit reached | all streams end `UNAVAILABLE` | killed | `scripthost.sessions_closed`, reason `drain_limit` |

A request of the Engine Session (any `CodeModeHost` call, or a `Check` that
names it) restarts its peer clock; a call on a session restarts that session's
idle clock, and a running script or a result not yet read by `Wait` keeps the
session open whatever the idle time. `Wait` and `Terminate` carry the host's
`codex-code-mode-result-buffered-for-ns`.

A stream waits for a caller that does not read only while its session and its
process live. Once its session has ended (the host accepted its
`CloseSession`, or its `OpenSession` stream ended) or its process has exited,
the stream gives its caller at most 5 s to take what is pending, then ends; at a
stop (idle, peer timeout, drain limit) it ends at once. A stream that ends
this way delivers what the caller had already been sent and then its status
(`ABORTED` once the session ended or the process exited, the stop's status
otherwise), and holds the process no longer.

The supervisor forwards a `CloseSession` it has received once and keeps the
host's answer. A caller that leaves before the answer (it cancels, or its
deadline passes) does not stop the close, and the session still ends when the
host confirms it; the status that caller sees is up to its client. A close the
host has not confirmed ends nothing.

### Stop

On SIGTERM or SIGINT the supervisor writes `scripthost.drain_started`,
answers `/ready` 503 and `Check` `NOT_SERVING`, and ends every new
`OpenSession` `UNAVAILABLE`. Open sessions keep working; the supervisor ends
its drain when the last one has closed, or at the drain limit after it has
ended them, then gives its connections at most 5 s to take their last
statuses and exits.
`tetral-server stop` gives it its drain limit and 30 s before SIGKILL.

## Isolation

On Linux the supervisor restricts itself with Landlock (ABI 3) before it
starts any thread: it may read and execute the system's shared libraries and
`codex-code-mode-host`, and read `/etc/ld.so.cache`, `/dev/null` and
`/dev/urandom`; nothing else, and it writes nowhere. It then checks that it
cannot read `TETRAL_SCRIPT_HOST_ENGINE_HOME` and refuses to start when it can.
Every host process inherits that restriction and also starts with an empty
environment, `PR_SET_NO_NEW_PRIVS`, and a seccomp filter that ends `socket`
and `socketpair` of any family but `AF_UNIX`, `ptrace`,
`process_vm_readv`, `process_vm_writev`, `perf_event_open`, `bpf` and every
x32 call with `EPERM`, and kills the process on a call of another
architecture. The host clears `PR_SET_DUMPABLE` before it starts its runtime,
so neither the supervisor nor any other process of the user can read its
memory. Elsewhere the supervisor refuses to start unless
`TETRAL_SCRIPT_HOST_ALLOW_UNSANDBOXED_DEV=1`.

## What the patch changes in the host

- `tools` is a proxy: `tools.<name>(input)` and `tools.<ns>.<name>(input)`
  call the tool under the written name, and `search(input?)` calls
  `$engine`/`search`. A `then` called by a promise resolution resolves the
  proxy to itself; any other `then` is a tool call.
- `notify`, `audio`, `generatedImage` and `ALL_TOOLS` are removed.
- `image(x)` takes one object with `type: "image"` and a string
  `attachment_ref`, and refuses anything else with a `TypeError`.
- A session runs at most 64 tool calls at once, shared by its cells; a call
  beyond them waits, unserialized, until one ends.
- A script whose heap or external memory passes the session's
  `max_heap_size_bytes` ends with `Script exceeded the heap limit of N bytes.`;
  the process and its other sessions go on. V8 lets the host see external
  memory only when it starts a collection, so the script ends at the first
  collection after it passed the limit, and what it allocated before that
  point is freed with it. Measured at a 64 MiB limit, as V8's external memory
  when the script was ended: memory grown in steps reached 96 MiB (8 MiB
  buffers), 87 MiB (repeated builtin copies) and 128 MiB (a growing resizable
  buffer); a single allocation counts whole, so one 1 GiB buffer stood at
  1 GiB, reserved and not yet written. The host process's own peak resident
  memory is a separate measure (below 512 MiB in the tests).
- The host clears `PR_SET_DUMPABLE` before anything else.

## Records and metrics

Records are those of `observability.json`: `scripthost.host_started`,
`scripthost.host_exited`, `scripthost.sessions_closed`,
`scripthost.drain_started`, the shared start records and
`workload.command_failed`. The supervisor decides one `scripthost.host_exited`
for each process that exits on its own while it holds a session, and none for
a process it ended. Repeated failures of one code within the shared limiter's
window (by default one record each 30 s) are summarized as
`diagnostic.suppressed` with their count in `suppressed.count`: a second
abnormal exit within the window is counted there, with the first exit's
fields. Metrics:
`scripthost_sessions_in_progress`, `scripthost_cells_in_progress`,
`scripthost_heap_limit_terminations_total`,
`grpc_server_request_duration_seconds` (by service, full method and status
code, until the call is answered or its stream starts), the library's
`process_rss_bytes` and the shared start metrics.

## Build and test

Run every `cargo` command inside `services/script-host`, each with `--locked`
except `cargo fmt`.

- `make build` builds the host into `bin/` through the builder and
  `tetral-script-host` in release mode beside it.
- `python3 scripts/build_codex_host.py` (from the repository root) builds or
  delivers `bin/codex-code-mode-host`; `--verify-only` checks the cache and
  `bin/` without building. The cache is `~/.cache/tetral-script-host` or
  `TETRAL_SCRIPT_HOST_CACHE_DIR`; `TETRAL_CODEX_SOURCE_DIR` names a local
  Codex clone to fetch from. Any cached file whose digest does not match stops
  the build.
- `make test` delivers the host from the cache, then runs
  `cargo nextest run --locked`. The tests run the real host and supervisor:
  `code_mode` (the patched host behind the supervisor), `auth`, `lifecycle`,
  `drain`, `sandbox`, `isolation`, `observability`, `chaos`, `build`, and the
  two tests of pure rules, `peer_clock` (the peer timeout on a paused clock)
  and `seccomp_rules` (the filter of both architectures).
- `make lint` runs `cargo fmt --check` and
  `cargo clippy --locked --all-targets -- -D warnings`.
- `internal/launcher`'s stop tests run the built programs when
  `TETRAL_TEST_ENGINE_BIN` names the `bin` folder.
