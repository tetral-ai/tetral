# internal/launcher

`tetral-server` (`cmd/tetral-server`) and everything it does: the home folder,
the schema, the keys, the accounts it makes, and starting and stopping the
processes. It does not supervise: a process that dies stays dead until the
next `start`. On a server, systemd supervises instead and runs each process
through `exec` (`deploy/systemd`, `docs/bootstrap.md`).

`init`, `migrate`, `start` and `stop` each hold the lock file `run/lock`
(`flock`) while they work; a second one of them on the same home is refused
at once and changes nothing. `tetral-server --version` prints the version the
build was stamped with (`dev` when it was not), and so does every other
program of the release.

## Home

`--home` (default `.tetral-server` in the current directory):

| Path | Written by | Holds |
| --- | --- | --- |
| `settings.json` | `init` | `database_url`, `database_ca_path`, `port_base`; a later `init` with other values is refused |
| `secrets/` | `init`, once each | the keys below, mode 0600; never rewritten |
| `runtimes/<id>.json` | `init` writes `runtime-1.json` when it makes the folder; a person adds more | `id`, `grpc_address`, `http_address`, `capacity` |
| `logs/<name>.log` | `start`; `init` and `migrate` write `init.log` | each process's records, appended |
| `run/<name>.pid` | `start` | PID, program name and stop grace in milliseconds of each started process |
| `objects/` | the services | the folder object store, unused when `start`'s environment names an S3 store |
| `data/` | the API | its data directory |

`init`, `migrate`, `start` and `exec` each make whichever of `logs/`, `run/`,
`objects/` and `data/` is missing, owner-only (0700), before they write into
the home. A home put back from a backup holds only `settings.json`,
`runtimes/`, `secrets/` and, with the folder store, `objects/`. It needs no
`init`, which would write a new key in place of a missing one, and its first
`migrate` makes the rest.

A Runtime file's `id` may not be a service's name or hold a slash or a space,
and two files may not name the same Runtime. A field this version does not
read, in a Runtime file or in `settings.json`, does not stop a start, so a home
that a later version wrote still starts under this one; `start` prints one
warning line for each such field of a Runtime file, and the fields this version
needs are still required. A home with no Runtime file starts
every service and no Runtime.

## Keys

| File | Reader |
| --- | --- |
| `role.key` | `start`, which signs each process's role token from it and passes the token as `TETRAL_ROLE_TOKEN`; no token is written to a file; the script host gets none |
| `role.pub` | every process (`TETRAL_ROLE_PUBLIC_KEY`), to verify a caller's role token |
| `binding.key` | Agent Controller and the gateway (`TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY`) |
| `vault.key` | the public entry, the gateway (`ENGINE_VAULT_KEY`) and `provider-key add`, which encrypts with it |
| `page-token.key` | the public entry (`TETRAL_ENTRY_PAGE_TOKEN_KEY`) |

Each key reaches its processes in their environment only, never on a command
line. The script host runs scripts that models write, so it gets no key, no
role token and no database address: of the home's values only
`TETRAL_ROLE_PUBLIC_KEY`, and the home's path as
`TETRAL_SCRIPT_HOST_ENGINE_HOME` so that it can check at start that it cannot
read the home. It runs in the system's temporary folder, not in the home. A repeated `init` keeps every key, so tokens, principals and stored
secrets stay valid.

## Commands

- `init` makes the folders, settings and keys, then applies the schema with
  the settings' account. It takes the database address from
  `TETRAL_DATABASE_URL` (the compose file's database when unset), never from
  an argument, since the address holds the password and writes the migration's records to `logs/init.log`.
  With `--database-ca PATH`, every connection, its own and each process's
  (`TETRAL_DATABASE_TLS_CA_PATH` and `TETRAL_DATABASE_TLS_SERVER_NAME`),
  verifies the server against that CA for the address's host name; an
  address whose host is an IP address or a socket is refused.
  It starts no container and makes no workspace, key or agent. An `init`
  interrupted after its files and before the schema commits leaves the schema
  absent; running it again finishes it.
- `start` refuses while a recorded process still runs. A process gets its
  addresses and keys from the home and, of `start`'s own environment, only
  `PATH`, `HOME`, `TMPDIR`, `LANG`, the four settings of its log
  `TETRAL_LOG_LEVEL`, `TETRAL_LOG_MAX_RECORD_BYTES`,
  `TETRAL_LOG_SUMMARY_INTERVAL_MS` and `TETRAL_LOG_BURST`,
  `OTEL_EXPORTER_OTLP_ENDPOINT`, `TETRAL_TRACE_SAMPLE_RATIO` and
  `TETRAL_DEPLOYMENT_ENVIRONMENT` (`local` when unset), with the version its
  build was stamped with as `TETRAL_SERVICE_VERSION`. Each process with a
  database also gets `TETRAL_DB_MAX_OPEN_CONNS` and
  `TETRAL_DATABASE_POOL_MAX`, and each process the limits its own README
  names (the entry's streams, connections, disk and Workspace limits, Agent
  Controller's places and workers, the Gateway's turns and MCP limits, the
  Script Host's two counts); a setting no list names reaches no process. When
  `TETRAL_BLOB_BUCKET` is set, each process with a database also gets every
  `TETRAL_BLOB_*` setting of an S3 store (`internal/blob`) in place of the
  home's `objects/` folder. The entry sends remote machines to
  `TETRAL_COMPUTER_HUB_SERVER_URL` when it is set, the public address, and to
  its own listening address otherwise. The script
  host also `TETRAL_SCRIPT_HOST_IDLE_SESSION_CLOSE_MS`,
  `TETRAL_SCRIPT_HOST_PEER_TIMEOUT_MS`, `TETRAL_SCRIPT_HOST_DRAIN_LIMIT_MS`
  and `TETRAL_SCRIPT_HOST_ALLOW_UNSANDBOXED_DEV`; the entry also
  `TETRAL_OPERATOR_API_KEY`, `TETRAL_TRUSTED_PROXIES` and the two CLI versions it holds machines to,
  `TETRAL_COMPUTER_HUB_MIN_CLI_VERSION` and
  `TETRAL_COMPUTER_HUB_RECOMMENDED_CLI_VERSION`, which are the `cli`
  versions of the `MANIFEST.json` beside the program's folder when the
  environment sets neither; Agent Controller
  also `TETRAL_AGENT_CONTROLLER_UPKEEP_INTERVAL`,
  `TETRAL_AGENT_CONTROLLER_SESSION_IDLE_CLEANUP_MS`,
  `TETRAL_AGENT_CONTROLLER_DELIVERY_MAX_SESSIONS`,
  `TETRAL_AGENT_CONTROLLER_MAX_OPEN_SUBAGENTS` and the two retry budgets
  `TETRAL_PROVIDER_RESCHEDULE_BUDGET` and
  `TETRAL_COMPACTION_RESCHEDULE_BUDGET`, the Gateway also
  `TETRAL_PROVIDER_GATEWAY_MAX_CONCURRENT_TURNS`,
  `TETRAL_PROVIDER_GATEWAY_MAX_QUEUED_TURNS`,
  `TETRAL_PROVIDER_GATEWAY_MAX_QUEUED_BYTES`,
  `TETRAL_PROVIDER_GATEWAY_MAX_QUEUE_WAIT_MS`,
  `TETRAL_PROVIDER_GATEWAY_FIRST_EVENT_TIMEOUT_MS`,
  `TETRAL_PROVIDER_GATEWAY_PROGRESS_TIMEOUT_MS` and the three time limits of
  its MCP connector, `TETRAL_MCP_CALL_TIMEOUT_MS`,
  `TETRAL_MCP_EXECUTION_TIMEOUT_MS` and `TETRAL_MCP_DISCOVERY_TIMEOUT_MS`,
  and each Runtime
  `TETRAL_RUNTIME_THREAD_SWEEP_INTERVAL_MS`,
  `TETRAL_RUNTIME_THREAD_IDLE_MS`,
  `TETRAL_RUNTIME_DRAIN_TIMEOUT_MS` and the twelve settings of the approval
  review: `TETRAL_RUNTIME_APPROVAL_REVIEWER_MODEL`,
  `TETRAL_RUNTIME_APPROVAL_REVIEWER_EFFORT`,
  `TETRAL_RUNTIME_APPROVAL_REVIEW_TIMEOUT_MS`,
  `TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_ENTRY_TOKENS`,
  `TETRAL_RUNTIME_APPROVAL_REVIEW_TOOL_ENTRY_TOKENS`,
  `TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_TOTAL_TOKENS`,
  `TETRAL_RUNTIME_APPROVAL_REVIEW_TOOL_TOTAL_TOKENS`,
  `TETRAL_RUNTIME_APPROVAL_REVIEW_RECENT_NON_USER_ENTRIES`,
  `TETRAL_RUNTIME_APPROVAL_REVIEWER_POLICY_FILE`,
  `TETRAL_RUNTIME_APPROVAL_REVIEW_MAX_DENIALS_PER_TURN`,
  `TETRAL_RUNTIME_APPROVAL_REVIEW_SCRIPT_RESULT_TOKENS` and
  `TETRAL_RUNTIME_REVIEW_LIST_MAX_BYTES`, and the five settings of the
  context compaction: `TETRAL_RUNTIME_COMPACTION_BACKGROUND`,
  `TETRAL_AGENT_CONTROLLER_STORE_SUMMARY_TIMEOUT_MS`,
  `TETRAL_AGENT_CONTROLLER_COMMIT_COMPACTION_TIMEOUT_MS`,
  `TETRAL_AGENT_CONTROLLER_VOID_SUMMARY_TIMEOUT_MS` and
  `TETRAL_AGENT_CONTROLLER_RECORD_MODEL_REQUEST_SPANS_TIMEOUT_MS`, and the seven
  settings of its scripts: `TETRAL_RUNTIME_SCRIPT_HOST_HEARTBEAT_MS`,
  `TETRAL_RUNTIME_CODE_MODE_YIELD_TIME_MS`,
  `TETRAL_RUNTIME_CODE_MODE_MAX_OUTPUT_TOKENS`,
  `TETRAL_RUNTIME_CODE_MODE_SEARCH_LIMIT`,
  `TETRAL_RUNTIME_CODE_MODE_MAX_HEAP_BYTES`,
  `TETRAL_RUNTIME_CODE_MODE_MAX_YIELD_TIME_MS` and
  `TETRAL_RUNTIME_MCP_CALL_TIMEOUT_MS`. It starts every program
  detached, in its own session, with its log and PID file, and prints
  `NAME started as process PID` for each once its PID file is written, so
  that a start that fails still names every process it began. It then waits
  up to 120 s for each readiness address (the entry: its port accepting)
  and prints `NAME ready`; if one fails it stops the ones it started and
  fails. Ports are the settings' base
  plus a fixed offset per service (0 the entry, the public API; 15 and 16 the
  script host's gRPC and HTTP); a Runtime listens where its file says and
  gets the script host's address as `TETRAL_RUNTIME_SCRIPT_HOST_ADDR` and
  the MCP Connector's as `TETRAL_MCP_CONNECTOR_GRPC_ADDR`.
- `stop` ends the processes named by a PID file whose program name still
  matches, and nothing else, in four stages: the entry, then every Runtime,
  then the script host and the Gateway together, then Agent Controller. A
  stage is sent SIGTERM only when every process of the stage before it has
  ended, so nothing loses a process it still needs while it finishes its
  work. Each process still running when its own grace, written in its PID
  file at start and counted from its stage's SIGTERM, has passed is sent
  SIGKILL, and `stop` returns as soon as every process has ended and its lock
  file below is free, since a process's last threads or the processes it
  started can hold it after its PID shows it ended. The grace
  is 60 s, the Gateway's shutdown allocation and the longest of the other
  programs (Agent Controller's is 45 s), except for two: a Runtime gets its
  drain time (`TETRAL_RUNTIME_DRAIN_TIMEOUT_MS` as `start` passed it, 45 s
  when unset) and 15 s, and the script host its drain limit
  (`TETRAL_SCRIPT_HOST_DRAIN_LIMIT_MS` as `start` passed it, 600 s when
  unset) and 30 s, so that a script still running when the stop begins can
  finish and no process is killed inside the time it was told it has. A PID
  file without a grace, written by an earlier `start`, gets 60 s. A start
  that fails stops the ones it started the same way. The database is left as
  it is.
- `migrate` brings the schema to the one this version writes, as `init` does,
  for a home that already exists, one put back from a backup included.
  `deploy/promote.sh` runs it after the old release's processes have
  stopped, so no process writes while the schema changes.
- `status [--wait SECONDS] [--pid PID] [NAME]` prints the version, whether
  the schema is one this version serves, and for each process, or the one
  named, whether its readiness address answers 200 (`ready`,
  `not ready (CODE)` or `down`); `status schema` asks about the schema
  alone, which is how one release is asked whether it serves the database
  another release left. It fails unless all of them are ready, and
  with `--wait` asks again until they are, the time has passed, or the
  process `--pid` names has ended.
- `reload-endpoints [--wait SECONDS] [--check]` has the entry and the
  Gateway take the provider endpoints file again (`internal/providerendpoint`).
  It reads the file `TETRAL_PROVIDER_ENDPOINTS_FILE` names in its own
  environment and signals nothing when it refuses the file, or when either
  process does not answer `/endpoints` on its internal listener within
  `--wait` (30 s), was started without the setting, or does not hold this
  home's lock file `run/<name>.lock`, which is how it knows a process started by
  `exec`, which has no PID file. It then sends both `SIGHUP` and succeeds only
  when both answer a reload with the SHA-256 of the bytes it read. Otherwise it
  fails, names each process's endpoints and the risk the one left behind
  carries, and calls a process that has not answered since the signal unknown.
  `--check` signals nothing.
- `exec NAME` replaces itself with one process of the home, under the same
  PID, with exactly the environment `start` would give it, in the same
  folder, and its output where `exec`'s own went. It writes no PID file and
  no log file: whoever ran it owns the process.

Each process, started by `start` or become by `exec`, holds the lock file
`run/<name>.lock` (`flock`) for as long as it or a process it started lives,
so a second start of the same process of the same home, by either command,
is refused before it runs: a home served under systemd cannot also be
started by hand.
- `workspace list` prints the workspaces' IDs.
- `api-key create WORKSPACE NAME` makes an API key of the workspace and
  prints it once; `api-key list WORKSPACE` prints each live key's ID, prefix,
  name and times, never a key; `api-key revoke WORKSPACE KEY_ID` revokes
  one, and the next request with it is refused.
- `export SESSION_ID` prints one JSON document of what the home records of
  a Session, for a support case: its row, its threads, each event's type,
  IDs, times and payload size, and the lines of `logs/` that name the
  Session (the last 2000). No message text, tool input or output,
  attachment, credential or key is in it.
- `verify-install` checks the release the program belongs to
  (`internal/release`): every file against `MANIFEST.json` and
  `checksums.txt`, each program's `--version` against the release's, and
  Bun on `PATH` against the version the release names.
- `verify-restore` checks that a home put back from a backup can serve: the
  schema is one this version serves; `role.key` and `role.pub` are a pair;
  each key is the one whose fingerprint `init` recorded in the database's
  `installation_keys` (an HMAC-SHA-256 keyed by `role.pub`, `binding.key`,
  `page-token.key` and `vault.key`); `vault.key` opens every stored provider
  key and credential; and every object the database names (each drive
  content and each live attachment object) is in the object store `start`
  would use, which its last line names. A row it cannot read is a problem,
  not a row skipped. It prints each problem, names the first ten missing
  objects, and fails on any. It starts no process and makes no `logs/`,
  `run/` or `data/`, so it runs on a restored home before its first
  `migrate`, and nothing has started from a home it refuses. `init` records the
  fingerprints after the schema and refuses a database that recorded other
  keys.
- `workspace create NAME` makes the workspace and its first API key in one
  transaction (`auth.CreateWorkspaceWithKey`) and prints the key once. An
  existing name is refused and no key is made.
- `provider-key add PROVIDER [--key-id ID]` reads a model key from standard
  input, encrypts it with `vault.key` and stores it in the platform key pool;
  PROVIDER is `anthropic`, `openai`, `deepseek`, `stepfun` or `minimax`.
