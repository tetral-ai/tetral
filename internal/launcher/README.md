# internal/launcher

`tetral-server` (`cmd/tetral-server`) and everything it does: the home folder,
the schema, the keys, the accounts it makes, and starting and stopping the
processes. It does not supervise: a process that dies stays dead until the
next `start`.

## Home

`--home` (default `.tetral-server` in the current directory):

| Path | Written by | Holds |
| --- | --- | --- |
| `settings.json` | `init` | `database_url`, `database_ca_path`, `port_base`; a later `init` with other values is refused |
| `secrets/` | `init`, once each | the keys below, mode 0600; never rewritten |
| `runtimes/<id>.json` | `init` writes `runtime-1.json` when it makes the folder; a person adds more | `id`, `grpc_address`, `http_address`, `capacity` |
| `logs/<name>.log` | `start`; `init` writes `init.log` | each process's records, appended |
| `run/<name>.pid` | `start` | PID, program name and stop grace in milliseconds of each started process |
| `objects/` | the services | the folder object store, unused when `start`'s environment names an S3 store |
| `data/` | the API | its data directory |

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
  `PATH`, `HOME`, `TMPDIR`, `LANG`, `TETRAL_LOG_LEVEL`,
  `OTEL_EXPORTER_OTLP_ENDPOINT`, `TETRAL_TRACE_SAMPLE_RATIO` and
  `TETRAL_DEPLOYMENT_ENVIRONMENT` (`local` when unset), with the version its
  build was stamped with as `TETRAL_SERVICE_VERSION`. When
  `TETRAL_BLOB_BUCKET` is set, each process with a database also gets every
  `TETRAL_BLOB_*` setting of an S3 store (`internal/blob`) in place of the
  home's `objects/` folder. The entry sends remote machines to
  `TETRAL_COMPUTER_HUB_SERVER_URL` when it is set, the public address, and to
  its own listening address otherwise. The script
  host only `TETRAL_LOG_LEVEL`, `TETRAL_SCRIPT_HOST_IDLE_SESSION_CLOSE_MS`,
  `TETRAL_SCRIPT_HOST_PEER_TIMEOUT_MS`, `TETRAL_SCRIPT_HOST_DRAIN_LIMIT_MS`
  and `TETRAL_SCRIPT_HOST_ALLOW_UNSANDBOXED_DEV`; the entry also
  `TETRAL_OPERATOR_API_KEY`; Agent Controller
  also `TETRAL_AGENT_CONTROLLER_UPKEEP_INTERVAL`,
  `TETRAL_AGENT_CONTROLLER_SESSION_IDLE_CLEANUP_MS`,
  `TETRAL_AGENT_CONTROLLER_DELIVERY_MAX_SESSIONS`,
  `TETRAL_AGENT_CONTROLLER_MAX_OPEN_SUBAGENTS` and the two retry budgets
  `TETRAL_PROVIDER_RESCHEDULE_BUDGET` and
  `TETRAL_COMPACTION_RESCHEDULE_BUDGET`, the Gateway also
  `TETRAL_PROVIDER_GATEWAY_MAX_CONCURRENT_TURNS` and the three time limits of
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
  detached, in its own session, with its log and PID file, and waits up to
  120 s for each readiness address (the entry: its port accepting); if one
  fails it stops the ones it started and fails. Ports are the settings' base
  plus a fixed offset per service (0 the entry, the public API; 15 and 16 the
  script host's gRPC and HTTP); a Runtime listens where its file says and
  gets the script host's address as `TETRAL_RUNTIME_SCRIPT_HOST_ADDR` and
  the MCP Connector's as `TETRAL_MCP_CONNECTOR_GRPC_ADDR`.
- `stop` sends SIGTERM together to each process named by a PID file whose
  program name still matches, and nothing else, sends SIGKILL to each one
  still running when its own grace, written in its PID file at start, has
  passed, and returns as soon as every process has ended. The grace is 60 s,
  the Gateway's shutdown allocation and the longest of the other programs
  (Agent Controller's is 45 s, and so is a Runtime's drain time unless
  `TETRAL_RUNTIME_DRAIN_TIMEOUT_MS` sets another), except the script host's:
  its drain limit (`TETRAL_SCRIPT_HOST_DRAIN_LIMIT_MS` as `start` passed it,
  600 s when unset) and 30 s, so that a script still running when the stop
  begins can finish and a slow service is not waited for longer. A PID file
  without a grace, written by an earlier `start`, gets 60 s. A start that
  fails stops the ones it started the same way. The database is left as it
  is.
- `workspace create NAME` makes the workspace and its first API key in one
  transaction (`auth.CreateWorkspaceWithKey`) and prints the key once. An
  existing name is refused and no key is made.
- `provider-key add PROVIDER [--key-id ID]` reads a model key from standard
  input, encrypts it with `vault.key` and stores it in the platform key pool.
