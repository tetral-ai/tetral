# Runtime server

`tetral-runtime-server` holds the Runtime's process: its config module, its
inbound servers and the levels that the entry constructs.

## Configuration

`parse_config` parses the process's settings from one table, which
`settings` lists with the name and the default of each row. A setting that is
missing, out of its bounds or of another form fails the parse with a
`ConfigError` that names its key and holds none of the supplied values.

| Setting | Default | Form |
| --- | --- | --- |
| `TETRAL_RUNTIME_ID` | required | 1 to 128 bytes, no whitespace |
| `TETRAL_RUNTIME_GRPC_ADDR` | required | a socket address; the gRPC server listens there and the registration names it to Agent Controller |
| `TETRAL_RUNTIME_HTTP_ADDR` | required | a socket address |
| `TETRAL_RUNTIME_CAPACITY` | 256 | a positive integer of at most 2147483647: the Sessions it may hold, sent with the registration |
| `TETRAL_ROLE_TOKEN`, `TETRAL_ROLE_PUBLIC_KEY` | required | the Runtime's role token, which must verify under the key with the role `runtime`, and the key that verifies every caller's token |
| `TETRAL_DEPLOYMENT_ENVIRONMENT`, `TETRAL_SERVICE_VERSION` | required | 1 to 253 bytes |
| `TETRAL_AGENT_CONTROLLER_GRPC_ADDR`, `TETRAL_PROVIDER_GATEWAY_GRPC_ADDR` | required | 1 to 512 bytes |
| `TETRAL_RUNTIME_REPORT_INTERVAL_MS` | 2000 | a positive integer of at most 2147483647 |
| `TETRAL_RUNTIME_PROCESS_FRESHNESS_MS` | 10000 | a positive integer of at most 2147483647 |
| `TETRAL_RUNTIME_THREAD_SWEEP_INTERVAL_MS` | 60000 | a positive integer of at most 2147483647 |
| `TETRAL_RUNTIME_THREAD_IDLE_MS` | 1800000 | a positive integer of at most 2147483647 |
| `TETRAL_RUNTIME_DRAIN_TIMEOUT_MS` | 45000 | a positive integer of at most 2147483647: how long after a termination signal the Sessions may take to reach the end of their steps and be released |
| `TETRAL_RUNTIME_PROVIDER_STREAM_TIMEOUT_MS` | 1800000 | a positive integer of at most 2147483647: the longest a model request's stream may run, and the timeout that the request names to the Gateway |
| `TETRAL_RUNTIME_APPROVAL_REVIEWER_MODEL` | `openai/gpt-6-luna` | 1 to 253 bytes, no whitespace: the model of every request of an approval review |
| `TETRAL_RUNTIME_APPROVAL_REVIEWER_EFFORT` | `low` | 1 to 128 bytes, no whitespace: the effort that a review request names as its model variant |
| `TETRAL_RUNTIME_APPROVAL_REVIEW_TIMEOUT_MS` | 90000 | a positive integer of at most 2147483647: the deadline of one review |
| `TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_ENTRY_TOKENS`, `TETRAL_RUNTIME_APPROVAL_REVIEW_TOOL_ENTRY_TOKENS` | 5000, 1000 | a positive integer of at most 2147483647: the most that one message line and one tool line of a review's material hold |
| `TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_TOTAL_TOKENS` | 20000 | a positive integer of at most 4194304: the most that the message lines of a review's material hold, and, at four bytes a token, the bytes of developer messages that a load carries |
| `TETRAL_RUNTIME_APPROVAL_REVIEW_TOOL_TOTAL_TOKENS` | 10000 | a positive integer of at most 2147483647: the most that the tool lines of a review's material hold |
| `TETRAL_RUNTIME_APPROVAL_REVIEW_RECENT_NON_USER_ENTRIES` | 40 | a positive integer of at most 2147483647: the most entries that are not a user's that a review's material carries |
| `TETRAL_RUNTIME_APPROVAL_REVIEWER_POLICY_FILE` | unset | 1 to 4096 bytes: the file of the operator's review policy; unset, the built-in policy stands |
| `TETRAL_RUNTIME_APPROVAL_REVIEW_MAX_DENIALS_PER_TURN` | 3 | a positive integer of at most 2147483647: the automatic denials of one run after which a call that needs review is denied with no review |
| `TETRAL_RUNTIME_APPROVAL_REVIEW_SCRIPT_RESULT_TOKENS`, `TETRAL_RUNTIME_REVIEW_LIST_MAX_BYTES` | 6000, 8000000 | a positive integer of at most 2147483647: the bounds of a review list's entry and of the list |
| `TETRAL_RUNTIME_SCRIPT_HOST_ADDR` | required | 1 to 512 bytes: where the script host listens for gRPC |
| `TETRAL_RUNTIME_SCRIPT_HOST_HEARTBEAT_MS` | 30000 | a positive integer of at most 2147483647: how often the Runtime tells the script host that a Session with an open code-mode session is still held |
| `TETRAL_MCP_CONNECTOR_GRPC_ADDR` | required | 1 to 512 bytes: where the MCP Connector listens for gRPC |
| `TETRAL_RUNTIME_MCP_CALL_TIMEOUT_MS` | 190000 | a positive integer of at most 2147483647: how long the Runtime waits for the MCP Connector's answer to one call of a remote MCP tool |
| `TETRAL_RUNTIME_CODE_MODE_YIELD_TIME_MS`, `TETRAL_RUNTIME_CODE_MODE_MAX_YIELD_TIME_MS` | 10000, 300000 | a positive integer of at most 2147483647, the first at most the second: how long `execute` and `wait` wait for a script before they yield when the model names no time, and the longest time the model may name |
| `TETRAL_RUNTIME_CODE_MODE_MAX_OUTPUT_TOKENS` | 10000 | a positive integer of at most 2147483647: the tokens of a script result's text when the model names none |
| `TETRAL_RUNTIME_CODE_MODE_SEARCH_LIMIT` | 8 | a positive integer of at most 2147483647: the tools one `tools.tool_search()` returns when the script names no limit |
| `TETRAL_RUNTIME_CODE_MODE_MAX_HEAP_BYTES` | 268435456 | a positive integer of at most 2147483647: the heap of one code-mode session |
| `TETRAL_AGENT_CONTROLLER_<METHOD>_TIMEOUT_MS`, `TETRAL_RUNTIME_REGISTER_TIMEOUT_MS`, `TETRAL_RUNTIME_REPORT_TIMEOUT_MS` | the row's `timeoutMs` in `agent-controller-method-policy.json` | a positive integer of at most 2147483647, for a `fixed` or a `size_scaled` row only |

The diagnostic variables of `tetral-observability` are parsed through the
library, and one that does not parse fails the parse with its name. Before the
process runner starts, `resource_identity` reads the version and the
environment through the same rows, so that the records of a start carry the
configured identity; a missing or invalid one leaves the library's default in
the records, and the parse then fails with its name.

The role token and the public key are never written to a record or an error.
The report timeout is shorter than the
report interval, and the report interval is shorter than the freshness time,
so that a healthy process is never taken for a dead one.

## Servers

The gRPC server serves `AgentRuntimeService` with the runtime command
message size, 4 MiB each way, and keepalive pings every 30 seconds with a
10-second timeout. `ApplyRuntimeConfig` alone decodes a request of up to the
Agent Controller's 64 MiB, and its handler takes a `content_json` of that size; a
request above its method's size is refused by the server before it is decoded.
Every call passes this order:

| Step | Rule |
| --- | --- |
| Span | A server span named by the call's path starts, continuing the caller's trace when the metadata holds exactly one valid `traceparent`; with none or several it starts a trace. |
| Authorization | One `authorization` value of the form `bearer <token>`, the scheme in any case, must be a role token that verifies under `TETRAL_ROLE_PUBLIC_KEY`. No value or several, or a token that does not verify, answers `UNAUTHENTICATED` with `unauthenticated`. A method outside the nine that Agent Controller calls, or a caller of another role than `agent-controller`, answers `PERMISSION_DENIED` with `permission denied`. |
| Freshness | While the Runtime is not ready, an authorized call answers `FAILED_PRECONDITION` with `runtime not ready` and reaches no handler. |
| Handler | The handler runs as one task of a Scope of its own, a child of the process Scope, which the request carries as a `RequestScope`. A client that cancels gives that Scope's stop signal. A panic answers `INTERNAL` with `runtime command failed`, writes one `ERROR` record `rpc.defect` with `error.code` `panic` and the panic's source file and line, never its message, and ends no other call of the connection. |
| Record | The end of the call writes `internal.grpc.request` at `DEBUG` with the method, the status's name, the caller's role (empty before authentication) and the duration; a failure adds its error fields with `retryable` for `DEADLINE_EXCEEDED`, `RESOURCE_EXHAUSTED`, `ABORTED` and `UNAVAILABLE`. It observes `grpc_server_request_duration_seconds` and sets the span's `rpc.grpc.status_name`. The status is read from the response's headers or its trailers, and a number that gRPC does not define is `Unknown`. |

`RuntimeCommands` serves the nine methods. It is built after the process ID
exists, with the Session registry of `crates/core`, the Runtime ID and the
process ID. Each request passes these checks in order:

| Check | Answer |
| --- | --- |
| Validation | Each ID of the scope is 1 to 128 bytes, the `target_runtime_id` 1 to 128, `binding_generation` 1 to 4,294,967,295. `ApplyRuntimeConfig` holds a session config with a positive `generation` and a `content_json` of 1 byte to 64 MiB, the Agent Controller's message size; the server decodes its whole request up to the same 64 MiB, and every other method's request up to 4 MiB. `CleanupSession` holds a `cleanup_operation_id` and the reason `EXPIRED` or `OPERATOR_REQUESTED`. The seven methods of a thread check their own fields: a `runtime_input_id` of 1 to 128 bytes, an `input_order` of 0 to 2^53 − 1, a text payload (`messages_json`, an agent mail's `content`, `notification_json`, `payload_json`) of 1 byte up to 4 MiB, the most such a request may hold, so that nothing Agent Controller admits and sends is refused for its size; `AcceptInput` either messages or a rejection `PAYLOAD_TOO_LARGE` or `RUNTIME_REJECTED`; `AcceptAgentMail` a `delivery_id`; `AcceptNonStartingInput` the kind `machine_message` or `drive_sync`; `RecoverThread` exactly one valid recovery identifier, that is, exactly one of `source_event_id` and `handoff_id` is 1 to 128 bytes, and a recovery lease; `Interrupt` the call that delivers it (`interrupt_ref.call_id`), an `accept_order` of 1 to 2^53 − 1 and the origin `USER` or `AGENT`; `ResolveToolConfirmation` a `tool_use_event_id`, the decision `ALLOW` or `DENY` and a `deny_message`, when it has one, of at most 4 MiB. A recovery lease holds a recovery ID and a call ID of 1 to 128 bytes, an interrupt's call ID is 1 to 128 bytes. Any other request answers `INVALID_ARGUMENT` with `invalid internal request`. |
| Selected Runtime | Another `target_runtime_id` answers `rejected` with the method's `SELECTED_RUNTIME_MISMATCH`, retryable. |
| Process | Another `runtime_process_id` answers `FAILED_PRECONDITION` with `runtime process is stale`. |
| Binding fence | A scope that names neither the binding the registry holds for the Session nor one of a later generation answers `rejected` with the method's `BINDING_MISMATCH`, retryable. What a later binding does is the registry's to decide ([core](../core/README.md#session-level)). `CleanupSession` is not checked here: it is addressed by its binding. |
| Handler | `ApplyRuntimeConfig` and `CleanupSession` go to the registry. `AcceptInput`, `AcceptAgentMail`, `AcceptTaskNotification`, `ResolveToolConfirmation`, `Interrupt` and `RecoverThread` go to their thread, which a delivery loads when it is not in memory; `AcceptNonStartingInput` goes to the Session in memory. A recovery loads its thread under its own identity: `LoadContext` carries the recovery ID, the call that delivers it and its source (the event of a lost process, or a handoff), and Agent Controller refuses a load whose recovery is no longer the one the thread owes, which the Runtime answers `CONTEXT_LOAD_FAILED`. The thread answers `accepted` the first time it sees a recovery ID and `duplicate` each time after, and the run goes on from what is stored. |

The identity of a request is the SHA-256 digest of its encoding. The digest of
a config is that of its `content_json`.

The HTTP server answers `GET /health` with 200 and `{"ok":true}`, `/ready`
with `{"ready":true}` and 200 while the Runtime is ready and `{"ready":false}` and
503 while it is not, `/metrics` with every series, and any other path with
404.

## Start

`start_server` is the main task of the process.

| Step | Rule |
| --- | --- |
| Configuration | A config error writes `startup_failed` with `config_error`, fails the cold start and ends the task in the `configuration` phase. |
| Level | The entry's constructor builds the ports and the Runtime state. |
| Listeners | The gRPC and the HTTP listener are bound and served as tasks of the process Scope; `workload.started` follows. |
| Registration | `RegisterRuntimeProcess` runs as durable attempts under the one deadline of its row, computed once; an attempt that fails with `UNAVAILABLE` or `DEADLINE_EXCEEDED` is followed by the next 100 ms later, with the same request, while that next one starts before the deadline. Every report runs under the same policy. The answer must name the process, carry an order of at least 1 and a receipt. |
| Accepting | One `ReportRuntimeProcess` with the phase `ACCEPTING`; once it commits, `runtime_process_accepting` is written, the registry is given the process ID and the registration receipt for its binding checks, the Runtime is ready and the cold start completes. |
| Reports | A report starts every report interval, each operation bounded by its row's deadline, and fails once when its attempts have failed. When no report has committed for the freshness time, the Runtime is not ready and `runtime_process_freshness_expired` is written; the next committed report makes it ready again and writes `runtime_process_report_recovered` with the count of failed reports. Each failed report writes `runtime_process_report_failed`, which the library's limit of repeated failure records admits once per window. |
| Stale | A report that Agent Controller answers `FAILED_PRECONDITION`, its rejection of a stale process, makes the Runtime not ready and ends the task in the `wait` phase, so the process exits with the status 1 and registers no more. An answer that names another process or phase, or is not current, is a malformed answer: the report failed. |

A failure of a step before the Runtime is ready fails the cold start and writes
`startup_failed` with `startup_error` and the cause's category,
`listener` for the listeners and `dependency_readiness` for the others; the
task then ends in the phase of that category. Its `startup.cause_class` is the
code of the typed failure that ended the start: the `RuntimeFailure`'s code,
such as the name of
a gRPC status, `failed_precondition` for Agent Controller's rejection of a stale
process, the phase code `listener` for a listener that did not bind, and
`unknown` where no typed failure exists (the process ID and the Agent Controller
address). A config error writes `startup.config_problem` instead.

## State owned

The start task owns the Runtime's readiness and publishes it through a `watch`
value; the HTTP server reads it. The gauges `runtime_ready` and
`runtime_accepting_commands` follow it.
