# Runtime pod

`tetral-runtime-server` holds the Runtime's process: its config module, its
inbound servers and the levels that the entry constructs.

## Configuration

`parse_config` parses the process's settings from one table, which
`settings` lists with the name and the default of each row. A setting that is
missing, out of its bounds or of another form fails the parse with a
`ConfigError` that names its key and holds none of the supplied values.

| Setting | Default | Form |
| --- | --- | --- |
| `TETRAL_RUNTIME_POD_NAMESPACE`, `TETRAL_RUNTIME_POD_NAME`, `TETRAL_RUNTIME_POD_UID` | required | 1 to 253 bytes |
| `TETRAL_RUNTIME_POD_IP` | required | an IP address |
| `TETRAL_TRANSPORT_PROFILE` | `standard-routed` | `standard-routed` or `hardened` |
| `TETRAL_RUNTIME_POD_GRPC_PORT` | required | the profile's application port: 19090 under `standard-routed`, 9090 under `hardened` |
| `TETRAL_ROUTING_PROXY_REQUIRED` | `true` | `true` |
| `TETRAL_RUNTIME_POD_HTTP_ADDR` | required | a socket address |
| `TETRAL_DEPLOYMENT_ENVIRONMENT`, `TETRAL_SERVICE_VERSION` | required | 1 to 253 bytes |
| `TETRAL_RUNTIME_POD_GRPC_AUDIENCE` | required | `tetral-internal-grpc` |
| `TETRAL_INTERNAL_ALLOWED_SERVICE_ACCOUNTS` | required | Job Runner's service account, `<namespace>/<name>` |
| `KUBERNETES_API_SERVER_URL`, `KUBERNETES_API_CA_CERT_PATH`, `KUBERNETES_TOKEN_REVIEW_REVIEWER_TOKEN_PATH`, `TETRAL_RUNTIME_POD_OUTBOUND_GRPC_TOKEN_PATH` | required | 1 to 512 bytes |
| `TETRAL_BRIDGE_API_GRPC_ADDR`, `TETRAL_GATEWAY_GRPC_ADDR` | required | 1 to 512 bytes |
| `TETRAL_RUNTIME_REPORT_INTERVAL_MS` | 2000 | a positive integer of at most 2147483647 |
| `TETRAL_RUNTIME_PROCESS_FRESHNESS_MS` | 10000 | a positive integer of at most 2147483647 |
| `TETRAL_RUNTIME_MAX_LOCAL_SESSIONS` | 256 | a positive integer of at most 2147483647 |
| `TETRAL_BRIDGE_<METHOD>_TIMEOUT_MS`, `TETRAL_RUNTIME_REGISTER_TIMEOUT_MS`, `TETRAL_RUNTIME_REPORT_TIMEOUT_MS` | the row's `timeoutMs` in `bridge-method-policy.json` | a positive integer of at most 2147483647, for a `fixed` or a `size_scaled` row only |

The diagnostic variables of `tetral-observability` are parsed through the
library, and one that does not parse fails the parse with its name. Before the
process runner starts, `resource_identity` reads the version and the
environment through the same rows, so that the records of a start carry the
configured identity; a missing or invalid one leaves the library's default in
the records, and the parse then fails with its name.

The gRPC server listens on `0.0.0.0:19090` under `standard-routed` and on
`127.0.0.1:9090` under `hardened`. The report timeout is shorter than the
report interval, and the report interval is shorter than the freshness time,
so that a healthy process is never taken for a dead one.

## Servers

The gRPC server serves `AgentRuntimeService` with the runtime command
message size, 4 MiB each way, and keepalive pings every 30 seconds with a
10-second timeout. `ApplyRuntimeConfig` alone decodes a request of up to the
Bridge API's 64 MiB, and its handler takes a `content_json` of that size; a
request above its method's size is refused by the server before it is decoded.
Every call passes this order:

| Step | Rule |
| --- | --- |
| Span | A server span named by the call's path starts, continuing the caller's trace when the metadata holds exactly one valid `traceparent`; with none or several it starts a trace. |
| Authorization | One `authorization` value of the form `bearer <token>`, the scheme in any case, is reviewed by the token port for the audience `tetral-internal-grpc`. No value or several, a failed review, a token not authenticated for the audience and a username that names no service account answer `UNAUTHENTICATED` with `unauthenticated`. A method outside the nine that Job Runner calls, or another service account than the configured Job Runner, answers `PERMISSION_DENIED` with `permission denied`. The cause of a failed review goes only to the record. |
| Freshness | While the pod is not ready, an authorized call answers `FAILED_PRECONDITION` with `runtime pod not ready` and reaches no handler. |
| Handler | The handler runs as one task of a Scope of its own, a child of the pod Scope, which the request carries as a `RequestScope`. A client that cancels gives that Scope's stop signal. A panic answers `INTERNAL` with `runtime pod command failed`, writes one `ERROR` record `rpc.defect` with `error.code` `panic` and the panic's source file and line, never its message, and ends no other call of the connection. |
| Record | The end of the call writes `internal.grpc.request` at `DEBUG` with the method, the status's name, the caller's service account (empty before authentication) and the duration; a failure adds its error fields with `retryable` for `DEADLINE_EXCEEDED`, `RESOURCE_EXHAUSTED`, `ABORTED` and `UNAVAILABLE`. It observes `grpc_server_request_duration_seconds` and sets the span's `rpc.grpc.status_name`. The status is read from the response's headers or its trailers, and a number that gRPC does not define is `Unknown`. |

`PodCommands` serves the nine methods. It is built after the process ID
exists, with the Session registry of `crates/core`, the pod's UID and the
process ID. Each request passes these checks in order:

| Check | Answer |
| --- | --- |
| Validation | Each ID of the scope is 1 to 128 bytes, the pod UID 1 to 253, `binding_generation` 1 to 4,294,967,295. `ApplyRuntimeConfig` holds a session config with a positive `generation` and a `content_json` of 1 byte to 64 MiB, the Bridge API's message size; the server decodes its whole request up to the same 64 MiB, and every other method's request up to 4 MiB. `CleanupSession` holds a `cleanup_operation_id` and the reason `EXPIRED` or `OPERATOR_REQUESTED`. The seven methods without a handler check their own fields: a `runtime_input_id` of 1 to 128 bytes, an `input_order` of 0 to 2^53 − 1, a text payload (`messages_json`, an agent mail's `content`, `notification_json`, `payload_json`) of 1 byte to 2 MiB; `AcceptInput` either messages or a rejection `PAYLOAD_TOO_LARGE` or `RUNTIME_REJECTED`; `AcceptAgentMail` a `delivery_id`; `AcceptNonStartingInput` the kind `machine_message` or `drive_sync`; `RecoverThread` exactly one valid recovery identifier, that is, exactly one of `source_event_id` and `handoff_id` is 1 to 128 bytes, and a recovery lease; `Interrupt` an interrupt lease and the origin `USER` or `AGENT`; `ResolveToolConfirmation` a `tool_use_event_id`, the decision `ALLOW` or `DENY` and a `deny_message`, when it has one, of at most 2 MiB. A lease holds a job ID and a lease token of 1 to 128 bytes, a partition key of 1 to 512 and a dedupe key of 1 to 1,280. Any other request answers `INVALID_ARGUMENT` with `invalid internal request`. |
| Selected pod | Another `target_runtime_id` answers `rejected` with the method's `SELECTED_POD_MISMATCH`, retryable. |
| Process | Another `runtime_process_id` answers `FAILED_PRECONDITION` with `runtime process is stale`. |
| Binding fence | A scope that names another binding than the fence the registry holds for the Session answers `rejected` with the method's `BINDING_MISMATCH`, retryable. |
| Handler | The seven methods whose handlers a later unit builds answer `UNIMPLEMENTED` with `unimplemented`. `ApplyRuntimeConfig` and `CleanupSession` go to the registry. |

The identity of a request is the SHA-256 digest of its encoding. The digest of
a config is that of its `content_json`.

The HTTP server answers `GET /health` with 200 and `{"ok":true}`, `/ready`
with `{"ready":true}` and 200 while the pod is ready and `{"ready":false}` and
503 while it is not, `/metrics` with every series, `/metrics/placement` with
the six series that Job Runner's selector reads, and any other path with 404.
The two memory series are read at each request under the cgroup directory of
the placement page, `/sys/fs/cgroup` in production: `memory.current` and
`memory.max`, or `memory/memory.usage_in_bytes` and
`memory/memory.limit_in_bytes` when a file of the first pair cannot be read.
A usage or a limit that is not a decimal integer, a limit of zero or `max`,
and a value above 2^53 − 1 give neither series.

## Start

`start_pod` is the main task of the process.

| Step | Rule |
| --- | --- |
| Configuration | A config error writes `startup_failed` with `config_error`, fails the cold start and ends the task in the `configuration` phase. |
| Level | The entry's constructor builds the ports and the pod state. |
| Review material | The token port reads what a review needs from disk: the reviewer token, which must not be empty or hold whitespace, and the API server's CA file, which must not be empty. It sends no request to the cluster. A failure ends the start with `token_review_unavailable`. |
| Listeners | The gRPC and the HTTP listener are bound and served as tasks of the pod Scope; `workload.started` follows. |
| Routing proxy | The routing proxy's readiness is read every 100 ms for at most 30 seconds; under `hardened` both SDS resources must also report an update, read after it. Each read has its own bound, one second or the time left to the 30 seconds when that is less. |
| Registration | `RegisterRuntimeProcess` runs as durable attempts under the one deadline of its row, computed once; an attempt that fails with `UNAVAILABLE` or `DEADLINE_EXCEEDED` is followed by the next 100 ms later, with the same request, while that next one starts before the deadline. Every report runs under the same policy. The answer must name the process, carry an order of at least 1 and a receipt. |
| Accepting | One `ReportRuntimeProcess` with the phase `ACCEPTING`; once it commits, `runtime_process_accepting` is written, the pod is ready and the cold start completes. |
| Reports | A report starts every report interval, each operation bounded by its row's deadline, and fails once when its attempts have failed. When no report has committed for the freshness time, the pod is not ready and `runtime_process_freshness_expired` is written; the next committed report makes it ready again and writes `runtime_process_report_recovered` with the count of failed reports. Each failed report writes `runtime_process_report_failed`, which the library's limit of repeated failure records admits once per window. |
| Stale | A report that Bridge answers `FAILED_PRECONDITION`, its rejection of a stale process, makes the pod not ready and ends the task in the `wait` phase, so the process exits with the status 1 and registers no more. An answer that names another process or phase, or is not current, is a malformed answer: the report failed. |

A failure of a step before the pod is ready fails the cold start and writes
`startup_failed` with `startup_error` and the cause's category,
`listener` for the listeners and `dependency_readiness` for the others; the
task then ends in the phase of that category. Its `startup.cause_class` is the
code of the typed failure that ended the start: the `RuntimeFailure`'s code,
such as `routing_proxy_not_ready`, `outbound_token_unreadable` or the name of
a gRPC status, `failed_precondition` for Bridge's rejection of a stale
process, the phase code `listener` for a listener that did not bind, and
`unknown` where no typed failure exists (the process ID and the Bridge
address). A config error writes `startup.config_problem` instead.

## State owned

The start task owns the pod's readiness and publishes it through a `watch`
value; the HTTP server reads it. The gauges `runtimepod_ready` and
`runtimepod_accepting_commands` follow it.
