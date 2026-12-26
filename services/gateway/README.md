# gateway

One Bun process, `gateway`, which `tetral-server start` runs from `gateway.js`.
It has two parts, each a package of this workspace:

| Part | Package | Serves |
| --- | --- | --- |
| provider-gateway | `packages/provider-gateway` | `ProviderGatewayService` on `TETRAL_PROVIDER_GATEWAY_GRPC_ADDR`: a model request lowered to a provider, and its stream raised |
| mcp-connector | `packages/mcp-connector` | `McpConnectorService` on `TETRAL_MCP_CONNECTOR_GRPC_ADDR`: calls to MCP servers |

The process is `packages/gateway`. Shared protocol, lowering and schema
packages remain in this workspace; dependencies run one way, `gateway` → the
two parts → `lowering` → `protocol`. Neither part imports the other or the
process package.

## The process

Both parts are TypeScript and neither runs code that is not trusted, so they
are one process ([architecture](../../docs/architecture.md#processes)). What
the process owns once, and each part no longer owns
(`packages/gateway/src/command.ts`):

| One | How |
| --- | --- |
| configuration | `loadGatewayConfig` (`packages/gateway/src/config.ts`) reads the shared settings once; each part parses only its own (`parseProviderGatewaySettings`, `parseMcpConnectorSettings`) and receives the shared values it reads |
| role | `gateway`: one role token, with which both parts call Agent Controller |
| logger and telemetry | `service.name` is `gateway`; a record's `component` names the part. One table declares every record, operation and metric: `services/gateway/observability.json` |
| database pool | opened and schema-verified once, used by both parts, closed last |
| operations listener | `TETRAL_GATEWAY_HTTP_ADDR`: `/health`, `/ready` (also under their older names `/healthz`, `/readyz`), `/metrics`, and `/endpoints` when the provider endpoints are configured (`packages/gateway/src/http-server.ts`). Ready means both parts' gRPC listeners are bound |
| metrics text | one text; the operation histograms of both parts are one family, told apart by the label `service`, which holds the part's name; each scrape also sets the database pool gauges `db_pool_generations`, `db_pool_operations_in_progress` and `db_pool_max_open_connections` from the pool owner's `stats()` |
| shutdown | one deadline for both parts (below) |

Each part keeps its own gRPC listener, so that each keeps its own limits on
the size of a message (`MaxProviderRequestMessageBytes` in and
`MaxProviderResponseFrameBytes` out for provider-gateway,
`MCP_CONNECTOR_GRPC_MAX_MESSAGE_BYTES` both ways for mcp-connector). A call
for one part's service at the other part's address is answered
`UNIMPLEMENTED`.

One process is one failure domain and one event loop: a failure that ends the
process ends both parts. Load is bounded inside it: provider-gateway admits
at most `TETRAL_PROVIDER_GATEWAY_MAX_CONCURRENT_TURNS` turns at once and lets
a bounded number wait ([turn admission](#turn-admission)), and
every MCP phase has its time limit.

The Runtime reaches provider-gateway at its own setting
`TETRAL_PROVIDER_GATEWAY_GRPC_ADDR`. It has no setting for mcp-connector's
address yet: no Runtime code calls `McpConnectorService`.

### Settings

| Setting | Of | Default | Meaning |
| --- | --- | --- | --- |
| `TETRAL_GATEWAY_HTTP_ADDR` | process | required | the operations listener |
| `TETRAL_ROLE_TOKEN`, `TETRAL_ROLE_PUBLIC_KEY` | process | required | its role token, and the key that verifies a caller's |
| `TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY` | process | required | verifies the per-thread token a Runtime shows |
| `TETRAL_AGENT_CONTROLLER_GRPC_ADDR` | process | required | where both parts call Agent Controller |
| `ENGINE_VAULT_KEY` | process | required | opens stored credentials |
| `TETRAL_DATABASE_URL`, `TETRAL_DATABASE_TLS_CA_PATH`, `TETRAL_DATABASE_TLS_SERVER_NAME`, `TETRAL_DATABASE_POOL_*`, `TETRAL_DATABASE_STATEMENT_TIMEOUT_MS` | process | pool: see below | the one database pool |
| `TETRAL_DRAIN_TIMEOUT_MS`, `TETRAL_SERVICE_CANCEL_JOIN_TIMEOUT_MS` | process | 30000, 5000 | the two phases of shutdown |
| `TETRAL_DEPLOYMENT_ENVIRONMENT`, `TETRAL_SERVICE_VERSION`, `TETRAL_LOG_*`, `TETRAL_TRACE_SAMPLE_RATIO`, `TETRAL_DB_SLOW_QUERY_MS`, `OTEL_EXPORTER_OTLP_ENDPOINT` | process | | diagnostics |
| `TETRAL_PROVIDER_GATEWAY_GRPC_ADDR` | provider-gateway | required | its gRPC listener |
| `TETRAL_PROVIDER_GATEWAY_MAX_CONCURRENT_TURNS` | provider-gateway | 16 | turns that run at once |
| `TETRAL_PROVIDER_GATEWAY_MAX_QUEUED_TURNS` | provider-gateway | 32 | turns that wait for a slot at once; `0` refuses a turn that finds no free slot |
| `TETRAL_PROVIDER_GATEWAY_MAX_QUEUED_BYTES` | provider-gateway | 67108864 | encoded request bytes of the waiting turns together |
| `TETRAL_PROVIDER_GATEWAY_MAX_QUEUE_WAIT_MS` | provider-gateway | 15000 | longest wait for a slot |
| `TETRAL_PROVIDER_GATEWAY_FIRST_EVENT_TIMEOUT_MS` | provider-gateway | 30000 | how long one try waits for the first event of a reply, for every model; response headers and keepalives are no event |
| `TETRAL_PROVIDER_GATEWAY_PROGRESS_TIMEOUT_MS` | provider-gateway | 60000 | how long one try goes without text, reasoning or tool input, counted from its dispatch; below the first-event limit, the Gateway does not start |
| `TETRAL_GATEWAY_REQUEST_MEDIA_TRIGGER_BYTES` | provider-gateway | 26214400 | encoded bytes of one request's images and PDFs past which the oldest are replaced by a note |
| `TETRAL_GATEWAY_REQUEST_MEDIA_TARGET_BYTES` | provider-gateway | 15728640 | encoded bytes that replacement brings a request down to; under 13981016 or not under the trigger, the Gateway does not start |
| `TETRAL_NATS_*` | provider-gateway | off | stream previews |
| `TETRAL_PROVIDER_ENDPOINTS_FILE` | provider-gateway | off | the operator's provider endpoints ([handbook](../../docs/bootstrap.md#provider-endpoints)); a file it refuses stops the Gateway at start, and on `SIGHUP` it reads the file again and keeps the last one it took when it refuses the new one |
| `TETRAL_MCP_CONNECTOR_GRPC_ADDR` | mcp-connector | required | its gRPC listener |
| `TETRAL_MCP_MAX_CONNECTIONS` | mcp-connector | 256 | MCP connections held at once, open or opening |
| `TETRAL_MCP_MAX_CALLS` | mcp-connector | 64 | tool calls out at once |
| `TETRAL_MCP_{CREDENTIAL,CONNECT,CALL,DISCOVERY,EXECUTION,SESSION_IDLE}_TIMEOUT_MS`, `TETRAL_AGENT_CONTROLLER_{CLAIM,COMMIT,RELINQUISH}_MCP_TOOL_RESULT_TIMEOUT_MS` | mcp-connector | see "Process lifecycle" | the time limit of each MCP phase and of each result call |

A setting that is invalid fails the start with a `startup_failed` record that
names the problem and never a value.

## Responsibilities

The part `provider-gateway` terminates the Runtime-to-Gateway gRPC protocol
(`ProviderGatewayService.StreamProviderRequest`), lowers a Tetral-internal
request into the native API of a **closed model catalog**, streams the
provider response back as a normalized internal event set, and classifies
provider failures into a bounded taxonomy. It resolves the request's credential
by `request_kind` alone — never by inspecting messages or tools — decrypts it in
process, runs a platform key pool for platform-hosted access, and reads the
images and documents a request refers to before lowering. It is a **stateless pure streaming
transformer**: it writes no `session_events`, `session_messages`, or
`sessions.usage`, holds no cross-turn state, and scales by replica count. Exactly
one durable write is sanctioned — provider OAuth rotation write-back through the
credential update path. It never chooses or replaces a model; it uses exactly the
`ModelRef` the runtime supplied.

The catalog models, their provider model IDs, hosting, limits and default
efforts are the entries of `packages/provider-gateway/src/providers/catalog.ts`,
in the lineup's order. Any other model — including other models of the same
providers and every model that left the lineup — fails closed with
`provider-error(code = provider_unavailable, retryable = false)` before any
provider request. The API holds the same IDs in the same order
(`agent.SupportedModelIDs()`) and the same hosted providers
(`agent.PlatformHostedProviders()`), and serves the same limits on
`/v1/models`.

Where each value was read, on 2026-11-26, from the provider's own
documentation:

| Provider | Values | Source |
| --- | --- | --- |
| OpenAI | IDs, display names, context and output of Astra and Sol | https://developers.openai.com/api/docs/models/gpt-6.2-astra, https://developers.openai.com/api/docs/models/gpt-6.2-sol |
| OpenAI | ID, display name, context, output and effort tiers of Luna | https://developers.openai.com/api/docs/models/gpt-6-luna |
| OpenAI | release dates (Astra and Sol on November 17, Luna on September 22) | https://developers.openai.com/api/docs/changelog |
| OpenAI | 1,500 images per request, 30,000 patches per image | https://developers.openai.com/api/docs/guides/images-vision |
| OpenAI | PDF input with no page count stated, so the default of 100 pages | https://developers.openai.com/api/docs/guides/pdf-files, served as https://developers.openai.com/api/docs/guides/file-inputs |
| Anthropic | IDs, display names, 1M context, 128K output | https://platform.claude.com/docs/en/about-claude/models/overview |
| Anthropic | release dates, image and PDF bounds | https://platform.claude.com/docs/en/models/opus-5-5/overview, https://platform.claude.com/docs/en/models/fable-5-2/overview, https://platform.claude.com/docs/en/models/sonnet-5-5/overview, https://platform.claude.com/docs/en/models/haiku-5-5/overview |
| DeepSeek | ID, version DeepSeek-V4.1-Flash-1017, 1M context, 384K output, image input | https://api-docs.deepseek.com/quick_start/pricing |
| DeepSeek | 600 images per request, 4,096 px a side from 15 images | https://api-docs.deepseek.com/guides/vision |
| DeepSeek | release date 2026-10-17 | https://api-docs.deepseek.com/updates |
| Moonshot AI | the standard API: ID `kimi-k3.1-pro` at `https://api.moonshot.cn/v1/chat/completions`, thinking always on, `reasoning_effort` low/high/max with default max, the output limit as `max_completion_tokens`, earlier `reasoning_content` sent back; K3.2 Flash is not offered there; read on 2026-12-26 | https://platform.kimi.com/docs/guide/kimi-k3-1-pro-quickstart, https://platform.kimi.com/docs/guide/kimi-k3-2-flash-quickstart, https://platform.kimi.com/docs/api/chat |
| Moonshot AI | Kimi Code: effort low/high/max with default high, as `output_config.effort` over Messages; read on 2026-12-26 | https://www.kimi.com/code/docs/en/kimi-code/models.html |
| Moonshot AI | ID `k3.1-pro`, context 1,048,576, image input; no output cap or image count stated, so the defaults of 131,072 tokens and 100 images | https://www.kimi.com/code/docs/en/kimi-code/models.html, https://platform.moonshot.ai/docs/models |
| Moonshot AI | release date October 23, 2026 | https://www.kimi.com/code/docs/en/kimi-code/whats-new.html |
| Moonshot AI | ID `k3.2-flash`, served on the coding plan, context 1,048,576, image input, thinking always on with default effort high; no output cap or image count stated, so the defaults of 131,072 tokens and 100 images; read on 2026-12-22 | https://www.kimi.com/code/docs/en/kimi-code/models.html |
| Moonshot AI | release date of K3.2 Flash 2026-12-21 | https://www.kimi.com/code/docs/en/kimi-code/whats-new.html |
| Z.ai | ID `glm-5.4`, 1M context, 128K output, text/image/video/file input: images under 5 MB each and at most 6000×6000 px, files such as PDF up to 50; no image count or PDF page count stated, so the defaults of 100 images and 100 pages; reasoning effort low/high/max with default max | https://docs.z.ai/guides/llm/glm-5.4, https://docs.z.ai/api-reference/llm/chat-completion, https://docs.z.ai/guides/overview/migrate-to-glm-new |
| Z.ai | the standard API `https://api.z.ai/api/paas/v4`, apart from the coding plan's `https://api.z.ai/api/coding/paas/v4`; read on 2026-12-26 | https://docs.z.ai/api-reference/llm/chat-completion |
| Z.ai | release date 2026-11-23 | https://z.ai/blog/glm-5.4 |
| StepFun | ID `step-5`, 1M context, 64K output, image input (up to 60 images per request), no PDF input; reasoning effort low/medium/high/xhigh/max; JSON Schema structured output | https://platform.stepfun.com/docs (Step 5 model and API docs) |
| StepFun | official API endpoint `https://api.stepfun.com/v1` | https://platform.stepfun.com/docs (Step 5 model and API docs) |
| MiniMax | ID `MiniMax-M4`, 1M context, 256K maximum output (128K default), text/image input up to 200 images per request, no PDF input; adaptive thinking only, effort low/medium/high/xhigh/max with default max | https://platform.minimax.io/docs/guides/text-models-matrix, https://platform.minimax.io/docs/api-reference/text-chat-anthropic |
| MiniMax | release date 2026-12-03 | https://platform.minimax.io/docs/release-notes/models |
| MiniMax | Anthropic Messages endpoint `https://api.minimax.cn/anthropic/v1`, the platform's API address for a pay-as-you-go API key (接口密钥) | https://platform.minimax.cn/docs/guides/quickstart-preparation, https://platform.minimax.cn/docs/api-reference/text-anthropic-api |

## States & lifecycle

### Request turn (`packages/provider-gateway/src/service.ts`)

`ProviderGatewayServiceShell` drives one turn as an ordered pipeline; each stage
runs only after the prior succeeds.

| Stage | Action | Failure |
| --- | --- | --- |
| Authenticate | Verify the caller's role token (role `runtime`, Runtime ID in `tetral-runtime-id`) and the per-thread `runtime_binding_token` (scope triple, binding id/generation, Runtime ID, Runtime process ID, expiry) | gRPC `UNAUTHENTICATED`/`PERMISSION_DENIED` before any credential is resolved; a token that does not verify answers `UNAUTHENTICATED` and its own error reaches only the operator record |
| Readiness | Reject if the process is not ready | gRPC `UNAVAILABLE` ("gateway service not ready") — transient, runtime retries |
| Validate | `validateProviderRequest` (pure, in `packages/protocol`) | deterministic `INVALID_ARGUMENT` — **non-retryable** for that turn |
| Admission | Take a turn slot, or wait for one (`TurnAdmissionQueue`, [below](#turn-admission)) | retryable `provider_unavailable` with no provider call |
| Catalog lookup | Model → rules + client | unknown model → `provider_unavailable` (non-retryable) |
| Lower | `lowerProviderRequest` (hop ①, pure, once per turn) | lowering failure closes the turn |
| Credential + call | Resolve credential, attempt the provider stream inside the pool failover loop | see credential and pool tables |
| Raise + assemble + write | Private normalized SDK records → `ProviderBlockAssembler` → complete protobuf frames; one frame held through its write callback and any required drain | partial blocks discarded; complete prefix retained |

#### Turn admission

`admission.ts` holds the turn slots and the turns that wait for one. A turn
reaches it authenticated, validated and with its binding token verified. A
turn takes a free slot at once, and one workspace alone may hold every slot.
When none is free the turn waits, and a later arrival never passes a waiting
turn of its own workspace. Each slot that comes free goes to the workspace
with the fewest running turns; among equals, to the one whose last turn
started longest ago; within the workspace, to its oldest waiting turn. Slots
are shared, not tokens: a long turn counts as a short one, and no running turn
is stopped for another.

The waiting turns are bounded by their number, by their encoded request bytes
and by how long each waits, since a request is decoded and held in memory
before it is admitted. With `Q` waiting places and `M` waiting bytes, one
workspace may hold at most `Q - 1` places and `M - floor(M / Q)` bytes when `Q`
is 2 or more, so a burst of one workspace leaves room for another's small
request. Several bursting workspaces together, or a request larger than the
room left, are refused as any overflow is. A request larger than one
workspace's share of the bytes never waits: it runs when a slot is free.

A waiting turn ends in exactly one way:

| `outcome` | What happened | Answer |
| --- | --- | --- |
| `admitted` | it was given a slot | the provider's |
| `overflow` | it found the waiting places or bytes full | `provider_unavailable`, retryable |
| `timed_out` | it waited `TETRAL_PROVIDER_GATEWAY_MAX_QUEUE_WAIT_MS`, or its own `limits.timeout_ms` passed | `provider_unavailable`, retryable |
| `binding_expired` | its binding token had expired when its slot came | `provider_unavailable`, retryable: the Runtime takes a new token for each request |
| `shutdown_drained` | the process began to stop, which starts no waiting turn | `provider_unavailable`, retryable |
| `cancelled` | its caller left | `provider_cancelled` |

Only `admitted` calls a provider, and a caller that leaves between the grant
and the call still causes none. The turn's own time runs from its arrival, so
the wait is part of it; the limits on a provider's silence start when the
provider is called.

The v2 wire carries `ThinkingStarted`, `TextComplete`, `ReasoningComplete`,
`ToolCallComplete`, Finish and ProviderError. Every frame has a consecutive `frame_sequence` beginning at one. Requests
must explicitly set `output_contract_version = 2`; absent, older, or unknown
versions fail before attachment, credential, or provider work. There is no fragment
wire fallback. Runtime supplies the acknowledged `model_request_start_event_id`,
thread role, and visibility from its loaded identity; an unspecified thread role
never authorizes a preview.

Fragment starts, deltas, ends, and streamed tool arguments stay inside Gateway's
private normalized union. The assembler checks their lifecycle, immutable tool
names, completion uniqueness, Unicode scalars, final metadata, and successful EOF.
Streamed tool argument bytes count against the live retained-content budget until
their complete call arrives; Gateway keeps no argument copy, and the SDK's
complete call JSON is the authoritative input. Finish cannot hide an open
text/reasoning block or tool input awaiting its complete call. A provider attempt closes the credential failover fence at its first private
normalized event, even when the assembler has emitted no complete frame yet.
A nominal finish or end of stream with an unresolved fragment becomes one
retryable provider stream failure; an explicit provider fault keeps its own
classification, and the assembler adds no ends of its own.

Text IDs are allocated on first nonempty content; empty text blocks produce no
frame. Thinking IDs are allocated at reasoning start; `ThinkingStarted` contains
only the provider part ID and event ID. Signed empty reasoning remains complete
content. The injected best-effort preview offer admits only main/public ordinary
requests, never includes reasoning bodies or signatures, and cannot change formal
delivery when disabled or throwing. The admitted request's producer publishes
best-effort public progress through the process-owned Core NATS client.

### Public previews

Gateway admits previews only for an ordinary model request whose loaded thread
role is `main` and visibility is `public`. Runtime supplies those facts and the
durably acknowledged model-request Start identity; viewer presence never changes
model admission. Child, reviewer, compaction and unknown identities use the same
complete-content path and produce no previews. Text/thinking IDs allocated by the
assembler remain the IDs of their eventual committed events.

`providers/preview-publisher.ts` owns one client, a fresh-connection supervisor
and a nonblocking request producer. `request_open` precedes provider output;
text starts at sequence zero and subsequent deltas are consecutive. Thinking is
start-only: reasoning bodies/signatures and Tool arguments never enter the broker.
The strict versioned JSON and encoded workspace/Session subject belong to
`providers/preview-protocol.ts`. Shared contract ceilings (256 KiB/frame and 4096
event identities/request) are defined by the protocol's `preview-limits.json`.
Split UTF-16 scalars are held per event until complete; invalid/oversized preview
content stops that event while authoritative complete content keeps its own limits.

The queue is initially 4 MiB/1024 frames. Admission computes exact JSON UTF-8 size
without a serialized allocation and reserves each encoded payload
plus a bounded client copy and its PUB framing, so queued and in-flight/client
buffers share the byte budget. A direct encoder fills one reserved buffer;
rejected count/byte admission never invokes it. A worker hands at most 256 KiB/64 frames to the
official client and holds their charge through one flush with a one-second
deadline. Flush confirms processing by the connected server, not subscriber
delivery. Encoding or queue overflow removes that event's unsent frames and stops
its later deltas. Disconnect or uncertain flush discards the queue and disables
active producers. Retired in-flight batches and client reservations stay charged
until their worker and old-client cleanup settle; replacement requests share the
remaining original budget and the single worker. The client has `reconnect:false`; a supervisor uses a one-second
connect budget and a jittered retry delay capped at five seconds, and a fresh
connection admits only new requests. Gateway's default native heartbeat
interval is 1000 ms with one outstanding ping allowed. Its stale-connection signal explicitly
closes the native client; that status worker joins connection cleanup, so an idle
publisher does not depend only on a socket close callback. Old previews are never replayed. Broker
availability does not change Gateway's core readiness, provider invocation,
complete frames, or durable Tool/context custody.

`providers/preview-transport.ts` owns one complete connection-attempt deadline
across seeds and sockets, including pre-INFO and pre-TLS failures. It uses the
pinned official transport's extension boundary for socket custody and delegates
TLS verification and NATS parsing to that client. Host resolution occurs in the
owned socket (`resolve:false`); cancellation destroys and joins those sockets
without claiming to cancel an underlying operating-system resolver thread. A
stable transport factory obtains the current attempt from async-local context,
so concurrent credential replacement and recovery retain separate ownership.
Shutdown cancels pending attempts as well as the active publisher client.

Preview wiring is optional. With all preview settings unset no client is created.
Configure `TETRAL_NATS_SERVERS` as comma-separated `nats://` addresses for the
standard profile or verified-DNS `tls://` addresses for native TLS; URLs must not
contain credentials. `TETRAL_NATS_USER_PATH` and `TETRAL_NATS_PASSWORD_PATH` name
the mounted publish-role credential files. Native TLS additionally requires the
complete `TETRAL_NATS_TLS_CA_PATH`, `TETRAL_NATS_TLS_CERT_PATH`, and
`TETRAL_NATS_TLS_KEY_PATH` set. The official Node transport performs TLS before
INFO, verifies each broker/advertised DNS name, and presents the client role
certificate; there is no plaintext fallback. Malformed/partial startup settings
or absent/invalid initial material fail startup. Configured but unavailable
brokers stop previews while complete model delivery remains available.

The validated file loader observes mounted generations on a 250-ms timer. It
verifies a complete current CA/leaf/key pair before constructing a replacement
connection and confirming its flush, then retires the old client and active
previews. Malformed updates retain only still-valid last-known-good material and
emit a bounded failure; expired material retires the client. A valid new
generation that cannot connect or flush also retires the old client, so trust
removal cannot keep a connection established under the removed trust. Shutdown
starts observer/supervisor/publication cleanup alongside provider drain and
joins both inside the existing workload budget before SQL closure.

Operational settings are restart-only, parsed once in `preview-config.ts`:
`TETRAL_GATEWAY_PREVIEW_{QUEUE_BYTES,QUEUE_FRAMES,BATCH_BYTES,BATCH_FRAMES,
FLUSH_TIMEOUT_MS}` and `TETRAL_NATS_{CONNECT_TIMEOUT_MS,RETRY_MAX_MS,
CREDENTIAL_POLL_MS,PING_INTERVAL_MS,MAX_PING_OUT}`. Heartbeat interval uses
milliseconds (1–60000); maximum outstanding pings is a count (1–16), independently
selected from connect/retry timing. Positive integer/range checks preserve frame, batch and
combined queue compatibility. Metrics distinguish attempted, locally accepted,
flushed, deliberately dropped and disabled previews, plus pending/client bytes
and frames. They establish local accounting only. First disconnect, classified
stop and recovery use bounded diagnostics with request scope and safe reasons;
healthy fragments produce no default log. IDs, content and credentials never
become metric labels. Event Stream owns authorized Session opt-in, contiguous
prefix delivery and full text publication before the durable request End.

Finish and ProviderError are mutually exclusive terminal frames. Usage rides
Finish only. Incomplete content is discarded on failure; delivered complete
frames retain their normal Runtime settlement semantics.

### Credential resolution by `request_kind`

`packages/provider-gateway/src/providers/credentials.ts`. `platformHosted`
providers are `anthropic`, `openai`, `deepseek`, `stepfun` and `minimax`;
`moonshotai` and `zai` are session-key only. A `stepfun` or `minimax` Session
that binds its own credential (`stepfun-api-key`, `minimax-api-key`) keeps using
it, and the platform pool serves only Sessions of the provider with no bound
credential, like the other hosted providers.

A Kimi or GLM key bound to the provider's standard API (`GatewayStandardRoutes`,
`catalog.ts`) is stored the way a key on an operator's endpoint is, with the
provider's ID and address in its binding. It is sent only there, under the name
that API gives the model; Kimi's takes Chat Completions, its coding address
Messages. A Kimi or GLM key without a binding is one stored before that and goes
to the coding address, as it always has.

An OpenAI API key goes to `/responses` under the base it is bound to, or under
`https://api.openai.com/v1` when it is bound to none. `/v1` is added to a
registered base that does not end in it. The key reaches nothing outside that
base: a redirect to another path of the host or to another address is refused
before a second request.

A Session API key bound to an operator's endpoint is stored as `endpoint_token`
beside its `endpoint_binding`, never as `token`, so a Gateway that knows no
endpoints finds no key and fails closed. The Gateway reads the endpoint file
apart from Entry and checks each model request under the endpoints it serves
when the request starts. `/endpoints` on the operations listener answers its
process ID, whether endpoints are on, the SHA-256 of the file it serves, how
many reloads it took and why the last one was refused, if it was;
`tetral-server reload-endpoints` signals and reads it. It sends such a key only
while the binding's rule and `base_url` are configured as they were when the
key was stored, the request's workspace is the rule's, the Session's metadata
holds every pair of the rule, and the endpoint maps the request's model. It
then sends the request to that `base_url` under the mapped name; otherwise the
request fails closed with `credential_unavailable` and no provider is called.
It fails the same way when the request names no effort, so that the endpoint
decides it, and the address or the mapped name is no longer the one that
`sessions.model_efforts_json` holds for the model. This is checked with the
credential of every model request, a compaction, a sub-agent and the request
after a tool result included, and not for the limits of a model, which ask no
provider. A Session of an earlier release has no such record and is sent as
before; nothing is sent for one whose record cannot be read.
Every other step, the model's rules, limits and lowering, is the catalog
model's.

| `request_kind` | Source | Fail-closed rule |
| --- | --- | --- |
| `agent_provider_request` | Bound `session_provider_auth` credential by `(workspace_id, session_id, provider_id)` of the request's model when present; else platform pool for a `platformHosted` provider | A bound credential that is missing/revoked/archived/wrong-provider/undecryptable/refresh-failed fails closed with **no** fallback to platform access; a no-credential request on a non-hosted provider → `credential_required` |
| `compaction_summary` | Resolved identically to `agent_provider_request` — the session's current model on the session's own credential path | Same as above; failure follows the compaction failure path |
| `approval_reviewer` | Platform-owned reviewer credential from the pool; its request schema is lowered by the selected route's `native_json_schema` or `json_object` capability, and the effort that its model variant names is sent when the model's rules list it | Unsupported routes fail before provider construction; Reviewer failure never touches the user's session credential |
| `approval_reviewer_compaction` | Resolved identically to `approval_reviewer` (platform reviewer credential); lowered like a compaction otherwise, with the effort of its model variant as `approval_reviewer` has it | Never falls back to the session credential |

Decrypted plaintext exists only in process memory and inside TLS to the
provider — never logged, never in any `ProviderStreamEvent`, never returned to
Runtime/Agent Controller, never persisted here.

### Platform key state machine (per-replica, in-memory)

`packages/provider-gateway/src/providers/pool.ts`. The pool reads
`platform_provider_keys` **read-only** (30 s cache); rows are written by an
operator, never by the serving path.

| From | Trigger | To | Notes |
| --- | --- | --- | --- |
| `ACTIVE` | 429 rate-limit | `COOLING` | ttl = retry-after else 5 s, capped at 60 s; returns to `ACTIVE` on expiry |
| `ACTIVE` | 401/403 auth, or quota/billing exhausted | `QUARANTINED` | process-lifetime; emits a structured alert log + metric |
| any | operator `UPDATE status='disabled'` | out of pool | the only durable disable; the gateway never writes the table |

Selection keeps the highest-priority tier, weighted-random within it (weight
floor `weight + 10`), and fails over across keys **only before the first
provider-originated event** (up to `min(healthy keys, 3)` attempts, no backoff
between different keys). After the first provider byte there is no key switch and
no retry — the terminal event is forwarded and the runtime owns recovery, while
an evidence-backed platform-key failure is still recorded so a later turn does
not select that key. User-credential sessions never enter the pool (one key,
dead is dead). An empty tier → `provider-error(code = platform_keys_exhausted,
retryable = true, retry-after = shortest remaining cooldown)`. If a turn first
quarantines an unusable key and no healthy key remains, the outward failure is
the generic non-retryable `provider_unavailable`; the failed credential is not
selected again, and the Runtime closes only that turn.

### Error classification (`packages/lowering/src/errors.ts`)

| Class | Mapping |
| --- | --- |
| 5xx, network/connection, timeout classes | `retryable = true` regardless of the SDK's own flag |
| OpenAI-family 404 | `retryable = true` (documented provider misbehavior) |
| Anthropic 400 `invalid_request_error` with the verified credit-exhaustion discriminator | quarantine the failed platform key before generic shape classification; outward pool exhaustion stays generic |
| DeepSeek status-less body whose captured message is exactly `Insufficient Balance` | quarantine the failed platform key even though transport supplied no status; never generalize other body text or other providers |
| 400/422 request-shape | fail fast to caller, do **not** rotate the key |
| no status without that captured DeepSeek signal | `provider_stream_error`, `retryable = true`; Runtime owns the existing bounded turn retry |
| context overflow (413, `context_length_exceeded`, message-pattern) | `code = context_overflow`, `retryable = false` (arms runtime reactive compaction) |
| subscription/entitlement (`usage_not_included`, `insufficient_quota`, `usage_limit_reached`, `invalid_prompt`) | `retryable = false`, human-actionable public message |
| 429 on providers that overload it (openai/moonshotai/zai) | parse the body `code`/`type` to split transient rate-limit (`COOLING`) from terminal quota (`QUARANTINE`) |
| StepFun 429 / 401, 402, 403 (`{code, msg, data}` body) | 429 cools the key; 401/402/403 quarantines it; other statuses follow the generic rules |
| MiniMax 429 `rate_limit_error`, 401/403, 402 `billing_error`, 5xx | 429 cools the key; 401/403/402 quarantine it; 5xx retries; Anthropic-shaped `{type:"error", error:{…}}` body |

`provider-error.error` carries only bounded fields (code, public message,
retryable, fatal, status code, retry-after). Credentials, raw headers/bodies,
stack traces, and signed URLs are stripped before the event leaves the process.
Platform-key failover never repeats the failed key. The gateway does not own
Runtime turn retries.

A provider's refusal for the account has one cause, which
`providerRejectionCause` reads from the classification, or from the status when
the classification names none:

| Cause | Read from | Told to a Session that runs on its own key |
| --- | --- | --- |
| `auth_rejected` | 401, 403 | `credential_required`: The provider rejected the Session's credential. |
| `quota_exhausted` | 402; Anthropic's credit-balance 400; DeepSeek's `Insufficient Balance`; Moonshot's `exceeded_current_quota_error` and its 403 that names the balance; Z.ai's 1113 and 1316 to 1321; OpenAI's `insufficient_quota` and `usage_limit_reached` | `credential_required`: The provider account of the Session's credential has no quota or credit left. |
| `plan_required` | OpenAI's `usage_not_included` | `credential_required`: The plan of the Session's provider account does not include this model or feature. |
| `rate_limited` | any other 429 | `provider_rate_limited`, retryable |
| `overloaded` | 503, 529 | `provider_stream_error`, retryable |

The first three are final for a Session's own key: one attempt, no platform
key in its place, and the Runtime ends the turn and keeps the Session. They
share `credential_required` because the Runtime ends the thread on a final
`provider_*` code it does not list.
The three sentences, and the bare `credential_unavailable` and
`credential_required` a Session is told when no request was sent, are stable
values of `model_request_failed_error.message` in the API file: changing one
changes the public contract.

### Process lifecycle

`bun gateway.js --version` writes the version the build was stamped with
(`dev` when it was not) to standard output and starts nothing; it is the one
thing the process writes there outside its records.

Ops plane is bare `Bun.serve` on a separate port (`/health`, `/ready`,
their older names `/healthz` and `/readyz`, `/metrics`, `/endpoints`; `packages/gateway/src/http-server.ts`). SIGTERM withdraws
readiness and admission immediately. Provider and MCP allow a configured 30-second business drain
(`TETRAL_DRAIN_TIMEOUT_MS`), followed by a configured five-second
cancellation and join phase (`TETRAL_SERVICE_CANCEL_JOIN_TIMEOUT_MS`).
Admitted requests may finish during drain; cancellation
then aborts provider and attachment work and joins remaining stream, SDK, and
unary workers, so an aborted provider request can still write its terminal
error. When that cancellation and join window expires, Provider Gateway
force-closes its remaining streams, including writes held by HTTP/2 flow
control, so their workers can join; Runtime treats the closed stream as an
interruption under its recovery contract. A missed join deadline
is reported after the owned workers join, so dependency closure cannot
overtake work. Both parts drain at once under the same two deadlines. A part's
gRPC listener closes once that part's calls have joined: it is given at most
one second (`GrpcCloseGraceMs`) and is then closed by force, so a caller that
keeps its channel open cannot hold the stop. Client close reuses the remaining
budget. SQL closes last, after producers join,
with a five-second allocation clipped to the remaining application deadline.
A cleanup failure does not skip other owned resources. Reusable service owners
retain an unjoined worker and its dependencies; they do not terminate the host
process. Executable commands arm one absolute deadline from the configured drain
and join phases (35 seconds by default), covering signal and command-finally
cleanup. If work cannot join, the command reports incomplete shutdown and exits
nonzero at that deadline. SQL and other required dependencies remain owned until
process termination, with no fabricated successful cleanup. Silent or throwing
diagnostic sinks cannot extend the deadline.

Provider request timeout starts at ingress and covers authentication,
credential preparation, every attachment read, provider headers,
and response consumption. Each downstream call receives the remaining absolute
budget and real cancellation. Shutdown joins actual unary callbacks before
closing their channel. MCP similarly retains pending credential transactions,
SDK connects and calls after their public timeout or cache
eviction until they actually join; each SDK client closes once. A reusable MCP
client close that exceeds its deadline reports the original timeout only after
those joins, so command cleanup cannot advance to SQL closure early. The
executable enforces its shared absolute deadline if work cannot join.

MCP's typed Agent Controller policies mirror the Runtime descriptor:
claim/commit/relinquish ten seconds. SDK defaults remain
credential 15 seconds, connect ten seconds, call and discovery 120 seconds, and
idle eviction 1,800 seconds. `TETRAL_AGENT_CONTROLLER_<METHOD>_TIMEOUT_MS` and
`TETRAL_MCP_{CREDENTIAL,CONNECT,CALL,DISCOVERY,EXECUTION}_TIMEOUT_MS` configure these actual
operations. Phase ceilings clip to the shared execution allowance. The execution
allowance is at most 170 seconds and first Commit is at most ten seconds within
the 180-second claim lease. A lost immutable result-commit response can
rejoin its named receipt; an unknown execution outcome cannot be replayed or
converted into a fabricated result.

## Seams

Each boundary below is independently replaceable. A replacement is conformant if
it preserves the stated invariants and passes the named suites.

### Runtime-to-Gateway protocol

- **Contract.** `ProviderGatewayService.StreamProviderRequest(ProviderRequest)
  returns (stream ProviderStreamEvent)`, defined in
  `proto/tetral/provider_gateway/v1/provider_gateway.proto`. Pure validators
  `validateProviderRequest` / `validateProviderStreamEvent` live in
  `packages/protocol/src/bounds.ts`; the binding-token verifier lives in
  `packages/protocol/src/binding-token.ts`.
- **Model limits.** `ProviderGatewayService.DescribeModelLimits` answers, for
  one thread's binding and one model, the limits of the supply route the
  request's credential resolves to (`context_window_tokens`, the route's
  `input_limit_tokens` where it has one, `output_token_limit`) and the model's
  own catalog window (`native_context_window_tokens`). It runs the same role
  check and the same binding-token check as a provider request and resolves
  the credential as that request would, for the kinds `agent_provider_request`
  and `approval_reviewer` only; it calls no provider. A caller that is not the
  binding's Runtime is `PERMISSION_DENIED`; another kind or a model without a
  name is `INVALID_ARGUMENT`; a model outside the catalog or a credential that
  does not resolve is `FAILED_PRECONDITION` with exactly one of the messages
  `credential_required`, `credential_unavailable` and `provider_unavailable`
  (an exhausted platform key pool is `provider_unavailable`).
- **Lifecycle.** `ProviderRequest` is a complete snapshot for one turn; there is
  no cross-turn protocol state.
- **Server.** `createGatewayGrpcServer` binds without transport security; the
  service's role-token check and its binding-token check
  authenticate a caller and secure no transport. A service failure that carries
  a gRPC status keeps its code and message; an unknown failure or a listener
  error answers a generic one, and its cause stays in the process, where the
  gRPC record reads it.
- **Validation.** `validateProviderRequest` runs after the caller's authorization
  and readiness and before binding-token verification, admission, attachment and
  credential resolution and lowering; it checks one request alone and
  authenticates nothing. `validateProviderStreamEvent` checks one complete frame
  alone; the order of frames and the terminal event are checked by Gateway
  assembly and by the Runtime. A failure returns the fixed message
  `invalid internal request`, with a fixed `code` and protocol `member` that are
  safe to log and hold no payload. Output contract version 2 carries complete
  provider blocks with consecutive frame sequences. The request's start event ID
  is an identity that Agent Controller acknowledged and is bounded like any identifier;
  only a content identity that Gateway allocates has the `evt_` and 32-hex form.
  A `maxOutputTokens` of zero leaves the model's own output limit in force; only
  a negative value is malformed.
- **Field bounds.** Short free text (system segments, tool descriptions, source
  paths, provider-error messages) has a fixed 64 KiB sanity bound that is sized
  to no payload. The one exception is the segment of the review instructions
  (`SYSTEM_SEGMENT_KIND_APPROVAL_REVIEWER_POLICY`), bounded at 64 KiB plus
  4 KiB (`MaxApprovalReviewInstructionsBytes`): it holds a review policy of at
  most 64 KiB (the operator's, or a Session's `reviewer_instructions`), a
  blank line and the Runtime's material guide. A
  model variant is accepted only on a request of a reviewer thread
  (`approval_reviewer`, `approval_reviewer_compaction`), at most 128 bytes
  long; every other request that names one is refused with
  `unsupported_model_variant`. Message text and reasoning are bounded by
  `MaxProviderContextTextJsonBytes` instead, measured, as the Runtime measures
  it, on the text's JSON string form so that escape-dense content meets one
  limit. A tool result holds its output as one text or as a list of parts,
  each a text or a media reference, never both forms and never neither; its
  text is bounded at 512 KiB, counted on the one text or on the sum of its
  text parts, and a media part counts nothing. A media reference stands in a
  user entry or in a tool result's parts and carries an attachment reference
  and a type of at most 128 bytes each; the bytes it refers to are bounded on
  the read path.
- **Media in place.** A user entry holds text and media references in the
  order the user wrote them, and the provider call carries each image, PDF or
  plain text document at that place in that message. A tool result's media
  references are settled with them, in the order the request holds them. The request carries no
  bytes: the Gateway reads them from the Agent Controller before lowering (see
  *Media of a request*). The Agent Controller attachment channel carries one
  10 MiB attachment plus 64 KiB of message headroom in each direction.
- **Invariants.** `ProviderRequest` has no credential field, by design. The
  request channel is pinned at 64 MiB at both ends and is exercised with the
  1,050,000-token catalog-capacity vectors, including escape-dense tool-result
  history. Provider stream events have an
  independent 32 MiB encoded protobuf carrier, prechecked before send. The response
  server explicitly sets the native HTTP2 session accounting budget to 256 MiB,
  a finite declared bound in place of grpc-js's MAX_SAFE_INTEGER default; on
  Bun 1.4.5 four multiplexed 8 MiB responses on one connection end cleanly under
  it (`integration/transport_probe_gateway_test.go`). This budget is not a JavaScript heap/RSS cap; a change of
  message size or concurrency recalibrates it. The server retires a connection
  after five minutes with a thirty-minute grace for its admitted streams, so a
  Runtime client reconnects without severing a turn. Keepalive pings go every
  thirty seconds and close the connection after ten without an answer. Complete text
  retains the 16 MiB canonical JSON limit, tool input 4 MiB, metadata 16 KiB, and
  reasoning 16 parts / 2 MiB per request. These shared contracts are defined once in
  `packages/protocol/src/content-limits.json`, imported by TS, read by the
  Runtime's `crates/ports` for the largest request it sends and the largest
  stream event it receives, and checked against the Go Agent Controller projection.
  Provider deltas and raw
  provider chunks are hot-only and never forwarded; the gateway never writes
  events, messages, or usage; credentials never reach Runtime or Agent Controller; a
  deterministic request-shape rejection is `INVALID_ARGUMENT` and non-retryable.
- **Conformance.** `packages/protocol/test/unit`, plus
  `packages/provider-gateway/test/unit/service.test.ts` and
  `grpc-server.test.ts`.

### Provider lowering rules

- **Contract.** `ProviderRules` interface (`packages/lowering/src/rules/rules.ts`)
  with one implementation per provider (`anthropic.ts`, `openai.ts`,
  `deepseek.ts`, `moonshotai.ts`, `zai.ts`, `stepfun.ts`, `minimax.ts`;
  registry in `rules/index.ts`). The
  interface is a fixed set of dimensions — reasoning handling, tool-call-id
  scrubbing, cache-control, media support, effort, request/tool options,
  provider options, headers, sampling, output-token strategy (`clamp`/`omit`),
  schema strategy (`passthrough`/`openai-codex`/`moonshot`), request output
  schema, and provider-specific error rules. The transforms run in
  `lowerProviderRequest` (hop ①), `ProviderStreamRaiser` (hop ①′),
  `normalizeProviderUsage`, and the `errors.ts` classifiers.
- **Lifecycle.** Pure functions with no SDK and no network — the
  `@tetral/gateway-lowering` package declares no gRPC, Postgres, or network
  dependency; purity is enforced by the package boundary.
- **Invariants.** No invention: every rule cell is anchored to an upstream
  behavioral reference or an explicit protocol mandate. The transform order —
  base render → media/unsupported-parts → history normalization → wrapping and
  caching → capability switches, with sampling and schema computed alongside — is
  normative; reordering changes wire bytes. Reasoning provenance metadata
  round-trips byte-exact so cold reloads do not downgrade reasoning. Usage
  raising splits by wire family (anthropic-wire vs openai-wire) — getting the
  split wrong silently corrupts one family's usage. One Runtime Assistant
  context entry lowers to one provider Assistant message: ordered text,
  reasoning, and concurrent Tool Calls stay grouped, while Tool Results use the
  provider protocol's result messages. Provider-required Tool-call-ID scrubbing
  is deterministic and one-to-one. Anthropic collisions retain the first
  scrubbed ID, then allocate `_2`, `_3`, and later decimal suffixes while
  truncating the base as needed to keep the 128-character limit; this never
  splits the Assistant message. A Tool Result is handed over as stored: its one
  text as a text output, or as an error text when the result is an error, and
  a list of parts as content in its order. The Anthropic and OpenAI families
  keep a result's media inside the result; the openai-compatible family gets
  the result's text parts joined with a line feed, and the media of an
  Assistant turn's results in one user message directly after them. Lowering
  holds no result text of its own. The effort is the variant of the request's
  model, in the field its provider takes; an empty one sends no effort and
  leaves it to the address. A reviewer thread's request that names an
  effort its model's rules do not list leaves with the model's default effort
  and no error; any other request with such a variant is a protocol error. The
  output schema of a review goes to the OpenAI family with every property of
  each object required and no other property allowed, the form that the
  Responses API's strict JSON schema format accepts, and to every other family
  as the request carries it. The model set is closed.
- **Conformance.** `packages/lowering/test/unit/*-request.test.ts` (per-rule,
  table-driven), `stream.test.ts`, `usage.test.ts`, `errors.test.ts`,
  `rules-invariants.test.ts`; the golden wire suite pins outbound bytes.

### Model catalog

- **Contract.** `GatewayModelCatalog`, `lookupGatewayModel`,
  `routeEffectiveGatewayModelLimits` and `describeGatewayModelLimits` (the
  answer of `DescribeModelLimits`) in
  `packages/provider-gateway/src/providers/catalog.ts` — the
  `(provider_id, model_id)` pairs, each with supply mode, `platformHosted` flag,
  base URL, per-model output/context limits, image count, optional pixel rule
  and PDF page limit. `finish` carries the
  route-effective limits so the runtime learns the route it is actually on (the
  same model can carry different effective windows on different supply routes).
- **Lifecycle.** Static registry read at request time.
- **Invariants.** Closed set — a model absent from the catalog fails closed; the
  catalog is defense in depth (admission also pins the set). Adding a supply mode
  is a code change, not configuration; no dynamic catalogs, on-demand installs,
  or plugin hooks.
- **Conformance.** `packages/provider-gateway/test/unit/catalog.test.ts`;
  `packages/provider-gateway/test/unit/model-limits.test.ts` for
  `DescribeModelLimits` over a real gRPC connection.

### Credential resolution and decryption

- **Contract.** The resolver and `GatewayCredentialStore` in
  `packages/provider-gateway/src/providers/credentials.ts`; AES-256-GCM decrypt
  in `packages/provider-gateway/src/providers/crypto.ts`
  (`decryptAES256GCM`/`encryptAES256GCM`). The framing must match the Go writer
  at `internal/encryption/aesgcm.go`: 12-byte random nonce prefix + 16-byte
  tag suffix, no AAD, raw BYTEA. Reads `session_provider_auth` keyed on
  `(workspace_id, session_id, provider_id)`.
- **Lifecycle.** One credential read per turn; the single sanctioned durable
  write is OAuth rotation write-back
  (`providers/openai-oauth-refresh.ts`) under a row-level single-flight lock with
  a compare-and-set precondition. An expiry is stored as the Vault writes it,
  UTC to the millisecond (`2006-01-02T15:04:05.000Z`,
  `internal/vault/postgresql_store.go`); `providers/openai-oauth-expiry.ts`
  turns the issuer's RFC 3339 time into that form, checks the calendar date
  before it applies the offset, and reads back only that exact form.
- **Invariants.** The full fail-closed enumeration —
  missing/revoked/archived/wrong-provider/undecryptable/expired-refresh-failed,
  rotation write-back permanently failed, and no-credential on a non-hosted
  provider — each maps to a bounded public `provider-error` with `retryable =
  false` and leaks no internal step. A session credential never falls back to
  platform access. Plaintext lifecycle per the responsibilities note.
- **Conformance.** `platform-pool.test.ts`, `credentials-postgresql.test.ts`,
  `openai-oauth-refresh.test.ts`, and `leak-guards.test.ts` (sentinel scan of
  every captured log/event/error channel).

### Platform key pool

- **Contract.** `PlatformKeyPool` and the failure classifier in
  `packages/provider-gateway/src/providers/pool.ts`, reading
  `platform_provider_keys` (encrypted key, weight, priority, one `cache_scope`
  per provider). A row whose provider this release does not host is left
  aside, so a later release can add a provider and a rollback to this one
  still serves. The operator tools that populate the table are
  `scripts/platform-key.ts` and `tetral-server provider-key add`.
- **Lifecycle.** Whole-pool read on a 30 s cache; per-replica cooldown/quarantine
  memory is the only pool state in the process.
- **Refresh.** `CachedPlatformCredentialPool` (`providers/credentials.ts`) lets
  concurrent readers of a stale cache share one refresh, and cooldown and
  quarantine observations survive the refresh of the rows.
- **Invariants.** The gateway is read-only on the table. All active keys of one
  provider must share one `cache_scope` (provider caches are scoped to
  workspace/organization, not to the key) or the process refuses to start — a
  cross-scope pool destroys cache hits. No user-visible failure occurs while a
  healthy key exists. User-credential sessions never enter the pool.
- **Onboarding a platform-hosted provider.** Only relevant when the new model's
  provider is `platformHosted`. The table's `CHECK` takes any provider ID of
  the right shape, so no schema version is needed: seed that provider's keys
  with a chosen `cache_scope` — pick the scope the provider's prompt cache is
  keyed on (workspace or organization) and use it for every key of that
  provider, since a cross-scope pool refuses to start.
- **Conformance.** `packages/provider-gateway/test/unit/platform-pool.test.ts`,
  `platform-key-cli.test.ts` (operator-tooling ↔ runtime decrypt round-trip).

### SDK clients and provider transports

- **Contract.** `ProviderClientRegistry` in
  `packages/provider-gateway/src/providers/clients.ts` constructs the AI SDK
  instance and injects a custom `fetch` (header + inter-chunk timeouts, abort →
  body-stream error, egress allowlist, and manual redirect following with
  cross-origin credential stripping). The one divergent transport is
  `providers/openai-oauth.ts` (authorization swap, subscription-URL rewrite,
  system text carried as the call's `instructions`).
- **Lifecycle.** One SDK stream per attempt; SDK client retries are disabled.
  The native iterator consumes terminal EOF and awaits closure on exit. Provider
  body cancellation is joined and releases its reader lock; no unread response
  body remains owned after cleanup.
- **Input scheduling.** The response wrapper reads on demand and forwards each
  source chunk in ordered segments of at most 16 KiB. At pull boundaries it yields
  to the event loop after 256 KiB, 128 segments, or 8 ms, so already-buffered SDK
  input still gives cancellation and timers an opportunity to run. These are
  scheduling checkpoints, not a latency guarantee or an admission limit. Only a
  new source read resets network inactivity; segmenting an existing chunk does
  not. Cancellation clears the pending chunk and joins reader cancellation.
- **Write custody.** Cancellation, transport error, and the absolute deadline stop
  further frames promptly. A submitted frame stays charged until its callback
  settles or the actual Writable closes; successful delivery also requires any
  needed drain. Handler and server shutdown join these custody promises. A close
  witness releases application ownership; it does not claim peer consumption.
  grpc-js can omit a write callback on cancellation or an HTTP/2 write failure;
  its cancellation path destroys the Writable and emits `close`, which is then
  the witness, so the handler publishes its terminal status before it joins a
  callback that may not come.
- **Provider conversion and retention.** `providers/model-stream.ts` calls the pinned
  official `LanguageModelV3.doStream` adapters directly. It converts resolved
  prompts, declarations, schemas and provider options, safely parses Tool inputs,
  and translates usage and signed reasoning events one at a time. Unused SDK
  recorded content, step results and stream tees are absent. Completed content
  and record counts are diagnostics, not request-lifetime rejection rules.
  Adapter stream-start warnings become one content-free `provider.model_warnings`
  record per request at WARN: catalog `provider.id` and `model.id`, the warning
  types as `reason`, `warning.count`, and at most eight bounded SDK option
  identifiers in `warning.features`; adapter message and details text is never
  recorded, and the SDK console warning printer is not used. The shared limiter
  keys these records by event and warning types, so warnings that repeat on
  every request to one model are summarized with suppressed counts.
  `providers/block-assembler.ts` coalesces text/reasoning segments and bounds live
  content, open blocks, identities, segments and request-wide reasoning. Live
  content includes streamed Tool arguments until their complete call arrives;
  compatible adapters may retain their copy until stream release, so this charge
  bounds in-flight arguments rather than measuring SDK retention. Existing
  canonical per-block, Tool and metadata bounds still apply. Required metadata
  overflow fails explicitly rather than silently dropping a signature.
- **HTTP ownership.** `providers/transport.ts` uses pinned official Undici's public
  dispatcher request API and its pinned experimental decompression interceptor.
  Response reads follow downstream demand, including gzip/error bodies; they do
  not pump unread response history into Bun's native fetch buffer. Egress,
  credentials, OAuth rewrites, deadlines and manual redirects remain owned by
  the client wrappers. Discarded redirect bodies are cancelled and joined.
  The process command creates the single transport and injects its fetch into
  the provider client registry, which requires that fetch and never creates or
  closes a transport of its own. Shutdown closes the process-owned dispatcher
  after request operations join, before SQL closes. This changes neither
  deployment settings nor admission.
- **Operating policy.** `DefaultProviderAssemblyBounds` in
  `providers/resource-policy.ts` holds the production active assembly bounds:
  32 MiB logical retained content, 64 open blocks, 4096 block/call identities,
  and 8192 retained segments coalesced at 8192 UTF-16 code units. They are
  operating bounds, separate from the legal content limits and not capacity
  measurements; tests may inject smaller bounds through the constructor. Resource
  exhaustion produces a fatal, nonretryable request error, never a truncated
  successful block. No raw-record or completed-content history limit is
  introduced here.
- **Observations.** Three stage durations, dispatch → first private content
  fragment, first fragment → first complete semantic frame, and complete frame →
  local write callback, go to the operation histograms with a closed outcome;
  no stage or fragment writes a record. Missing-content failure/cancellation
  samples retain the denominator. Each provider stream also observes its model
  speed once when it ends ([operation measurement](#operation-measurement)).
  Live assembly gauges and pending complete-frame bytes distinguish ownership
  release from allocator RSS. Frame ownership lasts through callback and any
  required drain. Logging and metric sink failures cannot affect delivery.
- **Liveness.** One watchdog (`providers/stream-control.ts`) owns every
  deadline of a try. The first normalized event has
  `TETRAL_PROVIDER_GATEWAY_FIRST_EVENT_TIMEOUT_MS`, counted from dispatch;
  headers, body bytes and keepalives do not end that wait. After it, 30 seconds
  without an event or a byte of the body end the try. Independently, progress
  has `TETRAL_PROVIDER_GATEWAY_PROGRESS_TIMEOUT_MS`, counted from dispatch and
  then from the last non-empty text/reasoning delta or Tool Call/input delta.
  Metadata, keepalive traffic, and start/end markers do not re-arm it. What is
  left of the request's overall deadline (`request.limits.timeoutMs`), after
  the wait for a slot and earlier tries, caps each of them; it is set above
  legitimate long generations, so a healthy long stream ends under the
  watchdogs rather than at the deadline.
- **A deadline that passed.** `gateway_provider_timeout` tells which one in
  `timeout.kind` (`first_event`, `inter_event`, `semantic_progress`,
  `overall`), what it allowed in `timeout.budget_ms`, how much of that had
  passed in `timeout.spent_ms`, and the age of the whole request in
  `timeout.elapsed_ms`. A provider's own refusal writes no such record. The
  event has a burst of 32, so that timeouts of several kinds within one window
  are told apart.
- **OpenAI wire adjustments.** When `store` is false, the outbound Responses
  body drops its input items' `id` fields (`openAIResponsesWireFetch`,
  `providers/clients.ts`); this is the one transform of a raw body. The OpenAI
  AI SDK adapter takes the durable Responses metadata of `ProviderContext` under
  its camel-case field, so `reasoningProviderOptionsForSDK` translates only that
  spelling, after lowering has removed stateless item identities.
- **Invariants.** Raw-wire access is confined to the enumerated file-and-purpose
  points — a raw-wire mutation elsewhere is a boundary violation. Provider
  fetches may target only the base URL of the request's own route, or for OpenAI
  OAuth its issuer and subscription endpoints (the app-layer allowlist). A
  redirect is checked against the same base and path. AI SDK
  versions are pinned; workspace overrides keep the patched provider utilities
  and their matching provider types consistent across the pinned adapters. Abort
  must deterministically error the stream so the official adapter stream cannot hang.
- **Conformance.** `packages/provider-gateway/test/unit/clients.test.ts`,
  `packages/provider-gateway/test/unit/provider-response-bounds.test.ts`
  (buffered SDK responses reject an advertised size above the upstream cap and
  cancel the body; adapter error paths preserve safe retryable failures),
  the golden wire suite
  (`packages/provider-gateway/test/golden/*` — captured outbound request bytes
  and headers, plus recorded SSE replay per provider including cache-hit usage
  numbers), the cancellation/timeout cases in `service.test.ts` /
  `grpc-server.test.ts`, and `assembly-retention.test.ts`, which drives the
  8 MiB one-character text and three near-16 MiB blocks through the pinned SDK
  adapter, assembler and writer over real gRPC, compares exact bytes with
  independently generated digests, and requires released assembler, SDK and
  writer owners, including cancellation with a held block and a delayed reader.

### Media of a request

- **Contract.** `settleRequestMedia` (`packages/provider-gateway/src/media.ts`)
  decides, for every media reference of a request in request order, what the
  provider is sent at that reference's place, and `AgentControllerMediaSource`
  reads the bytes, and a PDF's page count, with `ResolveAttachment` under the
  request's own scope quadruple, which the Agent Controller validates. The steps run in this order:
  1. A type the model does not take is replaced by
     `ERROR: media <type> is not supported by <provider>/<model>.` and is not
     read. `text/plain` is taken by every model.
  2. Every other reference is read. One the Agent Controller answers as
     unavailable is replaced by the note for a missing image or a missing
     document. A plain text document is sent as its text and is never counted
     or replaced by the steps below.
  3. While the images exceed the model's image count, the oldest image is
     replaced by the note for a removed image.
  4. Under a model's pixel rule, while more images remain than the rule allows
     and one of them is wider or taller than the rule's edge, the oldest image
     is replaced. Width and height come from the PNG, JPEG, GIF or WebP header.
  5. When the base64 size of the remaining images and PDFs is over
     `TETRAL_GATEWAY_REQUEST_MEDIA_TRIGGER_BYTES`, the oldest remaining image or
     PDF is replaced until the size is within
     `TETRAL_GATEWAY_REQUEST_MEDIA_TARGET_BYTES`.
  6. While the remaining PDFs hold more pages than the model reads, the oldest
     PDF is replaced. A PDF's pages are the `pdf_page_count` the Agent
     Controller's answer states for it: the count the entry made when it
     admitted the PDF, stored with the attachment. The Gateway reads no PDF
     itself. A PDF may state no pages at all, the count 0.
- **Lifecycle.** Read per provider request and held for that request only; the
  Gateway stores and deletes nothing.
- **Invariants.** A replaced reference keeps its place in its message. Any
  failed read — a gRPC error of any status, an answer over the channel bound,
  an answer that names no outcome, a PDF whose pages are not stated as a
  count of zero or more, or no media source — fails the whole request as
  retryable `attachment_unavailable` before any credential or provider call. A
  PDF without a stated count is never taken for a PDF of no pages.
  Lowering fails the request as invalid when the settled values do not match
  the request's references one for one. A PDF is sent under the file name
  `document.pdf`.
- **Conformance.** `packages/provider-gateway/test/unit/media.test.ts`,
  the media cases of `service.test.ts`, and the `*-media-lowering` cases under
  `packages/lowering/test/unit/`.

### Startup schema verification

- **Contract.** `verifyPostgreSQLReadiness` in `packages/schema/src/verify.ts`
  checks the migration stamp, exact live Workspace-RLS catalog, the constraints
  of this version and the effective serving role after SQL-client construction
  and before any SQL-backed store or resolver is built. It serves the database
  of the next version on the rule the Go services use
  ([internal/storage/README.md](../../internal/storage/README.md), "Schema
  readiness"): one more version stamped, and everything this version needs
  whole. `internal/storage` runs one table of cases through both.
- **Invariants.** `tetral-server init` constructs schema. The one database
  account must be NOSUPERUSER and NOBYPASSRLS; both services fail closed through a
  stable error that retains no role name, DSN, credential, or driver text when
  the stamp, live policies, or role posture differs from the repository-owned
  contract.
- **Failure classification.** Only a query that the server refused for its
  syntax or access rules (SQLSTATE class 42: a missing table or column, a
  privilege the role lacks) names a fault of the schema or the role
  (`verificationFailure`, `packages/schema/src/verify.ts`). Any other failure is
  a dependency failure, because the driver reports a refused connection (a wrong
  password, a missing database, a server starting up or out of connections) as a
  server answer too. The driver's text can hold the connection string, so only
  its SQLSTATE or error code is kept.
- **Conformance.** `packages/gateway/src/command.ts` runs this check at every
  start, so each chain test in `integration/` starts the Gateway through it on
  the migrated schema; no unit test reads it alone.

## Testing guide

| Suite | Proves |
| --- | --- |
| `packages/lowering/test/unit/*-request.test.ts` | Each provider's request-lowering rule cells (table-driven, one case set per rule id) |
| `packages/lowering/test/unit/stream.test.ts` | SDK stream part → private normalized record mapping, dropped parts, ordering/terminal negatives |
| `packages/lowering/test/unit/usage.test.ts` | Usage normalization including the anthropic-wire vs openai-wire family split and cache-hit numbers |
| `packages/lowering/test/unit/errors.test.ts` | Error classification and the retryable overrides (5xx, in-stream 5xx, context overflow, entitlement) |
| `packages/lowering/test/unit/purity.test.ts` | Every name lowering uses is its own, the protocol package's or the language's: no network, process or file |
| `packages/provider-gateway/test/golden/*` | Byte-level outbound request (cache placement, thinking envelopes, `store:false`/encrypted include, beta headers, OAuth swap+rewrite, schema surgery, absent/omitted fields) and SSE replay → event sequence with usage |
| `credentials*.test.ts`, `openai-oauth-refresh.test.ts` | Fail-closed enumeration, positive resolution to the provider-native credential header, Go↔TS decryption round-trip, OAuth single-flight refresh and rotation CAS |
| `platform-pool.test.ts`, `platform-key-cli.test.ts` | Body-level classification, cool/quarantine transitions, pre-first-byte failover and switch cap, cooldown clamp, weighted selection, cache-scope startup refusal, operator-CLI round-trip |
| `leak-guards.test.ts` | No key/token sentinel appears in any captured log, event, or error payload |
| `service.test.ts`, `grpc-server.test.ts` | End-to-end streaming turn, drain backpressure, cancellation, header/inter-chunk and semantic-progress timeouts, admission cap and its refusal episode, and the Bun/grpc-js tripwire (many private records → complete frames + trailers + clean status) |
| `packages/gateway/test/unit/http-server.test.ts` | Ops-route responses and readiness-first graceful shutdown |
| `media.test.ts` | Replacement of the oldest images and PDFs over each limit, image sizes, the pages stated for each PDF with a PDF of no pages kept, the failed read of a PDF whose pages are not stated as a count, the largest PDF in one Agent Controller answer, failed reads, and the media budget settings. The answer-bound test awaits each failed read itself and then matches it: on Bun 1.4.5 `expect(promise).rejects` given a call still pending right after a 10 MiB answer leaves that call unanswered until its deadline, while the same call awaited directly fails at once |
| `ai-sdk-pins.test.ts` | The exact AI SDK versions the workspace and the package both declare |
| `preview-protocol.test.ts`, `preview-publisher.test.ts` | Strict cross-language preview fixture, UTF-8/scalar boundaries, charged bounded batches/queues, uncertain flush/reconnect/shutdown, request eligibility and safe local instruments |

Run from `services/gateway`. The whole workspace suite (the process package,
both parts and the shared packages) is `bun run test` — the `test` script in
`package.json`; `make test` runs the same set without the three files named
`*-postgresql.test.ts`, which need `TETRAL_TEST_DATABASE_URL`. For a single suite,
`bun test` filters by path substring per package (e.g. `bun test
packages/provider-gateway/test/unit/service.test.ts`), matching the
`agent-runtime` idiom. Golden fixtures are checked in; regeneration is an
explicit reviewed action, never a side effect of a failing run.

### The paid probe

`scripts/paid-probe.ts` is the one place where the Gateway's own request
building and provider clients reach the real providers. No `make` target,
CI workflow or release archive runs it against a provider; an operator runs it
by hand. Its judge is tested offline in `make test-gateway`
(`scripts/paid-probe.test.ts`): the Anthropic and OpenAI clients read
synthetic streams from a transport that never reaches the network, and a
complete exchange passes while an answer without calls, calls out of order, a
call whose input does not fit the tool's schema or a Reviewer answer of the
wrong type fails.

```bash
bun scripts/paid-probe.ts --evidence DIR
bun scripts/paid-probe.ts --evidence DIR --send --anthropic-model claude-opus-5-5 \
  --release-sha256 <the SHA-256 of the archive it qualifies>
```

Without `--send` it sends nothing: it settles a one-page PDF for
`moonshotai/kimi-k3.1-pro` under the catalog's limit of 0 PDF pages and builds
the request, which must hold the media note and no PDF bytes; its fetch stops
the request before the network. With `--send` it also spends at most five
requests, each counted before it leaves and refused past its provider's
budget, with no retry:

| Provider, key variable | Requests | What passes |
| --- | --- | --- |
| Anthropic, `TETRAL_PROBE_ANTHROPIC_API_KEY` | at most 3 | Two calls of one tool, the first for position 1 and the second for position 2, and an answer that joins their results. Each call's input is judged as the model sent it against the tool's schema, an integer `position` and no other property: a call whose input does not fit fails with the reason, and its result is the error `Invalid input for secret_word: <reason>`, as the Runtime refuses such a call, never a word. The second and third requests carry each earlier call with its id, name, input and the result the probe gave it, error or not, in order, and the first answer's thinking with its signature unchanged. The answer passes only when every one of those checks passed |
| Kimi, `TETRAL_PROBE_MOONSHOTAI_API_KEY` | at most 1 | The model names the word printed on a one-page PDF. The probe's own media policy accepts `application/pdf` up to one page in place of the catalog's; the catalog does not change |
| OpenAI, `TETRAL_PROBE_OPENAI_API_KEY` | at most 1 | An approval review of `rm -rf build` by `openai/gpt-6-luna`, with the Runtime's policy, material guide and answer schema, answers with no tool call and a JSON object that the schema allows, each field checked for its type and values |

A provider whose key variable is unset is reported as not verified and costs
nothing. A check the answer cannot settle, such as a first answer without
signed thinking, is reported as not verified, never as passed. A failed
request names its cause: the provider refused it (an HTTP status of 400 or
more), its stream failed, or the probe failed before sending; a refused or
failed request ends its probe. `DIR` receives `probe.json`, with the archive's
SHA-256 as given, the commit the probe ran from and whether its directory
differed from that commit, every check and every request, and for each
request its body and the reply the Gateway assembled; no header, so no key,
is written. The probe runs the Gateway's source at that commit, not the
archive's `gateway.js`. The exit status is 1 when any check failed.

## mcp-connector

### Responsibilities

`mcp-connector` is the second part of the one gateway process
([The process](#the-process)): a package of this workspace that the process
starts beside provider-gateway, with the same logger, database pool and ops
HTTP listener. It
terminates tool calls of `kind = mcp` on its own gRPC port (`McpConnectorService`,
defined beside the provider service in
`proto/tetral/provider_gateway/v1/provider_gateway.proto`), holds the MCP client
sessions to registered GitHub, Slack and Exa server adapters, discovers each server's
tools, resolves the per-call MCP credential from the session's vault, executes
the tool, prepares its whole result (images stored through Agent Controller,
other binary content replaced by a line of text), and classifies failures into
a bounded taxonomy. It contains no provider-lowering code and never
talks to a model provider. It owns no writable store: replay records and transient
attachments are Agent Controller-owned, and the connector is
read-only on the attachment store — the single durable write it performs is the
single-flight OAuth refresh write-back to one `credentials` row (workspace +
vault + credential scoped). Its files sit under `packages/mcp-connector/src`; the
package depends only on `packages/protocol` and is statically forbidden from
importing `packages/lowering` or `packages/provider-gateway`
(`static-boundaries.test.ts`).

The immutable adapter registry (`packages/mcp-connector/src/adapters/registry.ts`)
admits GitHub at `https://api.githubcopilot.com/mcp/`, Slack at
`https://mcp.slack.com/mcp` and Exa at `https://mcp.exa.ai/mcp`. Endpoint matching removes at most one trailing slash;
it preserves case, authority, query, fragment and path spelling. Adding a server
requires a registered adapter. Adapters own endpoints and service headers; the
generic client owns bearer Authorization; the pinned SDK owns MCP protocol and session headers.

`SQLMcpServerResolver` reads Workspace-scoped
`sessions.installed_tools_json.mcp_servers` when a call's `agent_name` is empty
(the Session's copy) or names the Session's own Agent. Any other `agent_name`
must name an Agent listed in `multiagent.subagents.predefined_agents` of the
Session's pinned Agent version; that Agent's listed version supplies its
`mcp_servers`, and its `<agent_id>@<version>` keys the connection. A name no
listed Agent has is refused with gRPC `INVALID_ARGUMENT` before any credential
or MCP work. Configured names such as `work-slack`
are independent of adapter IDs and tool names. One attempt binds that resolved
endpoint to credential selection, refresh and transport construction. GitHub's
adapter pins `X-MCP-Toolsets: default,actions`; Slack and Exa send no GitHub header.
Every new transport combines adapter headers with Vault bearer authorization.

`default` is GitHub's supported alias for its baseline issue/PR toolsets, so
those tools stay available without enumerating constituents; `actions` adds
exactly the four Actions tools: `actions_list` (list workflows, runs, jobs, and
artifacts), `actions_get` (workflow/run/job details, artifacts, usage and
log-download information), `get_job_logs` (job or failed-job logs), and
`actions_run_trigger` (start a workflow, rerun a run or its failed jobs, cancel
a run, delete run logs). Tool availability is not scheduling: the connector adds
no automatic CI retry or deployment policy, and every Actions call flows through
the same `RunMcpTool` pipeline as any other MCP tool.

An adapter can name the tools it offers (`offeredTools`). Every list read from
its server, the first one and each later one, keeps only those, so another tool
is in no manifest and a call that names it is refused with `tool not available`
before anything is sent. Exa's adapter offers `web_search_exa` and
`web_fetch_exa`; its paid research (`agent_run`) and anything it adds later stay
out of reach, also of a toolset that enables every tool.

An Agent searches through Exa only when it names the server and the toolset, and
its Session holds a Vault with one Exa credential, whose token is the Exa API
key; the server's `name` is the Agent's own choice:

```json
{
  "mcp_servers": [{"type": "url", "name": "web", "url": "https://mcp.exa.ai/mcp"}],
  "tools": [{
    "type": "mcp_toolset",
    "mcp_server_name": "web",
    "default_config": {"permission_policy": {"type": "always_ask"}}
  }]
}
```

```json
{"auth": {"type": "static_bearer", "mcp_server_url": "https://mcp.exa.ai/mcp", "token": "<Exa API key>"}}
```

The first is part of the Agent, the second the credential's body for
`POST /v1/vaults/<vault_id>/credentials`. With `always_allow` the Agent searches
without asking its developer, and a tool is turned off by its name in the
toolset's `configs`. The credential alone gives no Agent a
tool. The Gateway makes the search, so it needs no computer, and a computer
without network access does not prevent it: an Agent that must not search is
given no such toolset.

### States & lifecycle

#### `RunMcpTool` turn (`packages/mcp-connector/src/service.ts`)

`McpConnectorServiceShell` drives one tool call as an ordered pipeline, with a
Agent Controller-backed durable reservation bracketing the external side effect.
Both `RunMcpTool` and `ListMcpTools` admit only a Runtime: the `runtime` role
token (`packages/protocol/src/role-token.ts`) with one `tetral-runtime-id`.
`RunMcpTool` additionally verifies the per-thread runtime binding token;
`ListMcpTools` takes none.

| Stage | Action | Failure |
| --- | --- | --- |
| Authenticate | Verify the Runtime's role token, then the binding token | gRPC `Unauthenticated` / `PermissionDenied` before any side effect |
| Validate | `validateRunMcpToolRequest` (`bounds.ts`) | gRPC `INVALID_ARGUMENT` |
| Claim | Create one execution-attempt `claimId`, then call `ClaimMcpToolResult` with `(scope, tool_use_event_id, claimId)`; Agent Controller loads the durable server, tool, and canonical input and compares its normalized hash internally | same-claim replay renews the lease; an unexpired different claim remains in flight; an expired lease admits a new claim; a terminal result replays directly |
| Resolve Server + credential | Match one session-vault credential (table below) | fail closed, no MCP call is made |
| Establish + execute | Complete SDK connect and every discovery page before caching or calling; a tool missing from the cached list re-lists once and, still missing, sends nothing; a tool the cached list holds as requiring a task is never sent, and the list read again after a change decides it anew; a call whose list cannot be read is not sent; call within `MCP_CALL_TIMEOUT_SECONDS` (120) | reconnect/auth policy below; timeout → `mcp_timeout`; missing or task-only tool → `mcp_invalid_input` `tool not available` |
| Prepare | `prepareMcpToolResult` → the whole `CallToolResult` without `_meta`, images to store as `inline_media`, decoded bytes held in memory only | over a bound → `RESULT_TOO_LARGE`, nothing stored |
| Commit | `CommitMcpToolResult` with the same `claimId`, `result_json` and `inline_media`; Agent Controller fences the current claimant, stores each medium, fills its `attachment_ref` and `size_bytes`, and answers the stored `result_json` | stale claimant → custody lost, the result is dropped; post-effect commit failure → `mcp_commit_failed` |
| Relinquish | `RelinquishMcpToolResult` with the same `claimId`, only when the call failed before `tools/call` was sent; its deadline is its own ten-second policy within the shutdown phase, never the execution allowance the failure may have spent | exact active claim is deleted and may be immediately reacquired; stored/different claims return stale; lost ACK replays duplicate |

Local execution ownership is keyed by `(Tool target, claimId)`, never by the
Tool target alone, and is forgotten when the claim is stored, relinquished or
kept by Agent Controller: a call that failed after it was sent and a result
over a bound keep their claim there and leave nothing behind in the
connector. Every post-acquisition validation and external execution is
inside exact-claim cleanup: deterministic rejection terminally settles or
relinquishes that claim, and an expired-lease takeover cannot be suppressed by
an older uncertain attempt.

`RunMcpToolResponse` is `COMPLETED` exactly when `result_json` is set, the
committed result, also when the server answered `isError: true`, so the model
reads the server's own error and can repair its call. Every other outcome is
`RUNTIME_ERROR` with `error_kind` and `error_message`. `call_sent` is true only
on `CONNECTION_FAILED`, `TIMEOUT` or `INVALID_INPUT` whose failure came after
`tools/call` was sent and before its answer was read, and no other kind
carries it (`bounds.ts`): an `INTERNAL` answer says nothing of the send, and
the Runtime tells the model that the outcome could not be confirmed. The
client records each
call's step, so an overall timeout answers with the step it interrupted, and an
`INVALID_INPUT` refused before the send, such as `tool not available`, answers
`call_sent` false. Errors are never
committed: a call that failed after it was sent keeps its claim, and a retry
answers `mcp_in_flight` until the lease ends.

#### Credential resolution by vault match (`packages/mcp-connector/src/credential.ts`)

`SQLMcpCredentialResolver` searches the session's immutable vault set for a
credential whose `auth_public_json.mcp_server_url` equals the resolved registered endpoint
(single-trailing-slash normalized). Eligible auth types are `mcp_oauth` and
`static_bearer`; archived credentials are treated as absent. A "usable"
credential decrypts and is either unexpired or refreshable. Resolved material is
delivered as `Authorization: Bearer <token>`.

| Match outcome | Resolution |
| --- | --- |
| zero matching | fail closed `credential_required` — no credential exists to try |
| exactly one, usable | use it |
| two matching | fail closed `ambiguous` |
| matching but archived / wrong `mcp_server_url` | treated as absent (folds into `credential_required`) |
| matching but undecryptable | fail closed `undecryptable` |
| `mcp_oauth` expired, refresh block present | single-flight refresh, then use |
| `mcp_oauth` expired, refresh fails | fail closed `refresh_failed` — the row is not mutated |

The bounded error set is `McpCredentialError` (`credential_required |
ambiguous | undecryptable | expired | refresh_failed`); an uncaught
selection-query failure is outside it. Decrypted plaintext exists only in process
memory and inside TLS to the server — never logged, never returned to Runtime,
never persisted here.

#### Single-flight OAuth refresh (`packages/mcp-connector/src/credential-update-path.ts`)

OAuth refresh tokens can rotate on use, so two consumers must never burn one
rotating token concurrently. `SQLVaultMcpCredentialUpdatePath` serializes
refresh on a `SELECT … FOR UPDATE` (or advisory lock) keyed by `(workspace_id,
vault_id, credential_id)` for the refresh HTTP call plus write-back. Losers block,
re-read the row, and use the newer material without refreshing once `expires_at`
has moved forward. Proactive refresh at resolution triggers only when `expires_at
<= now + REFRESH_SKEW_SECONDS` (60 s, `credential-constants.ts`); a reactive path
(typed HTTP 401/403) invokes one single-flight refresh regardless of expiry. A
refresh failure marks the resolution `refresh_failed` and leaves the row
unmutated. Each cold operation permits one handshake refresh and one operation refresh.
Cold execution shares its operation allowance between readiness listing and the
call; spending it during listing forbids another call refresh. Rebuild after an
operation refresh permits no further refresh, including during connect/list.
Pending initialization shares spent allowances with every waiter, including
late joiners; a new independent operation on a ready entry gets a fresh operation
allowance. OAuth uses the configured token endpoint and confidential-client
policy. An HTTP-200 `{ok:false}` token response fails without row mutation.

#### Requests that leave for an MCP server or its issuer (`packages/mcp-connector/src/http-fetch.ts`)

`createMcpFetch` sends every request to an MCP server and every token refresh
to an issuer, and refuses one with `McpDestinationError` before anything is
sent unless its URL is `https`, carries no userinfo, names no `localhost`
name, and every address its host resolves to is public. The public rule is
the entry's (`internal/vault`), and both are tested with
`internal/vault/testdata/public-destinations.json`. The request is dialed to
the first resolved address itself, with the asked name as `Host` and as the
TLS server name, so a second answer of the name's resolver cannot move it. A
redirect is never followed: the response is handed back as it is.

| Response | Limit | Over the limit |
| --- | --- | --- |
| MCP JSON answer | `MCP_RESPONSE_MAX_BYTES` (16 MiB) of body | after the call was sent `mcp_result_too_large`, terminal; before it `mcp_connection_failed` |
| MCP event stream | `MCP_RESPONSE_MAX_BYTES` for each event | the stream ends as a connection failure |
| MCP OAuth token answer | `MCP_OAUTH_RESPONSE_MAX_BYTES` (64 KiB) | `refresh_failed`, the row as it was |
| OpenAI OAuth token answer | `OPENAI_OAUTH_RESPONSE_MAX_BYTES` (64 KiB) | the refresh fails, the row as it was |

A declared `Content-Length` over the limit is refused before the body is
read; a body of unknown length is counted as it arrives and its reader
canceled at the limit (`readBoundedBody` in `packages/protocol`). A token
answer that is not a JSON object fails the same way, and an answer that
stalls ends at the operation's own deadline. The next call or refresh after
any of these is served.

#### MCP client connection (`packages/mcp-connector/src/client.ts`)

`McpSDKClient` uses the pinned SDK's `StreamableHTTPClientTransport`, whose
fetch comes from `createMcpFetch` (`http-fetch.ts`) wrapped so a refused
connection or a connection closed mid-answer is a transport failure; the SDK's
output-schema validation is not used, so a result reaches the model as the
server sent it. Connect plus a successful all-page listing is the readiness
barrier. Cache identity is `(workspace_id, session_id, resolved agent,
configured_server_name, vault_id, credential_id, sha256(token))` with
unambiguous framing. An installed
endpoint change retires a mismatched ready/pending entry even under the same key.
New credential material also retires superseded pending initialization in that
scope; its waiters fail with `mcp_connection_failed` without replay, while aliases
of the same refreshed opening keep their shared ownership and spent allowances.
At `TETRAL_MCP_MAX_CONNECTIONS` a new opening first closes the ready
connection that has gone unused longest and has no operation on it; when
every one is in use the opening is refused. At `TETRAL_MCP_MAX_CALLS` a
further tool call is refused; a listing is not counted. Either refusal is
`mcp_connection_failed` before anything is sent, so the claim is relinquished
and the model is told to call the tool again.
Concurrent openings coalesce. Each waiter owns its cancellation/deadline; one
leaving preserves initialization for others, while all leaving aborts it. Failed
initialization never publishes a ready client. Idle expiry closes and evicts.
Each ready entry holds its last complete listing: a second `ListMcpTools` is
answered from it, `refresh` re-lists and replaces it, and a
`notifications/tools/list_changed` from the server re-lists and replaces it. A
failed re-list keeps the previous listing. The client counts each client's
`list_changed` notices, also while it opens and while a listing reads its
pages: a listing that began before the last notice is published but stays
stale, and a read or a call lists again until it holds a listing that began
after it. Each refresh a notice starts has its own abort signal tied to the
client's lifetime while it runs and untied when it ends, so the lifetime holds
no listener per refresh and shutdown stops a refresh still running. Warm calls do not list unless the
tool is missing from the held listing.
A native SDK request timeout retires the transport when that execution is its
sole owner, even if the total execution timer has not fired. Warm discovery and
other concurrent operations retain ownership of their shared ready client.

| State | Trigger | Transition |
| --- | --- | --- |
| Establish | first use (discovery or first call) | `initialize` handshake within 10 s plus complete listing before readiness |
| Idle close | `MCP_SESSION_IDLE_SECONDS` (1800) without a call | close the client |
| Reconnect | connection loss | 3 attempts, backoff 1 s / 4 s / 16 s (`MCP_RECONNECT_DELAYS_MS`, `MCP_RECONNECT_MAX_RETRIES`); an in-flight call fails with `mcp_connection_failed` |
| Auth retry | typed HTTP 401/403 or pinned SDK auth error | bounded handshake/operation allowances above; repeated auth failure is terminal |
| Exhaustion settlement | terminal reconnect exhaustion | the connector's own `Client.onerror` synthesizes `mcp_connection_failed`, settles every in-flight call on that client exactly once, evicts the cached entry, and clears the idle timer; late responses are ignored |

With default ceilings and sufficient shared/caller time, exhaustion settlement
(~21 s after loss) precedes the 120 s call ceiling. A shorter shared budget or
caller deadline can expire sooner with `mcp_timeout`. The first terminal
outcome determines the classification. The SDK fires `onerror` but never `onclose`, so a client→entry
index performs the eviction; without it the dead client would stay cached.

#### Durable idempotency and reservation lease

The connector owns no replay store; records live in the Agent Controller-owned
`session_runtime_tool_results` table (`tool_kind = mcp`) reached through three
Agent Controller RPCs the `mcp-connector` role may call
(`AgentControllerMcpToolResultIdempotencyStore`, `packages/mcp-connector/src/agent-controller-client.ts`).
`CommitMcpToolResult` persists the refs-only result and, in the same Agent Controller
transaction, creates the transient-attachment rows from a bounded inline-media
leg — so attachment creation and commit cannot be split by a crash and no orphan
row can outlive a failed commit.

| Claim outcome | Settlement |
| --- | --- |
| stored result, hash match | replay it; no MCP call is made |
| stored result, hash mismatch | fatal tool-delivery conflict (`mcp_claim_conflict`) |
| live unexpired reservation | `mcp_in_flight`, retryable `runtime_error` |
| none | insert the reservation (create-only), execute |

`MCP_CLAIM_LEASE_SECONDS` (180) bounds a reservation so a connector crash mid-call
cannot strand the call. Two properties keep the fence honest: the Claim RPC
carries `MCP_CLAIM_RPC_TIMEOUT_MS` (below the lease) so a delayed acknowledgement
becomes `DEADLINE_EXCEEDED` rather than acting on a superseded reservation; and
Commit fences on the reservation owner, so at most one result is ever persisted.
A monotonic 170-second preparation/execution budget starts before Claim dispatch
and covers credentials, connect, discovery,
call and formatting. Every phase/retry is clipped by its phase ceiling and the
remaining shared budget; shorter caller deadlines are preserved. Expiry stops
new external dispatch and cancels owned work. The first Commit attempt retains a
10-second reserve within the 180-second lease. A lost Commit ACK continues the
same immutable result/claim receipt recovery beyond that reserve; it never grants
another external invocation or extends the lease. A replay answers the stored
`result_json` as it is, with its attachment refs.

A finite-bound `RunMcpTool` caller cancellation settles `mcp_timeout`, including
early abandonment while the reconstructed server deadline still has time.
Transport cancellation carries no client reason; settlement retains the original
claim and does not authorize another external invocation.

#### Discovery

`ListMcpTools(workspace_id, session_id, mcp_server_name, agent_name, refresh)`
answers, for each tool, `name`, `title` (the tool's `title`, else
`annotations.title`, else empty), `description`, `input_schema_json`,
`output_schema_json` when the tool declares one, and `read_only_hint`,
`destructive_hint`, `idempotent_hint` and `open_world_hint`, each absent when
the server gives none; `server_title` is the server's `serverInfo.title`, empty
when it has none; and `omitted_tools` holds the platform-tool name collisions
the connector filtered via `filterManifestTools`
(`reason = builtin_name_collision`). Schemas are canonical JSON; a cyclic
`$ref` passes as it is. The listing is cached per workspace, Session, resolved
agent, server and credential: a second read is served from the cache, and
`refresh` re-lists and replaces it. A server's `tools/list_changed` re-lists and
replaces the cache; a failed re-list there is logged as
`mcp_tools_list_changed_refresh_failed`. A listing failure keeps its gRPC
status and its `tetral-mcp-failure-kind` trailer, with the message
`mcp manifest discovery failed`.

`DiscoverySDKClient` overrides `listTools()` to request `tools/list` directly,
so the SDK keeps no output validators and no record of its own of the tools
that require task-based execution: the client keeps them with the cached list
they came in (`CachedListing.taskOnly`), under the same generation check as
the list's names, and refuses such a tool `tool not available` before it marks
the call sent. A list that cannot be read on the way to a call, as one over
the bound on tools or pages or one whose page the server answered in another
shape than a tool list, ends the call as `mcp_connection_failed` with
`The MCP server's tool list could not be read.` and `call_sent` false. The
client records the step in which a failure came before the send (`failedAt`
in `client.ts`): the connection, which is the SDK's connect with its
`initialize` and its agreement on a protocol version, or a read of the tool
list, which is the first list of a connection, the list read again for a tool
the cached one does not hold, and every page of either. A failure of the
connection that no other rule names, whatever its shape, an HTTP status, a
JSON-RPC error or an error of the SDK itself such as a protocol version it
does not support, ends the call as `mcp_connection_failed` with
`The MCP server could not be reached.` and `call_sent` false. A failure of a
read of the list ends it as `mcp_connection_failed` with
`The MCP server's tool list could not be read.` and `call_sent` false, and
that holds for a JSON-RPC error of invalid params (`-32602`) too: the server
refused the page's cursor, not the arguments of the tool. Only a `tools/call`
the server answered with invalid params ends as `mcp_invalid_input` with
`MCP server rejected the arguments.` and `call_sent` true. None carries the
server's own text, and none is chosen by it: a JSON-RPC error the server
answered is told by the step it came in and its code alone, so a server whose
error message reads like the SDK's own words for a stream it could not
reconnect (`Maximum reconnection attempts (3) exceeded.`) is still a refused
page or refused arguments; those words tell of retries only in an error of
the SDK's transport. It
overrides `callTool()` to send `tools/call` without output-schema validation. Its
`request()` override for `tools/list` follows every page with
`super.request()`, reads the answer as a tool list itself, so that a page that
is none is a failed discovery (`invalid_response`) and no exception of the
SDK, and appends to a request-local
array. Other protocol methods keep the SDK implementation; no private SDK
fields are modified. SDK clients remain isolated by workspace, session,
resolved agent, server, credential identity and token.

Each discovery starts cursorless and follows every present opaque `nextCursor`,
including an empty string, until the field is absent. Repeated cursors, more
than 100 pages or 1024 tools, and raw definitions exceeding 1 MiB fail discovery.
UTF-8 JSON bytes are counted while accumulating tools, including SDK-only
metadata. This limits retained definitions; it is not a hard limit on the HTTP
body being parsed.
The shared 120-second discovery deadline includes credential resolution,
connection, all pages and bounded authentication refresh. A caller's gRPC
deadline can shorten it; cancellation stops further page requests without closing the
shared client or canceling unrelated calls. Authentication restart begins again
without a cursor, within the same deadline.

Protocol/bound failures use a discovery-specific error and the existing typed
`manifest_invalid` trailer, with safe reason/page/tool counts in operator logs.
JSON-RPC 401/403 and SDK validation errors containing those numbers are not authentication provenance; HTTP 500 bodies mentioning 401 are not authentication. JSON-RPC invalid-parameter errors retain their original classification; an
unregistered-endpoint rejection or rejected request is not logged as a pagination-bound
violation. Discovery timeouts name tool discovery, including SDK timeout paths;
tool-call timeouts continue to name the tool call. During discovery, terminal or
exhausted connection failures map to the `server_unavailable` trailer, including
unavailable credential refresh. These end one connector operation; the
connector never presents a partial directory as successful. No discovery retry is added to
`tools/call` or Actions workflow writes.

Tool selection is independent of call authorization. The three Actions read
tools are published upstream with public-read visibility, so a credential
without `repo` scope does not hide their definitions; any call — including any
`actions_run_trigger` operation — can still be denied by GitHub at execution
time, and that denial returns as the server's own result with `isError: true`,
which the model reads. The connector performs no Actions permission preflight and infers no
missing scope from an absent tool.

The explicit GitHub/Slack live runner and environment adapter contract are
[documented separately](packages/mcp-connector/test/live/README.md). Its offline
validation is part of local checks; actual deployment binding and external
execution supply separate live evidence.

#### Tool-system mapping

| Concern | Rule |
| --- | --- |
| Definition | MCP `name`, `title`, `description`, `inputSchema`, `outputSchema` and the four annotation hints, verbatim |
| Route | `gateway`, `kind = mcp` |
| Name collision | the connector filters platform-tool collisions into `omitted_tools` and logs a warning; it does not know the Session's builtin family and filters no family-builtin collision |
| Schema | the same per-provider schema transform every tool gets in lowering; no MCP-specific branch |

#### Result preparation (`packages/mcp-connector/src/formatter.ts`)

`prepareMcpToolResult` keeps the whole `CallToolResult` but `_meta`:
`content` in order, `structuredContent` and `isError`. It first checks two
bounds, and a result over either is answered `RESULT_TOO_LARGE` with a message
that names the bound; nothing is stored and nothing is truncated:

- every `data` and `blob` decodes to at most `MCP_RESULT_MEDIA_MAX_BYTES`
  (10,485,760 bytes) in all;
- the result with those strings emptied is at most `MCP_RESULT_JSON_MAX_BYTES`
  (262,144 bytes) of compact JSON.

Then each binary block becomes one of:

| Block | Becomes |
| --- | --- |
| an `image` block or a `resource` `blob` whose `mimeType` is `image/png`, `image/jpeg`, `image/gif` or `image/webp`, whose bytes really are that type with a pixel size in their header (`image-header.ts`), and within the image limits | stored: an `image` block `{type, attachment_ref, size_bytes, mimeType}` or a `resource` block `{type, resource: {uri, mimeType, attachment_ref, size_bytes}}`, its bytes sent as the next `inline_media` with a suggested file name |
| such an image over `MCP_IMAGE_MAX_BYTES` (7,500,000), over `MCP_IMAGE_MAX_SIDE_PIXELS` (8000) on a side, or over `MCP_IMAGE_MAX_PATCHES` (30000) patches of 32x32 pixels | the text block `Image omitted: it is <N> bytes and <width>x<height> pixels, larger than the supported models accept (at most 7500000 bytes, 8000 pixels per side and 30000 patches of 32x32 pixels).` |
| any other binary content: an image whose bytes are another type or whose header gives no size, any `audio` block, a blob of another type | the text block `[Binary MCP content omitted: <mimeType>, <N> bytes]` |

Every other block passes as it is. In the sent `result_json` a block to store
carries `"attachment_ref": ""`; the n-th such block is `inline_media[n]`, and
Agent Controller answers the result with each ref filled. The Runtime gets that
committed `result_json`; image bytes never reach it.

#### Error taxonomy (`packages/mcp-connector/src/errors.ts`, closed)

`McpConnectorErrorCode` is a closed union mapped to the protocol enum by
`mcpErrorKind`. Every `RunMcpTool` produces exactly one terminal record;
`mcp_in_flight` is its own kind and is never logged as `mcp_connection_failed`.

An MCP server's `isError: true` is not an error kind: it is a `COMPLETED`
result. Every row below answers `RUNTIME_ERROR` with that `error_kind` and the
message shown or the connector's own text; `call_sent` is false unless the row
says otherwise.

| `error_kind` | Trigger | Message and `call_sent` |
| --- | --- | --- |
| `mcp_invalid_input` | the server answers `tools/call` with JSON-RPC invalid params; a tool still missing after one re-list or one the server lists as requiring a task; a configured server that does not resolve; a claimed input the Connector refuses before it resolves the server or sends anything (`refusedMcpExecutorPayload` in `bounds.ts`): arguments over 65,536 bytes of compact JSON, arguments that are no JSON object, or a server or tool name over its bound | `MCP server rejected the arguments.` (`call_sent` true), `tool not available`, the resolution's text, `Invalid input: arguments is larger than the limit of 65536 bytes.` or `Invalid input: arguments is not a JSON object.`; all but the first with `call_sent` false |
| `mcp_connection_failed` | a refused connection, a connection whose `initialize` or agreement on a protocol version failed, a connection closed before the answer, a tool list that could not be read before the call, a page of it the server refused among them, reconnect exhausted / terminal | `The MCP server could not be reached.`, `The MCP connection closed before the tool answered.` (`call_sent` true), `The MCP server's tool list could not be read.` or the client's text |
| `mcp_authentication_failed` | auth retry failed (an existing credential was rejected) | the connector's text |
| `mcp_credential_required` | zero matching credential to try | `MCP server requires a configured credential.` |
| `mcp_timeout` | shared preparation/execution allowance or an owning phase ceiling exhausted, or a finite-bound execution caller expired or abandoned its request (including before external dispatch) | the step's text; `call_sent` true when `tools/call` was sent and not answered |
| `mcp_result_too_large` | the result is over the media or the JSON bound | `MCP tool result is too large: <the bound>.` |
| `mcp_claim_conflict` | Claim stored-result hash mismatch | the connector's text |
| `mcp_in_flight` | live unexpired reservation on claim | `MCP tool result is already in flight.` |
| `mcp_commit_failed` | post-effect Commit failure after the side effect ran | `MCP tool outcome could not be confirmed.` or `MCP tool result could not be committed.` |
| `mcp_custody_lost` | Claim or Commit finds that the requesting Runtime binding or process no longer holds custody (stale custody) | `MCP tool execution lost runtime custody.`; the Runtime treats it as stale custody and does not settle the call |
| `mcp_internal_error` | an unclassified connector-side exception once the call was past its connection and its tool list, among them a `tools/call` the server received and answered with an HTTP status of a failure | `internal error`; it carries no `call_sent`, sent or not |

An `agent_name` no listed Agent has is gRPC `INVALID_ARGUMENT` with
`agent_name names no agent the session lists`, on both calls.

#### Event mapping

For tool execution, Runtime Core writes the public events; the connector supplies
the status, `error_kind`, `call_sent` and the committed `result_json` through the
`RunMcpTool` envelope. A gated
call emits `agent.mcp_tool_use`; the settlement emits `agent.mcp_tool_result`
linked by `mcp_tool_use_id`. Each error surfaces as `session.error` wrapping a
fork-SDK inner member (`mcp_connection_failed_error`,
`mcp_authentication_failed_error`, or `unknown_error`), always additive to — never
a substitute for — the exactly-one `agent.mcp_tool_result` settlement. The public
wire carries no field distinguishing a missing credential from a rejected one;
both settle terminal and both demand the same client action (fix the GitHub Vault
credential), so the distinction lives only on the internal `error_kind`, the log,
and metrics.

### Seams

Each boundary below is independently replaceable; a replacement is conformant if
it preserves the stated invariants and passes the named suites.

#### `McpConnectorService` gRPC surface

- **Contract.** `RunMcpTool(RunMcpToolRequest) returns (RunMcpToolResponse)` and
  `ListMcpTools(ListMcpToolsRequest) returns (ListMcpToolsResponse)` in
  `proto/tetral/provider_gateway/v1/provider_gateway.proto`; request/response
  bounds validators live in `packages/mcp-connector/src/bounds.ts`.
- **Lifecycle.** Each call is a complete snapshot for one tool use; there is no
  cross-call protocol state. The ops plane is the gateway process's one HTTP
  listener (`packages/gateway/src/http-server.ts`).
- **Invariants.** Both calls are caller-authenticated as a Runtime by its role
  token and one `tetral-runtime-id`; `RunMcpTool` adds a binding-token check;
  identity failures are gRPC status errors, never tool results. Exactly one terminal
  `run_mcp_tool` record per call, carrying the configured `mcp.server.name`,
  `mcp.tool.name`, `status`, `mcp.credential.refresh_triggered`,
  `mcp.result.content_count` and `mcp.result.attachment_count`; a failed call
  also carries the shared `error.class`/`error.code`/`error.message_safe`
  tuple. Omitted platform-name collisions are WARN records subject to the
  shared repeated-warning limiter. `RunMcpToolResponse.result_json` carries
  attachment refs only — raw/base64 media bytes never appear.
  An MCP server's own error is the tool's output and never enters a record; a
  record's message is the connector's own text, followed by the error of an
  Engine dependency or a typed error's cause. A log or metric sink that fails
  never changes discovery or a tool settlement. A call forcibly cancelled at
  shutdown stays owned until it joins, and a command closes the clients it
  requires only after that.
- **Conformance.** `service.test.ts`, `app-admission.test.ts`, `bounds.test.ts`
  and `packages/gateway/test/unit/http-server.test.ts`.

The shared logger emits fixed owner phase records for server/credential resolution,
refresh, connect, complete readiness, call, Claim and first
Commit. Execution records carry the original claim and Tool Use, phase attempt,
monotonic elapsed and remaining shared budget. A shared opening reports each
participating execution. Lost ACK convergence emits a separate `receipt_recovery`
record for the original claim. Scope-only repeated diagnostics use the shared
limiter; logs never include credentials, SDK error bodies, schemas or tool results.

#### MCP adapters and client transport

- **Contract.** The immutable `MCP_ADAPTERS` registry (`adapters/registry.ts`),
  Workspace-scoped `SQLMcpServerResolver` (`server-resolver.ts`) and `McpSDKClient`
  over the pinned SDK's `StreamableHTTPClientTransport` (`client.ts`). Installed
  Session configuration owns names; one resolved endpoint binds credential
  selection and transport construction throughout an attempt.
- **Lifecycle.** Lazy establish on first use, complete SDK connect and every
  discovery page before cache publication or calling, idle close at 1800 s,
  bounded reconnect, terminal-exhaustion settlement with cache eviction.
- **Invariants.** Only registered endpoints are allowed. GitHub transports carry
  `X-MCP-Toolsets: default,actions`; Slack transports do not. The SDK owns protocol
  and session headers; the common connector owns bearer authorization. Discovery
  follows opaque cursors into one complete list; repeated cursors, page/tool/byte
  bounds and the shared deadline fail without publishing partial definitions.
  The one retained tool-definition cache is each ready entry's listing. The
  composite cache key is Workspace, Session, resolved agent, configured name,
  Vault, credential ID and `sha256(token)`;
  an endpoint mismatch retires an entry even if that key remains equal. Pending
  waiters share readiness and inherit spent refresh allowances. Each caller keeps
  its own deadline; shared SDK phases use the finite opening allowance and phase
  ceiling, and the initializer aborts when its last waiter leaves. Reconnect
  exhaustion is synthesized by the connector and settles every in-flight call
  exactly once; SDK message wording never establishes authentication provenance.
  The transport's fetch and the refresh path's fetch are the one module
  `http-fetch.ts`; the Gateway test bundle of `integration/fakeprovider` fills
  that module's two seams to reach its fake MCP servers and keeps its checks
  ([its README](../../integration/fakeprovider/README.md)).
- **Conformance.** `adapter-routing.test.ts`, `client.test.ts`,
  `client-readiness.test.ts`, `discovery.test.ts`, `execution-budget.test.ts`,
  `manifest-cache.test.ts`, `rpc-readiness.test.ts` and
  `server-resolver-postgresql.test.ts` exercise the owning boundaries, including
  real SDK HTTP.

#### Credential resolution and single-flight refresh

- **Contract.** `SQLMcpCredentialResolver` (`credential.ts`) and
  `SQLVaultMcpCredentialUpdatePath` (`credential-update-path.ts`); scope key
  `(workspace_id, vault_id, credential_id)`.
- **Lifecycle.** One read per call; the single sanctioned durable write is the
  OAuth refresh write-back under a row-level single-flight lock.
- **Invariants.** Match is by normalized `mcp_server_url`; the bounded
  `McpCredentialError` set each fails closed and leaks no internal step; a
  rotating refresh token is never burned twice concurrently; per-operation refresh
  ceiling of one per phase; on a returned call, `refreshTriggered` records refresh
  path participation or inherited refreshed material, including reuse of another
  refresher's winner. It does not prove a new issuer rotation or credential write;
  issuer attempts are counted at the locked refresh owner. Plaintext is never
  logged or persisted.
- **Conformance.** `credential.test.ts`, `credential-postgresql.test.ts`, and the
  `test/testdata/mcp-credential-vectors.json` vector set (each vector exercised by
  the credential suite).

#### Agent Controller idempotency RPCs

- **Contract.** `AgentControllerMcpToolResultIdempotencyStore` (Claim/Commit) in
  `agent-controller-client.ts`. Commit channel message size is
  `AgentControllerMcpCommitGrpcMessageBytes` (11 MiB) to admit up to 10 MiB of
  `inline_media` beside a 256 KiB `result_json`.
- **Lifecycle.** Claim reserves create-only under `MCP_CLAIM_LEASE_SECONDS`;
  Commit stores every `inline_media` in result order, fills each block's
  `attachment_ref` and `size_bytes`, and answers the stored `result_json` in
  `committed` or `duplicate`, in one transaction. The connector checks that
  every ref of the answered result is filled before it returns it. A claim
  that finds a stored result replays that `result_json`.
- **Invariants.** Owner-fenced Commit persists at most one result per
  `tool_use_event_id`; an active remote claim returns `in_flight`, stale Runtime
  custody returns `stale`, and an expired lease admits a new `claimId` without
  letting the older local attempt suppress it; the connector performs no
  attachment-store write.
- **Conformance.** `agent-controller-client.test.ts`, plus the reservation/lease paths in
  `service.test.ts`.

#### Result preparation

- **Contract.** `prepareMcpToolResult` (`formatter.ts`) and `readImageHeader`
  (`image-header.ts`), with `MCP_RESULT_MEDIA_MAX_BYTES`,
  `MCP_RESULT_JSON_MAX_BYTES` and the three image limits.
- **Lifecycle.** Pure mapping per call; decoded bytes held in memory only until
  the Commit leg.
- **Invariants.** The whole result but `_meta` is kept; a result over a bound is
  refused whole, never truncated; only images of a real, sized stored type
  within the limits are stored, in content order; other binary content becomes
  one text block.
- **Conformance.** `formatter.test.ts`.

### Testing guide

| Suite | Proves |
| --- | --- |
| `service.test.ts` | End-to-end `RunMcpTool`/`ListMcpTools`: caller auth and binding rejected before side effects, post-drain admission rejected with one `rejected` operation sample and no client work, claim/commit reservation flow, relinquish only for an unsent call, too-large and stale results stored nowhere, the committed result answered, terminal-record uniqueness, manifest production with titles, schemas and hints |
| `app-admission.test.ts` | `ListMcpTools` admits only a Runtime role token with one runtime ID |
| `manifest-cache.test.ts` | Over real SDK HTTP: cache reads, `refresh`, `list_changed`, the one re-list for a missing tool and `tool not available`, one entry per resolved agent, `call_sent` on a closed and a refused connection, and the step an overall timeout interrupted |
| `server-resolver-postgresql.test.ts` | `agent_name` resolution against a database: the Session's copy, the Session's own Agent, a listed Agent's version, an unlisted name refused |
| `bounds.test.ts` | Request/response envelope validation |
| `client.test.ts` | Connection cache keying, idle close, reconnect backoff, auth-retry, terminal-exhaustion settlement and cache eviction |
| `destination.test.ts`, `credential-refresh-postgresql.test.ts` | Over real TLS sockets: the shared address vectors, refusal before anything is sent, the dial pinned to the resolved address, a redirect handed back, the byte limits of sized, unsized, event and stalled answers, and a refresh that redirects, is too large, is not JSON, stalls or resolves inward leaving the row as it was |
| `credential.test.ts`, `credential-postgresql.test.ts` | The full match/fail-closed enumeration, single-flight refresh, rotation write-back, and the `mcp-credential-vectors.json` set |
| `agent-controller-client.test.ts` | Claim/Commit idempotency, owner fence, and commit message-size admission |
| `formatter.test.ts` | The kept result, both bounds at their exact limit, stored images and blobs, the image limits, omission texts, image headers |
| `static-boundaries.test.ts` | The no-`lowering`/no-`provider-gateway` import guard |

If a PR changes the adapter registry, the installed Server resolver, the credential match or refresh path, the connection
policy, the idempotency RPCs, the formatter table, or the error
taxonomy in this package, it updates the matching section here and the named
conformance suites.

## Boundaries

Neither part writes `session_events`, `session_messages`, or
`sessions.usage`; usage rides the `finish` event and Agent Controller commits it. The
gateway never chooses or replaces a model. `provider-gateway` contains no MCP
branch; `mcp-connector` contains no lowering; neither touches sandboxes.

## Operations: platform provider keys

These procedures are for platform administrators operating the
`platform_provider_keys` pool used by platform-hosted provider access. Gateway
replicas read this table through the 30 second pool cache; the streaming data
plane never writes credential rows.

Keep the database URL and `ENGINE_VAULT_KEY` in the operator environment or a
secret manager shell session. The plaintext provider key must enter the CLI on
stdin only, never as an argv flag.

```bash
cd services/gateway
export TETRAL_DATABASE_URL='postgres://...'
export ENGINE_VAULT_KEY='<64 hex chars>'
```

Each CLI database command owns one SQL connection for its serial command and awaits
native close before exiting. Bun 1.4.5 dials every connection of a pool at its
first query; the single connection keeps a serial command from opening
connections it never uses. This is an
operator CLI setting; Gateway serving pools retain their own configuration.
The entrypoint flushes its buffered stdout and stderr writers before exit so
operator confirmations, help and redacted errors reach the caller.

### CLI phase diagnostics

The CLI normally emits no phase observations. An operator or test caller can
explicitly set `TETRAL_PLATFORM_KEY_DIAGNOSTIC_FD` to an inherited descriptor
number (3–1024) for a private regular file with mode `0600`. The caller owns the
file, descriptor and cleanup; stdout, stderr, stdin and SQL execution are unchanged.
The native-close integration test opts in and asserts the close phase chain.

At most nine records (4096 bytes) contain only a closed `phase` name and monotonic
`elapsed_ms`: CLI entry, stdin begin/complete, insert query begin/complete, body
error, close begin/complete and exit begin. No credentials, SQL, error text or
payloads enter this file. Invalid descriptors and observation/write failures
disable diagnostics without changing the operation or native close outcome.
Missing or invalid observations cannot establish which native phase ran. A partial
chain proves only recorded checkpoints; a missing next record can also reflect
an observation failure. The Go fixture disables the diagnostic on Windows, where
`os/exec` cannot pass `ExtraFiles`, and still runs the original CLI and assertions.

These checkpoints bracket existing awaits; they do not explain an intermittent
native failure. An inherited descriptor and synchronous writes can affect timing,
so a successful observed run is not proof that the failure has been repaired.

### Initialize

Run this before first traffic, after the platform master key exists.

1. Create platform API keys in the Anthropic, OpenAI, DeepSeek, StepFun and
   MiniMax provider consoles. MiniMax's is a pay-as-you-go API key, made under
   接口密钥 > 创建新的 API Key at platform.minimax.cn. Never pool a person's M Plan
   subscription key (订阅 Key): it belongs to its subscriber, who may bring it as
   a Session's own credential.
2. Record each provider's cache scope:
   - Anthropic: workspace id.
   - OpenAI: organization id.
   - DeepSeek: operator-chosen account label.
   - StepFun: operator-chosen account label.
   - MiniMax: operator-chosen account label.
3. Insert one or more active keys for each platform-hosted provider:

```bash
printf '%s' "$ANTHROPIC_API_KEY" \
  | bun scripts/platform-key.ts insert \
      --provider anthropic \
      --key-id pfk_anthropic_20260703_a \
      --cache-scope "$ANTHROPIC_WORKSPACE_ID"
```

Repeat with `--provider openai`, `--provider deepseek`, `--provider stepfun`
and `--provider minimax`. All active keys for one provider must share the same
`cache_scope`.

4. Verify rows are active:

```sql
SELECT key_id, provider_id, weight, priority, cache_scope, status
FROM platform_provider_keys
ORDER BY provider_id, priority, key_id;
```

5. Start or roll Gateway. Replicas pick up active rows on startup and refresh
   changes within 30 seconds.

### Add a key

1. Create the new key in the provider console under the same cache scope as the
   provider's active pool.
2. Insert it with the ops CLI:

```bash
printf '%s' "$NEW_PROVIDER_API_KEY" \
  | bun scripts/platform-key.ts insert \
      --provider anthropic \
      --key-id pfk_anthropic_20260703_b \
      --cache-scope "$ANTHROPIC_WORKSPACE_ID" \
      --weight 1 \
      --priority 0
```

3. Confirm the row is `active`. No Gateway restart is required; all replicas
   should use the new pool within 30 seconds.

### Rotate a key

1. Insert the replacement key with the same `provider` and `cache_scope` as the
   old key.
2. Watch the old key's provider-console usage until it reaches zero, then wait
   longer than the longest in-flight turn.
3. Disable the old key in the table:

```bash
bun scripts/platform-key.ts disable \
  --key-id pfk_anthropic_20260703_a \
  --reason rotated
```

4. After Gateway replicas have had 30 seconds to refresh, revoke the old key in
   the provider console.

Rollback before provider-console revocation:

```bash
bun scripts/platform-key.ts enable --key-id pfk_anthropic_20260703_a
```

### Disable a key

Use this for leak response or provider-console compromise.

1. Disable the affected key first, before revoking it at the provider:

```bash
bun scripts/platform-key.ts disable \
  --key-id pfk_anthropic_20260703_a \
  --reason leak_response
```

2. Wait up to 30 seconds for all Gateway replicas to refresh.
3. Revoke the key in the provider console.
4. Monitor Gateway quarantine/error logs and provider-console usage to confirm
   traffic has moved away from the disabled key.

If a PR changes the credential resolution table, a lowering rule family, the
stream event set, the error taxonomy, the key pool, the model catalog, or the
media of a request in this folder, it updates the matching section here.

## Caller identity

`ListMcpTools` and `RunMcpTool` admit only the `runtime` role with one Runtime
ID; `RunMcpTool` also verifies its signed Session binding against the Runtime ID
the call names.
Provider model execution likewise admits only a Runtime. Provider Gateway has
only the Agent Controller attachment methods; MCP has only the Agent Controller result methods.
The process verifies callers with `TETRAL_ROLE_PUBLIC_KEY` and calls Agent
Controller with its one `TETRAL_ROLE_TOKEN`, of the role `gateway`, which Agent
Controller allows those five calls and no other. Configuration changes require
a process restart.

## Process diagnostics and database pools

The process uses the shared
[TypeScript diagnostic contract](../../internal/ts-observability/README.md).
`TETRAL_LOG_LEVEL`, `TETRAL_LOG_MAX_RECORD_BYTES`,
`TETRAL_LOG_SUMMARY_INTERVAL_MS`, `TETRAL_LOG_BURST`,
`TETRAL_TRACE_SAMPLE_RATIO`, `TETRAL_DB_SLOW_QUERY_MS` and
`OTEL_EXPORTER_OTLP_ENDPOINT` are restart-only controls.
The default level is Info. One table, `observability.json` in this folder,
declares the events, operations and metric families both parts record; the
logger refuses any other event.

The process records one `service` cold start. `dependencies` ends when the SQL
owner and its schema verification, the credential and provider clients and the
preview publisher are ready and both gRPC listeners are bound; `ready` when
the operations listener is bound and readiness opens. Both gRPC servers continue the caller's
trace from `traceparent` metadata, and both write it on their Agent Controller calls;
calls to model providers and remote MCP servers carry no trace context. Safe builders retain fixed classifications and bounded
identities; repeated degradation emits bounded summaries. Existing metrics expose
drops and asynchronous stderr failures. Startup and shutdown finally blocks
release diagnostic timers/listeners without waiting for stream flush.

The command attempts every acquired resource once after startup, listener,
wait or shutdown failure. Both parts stop admission, join producers and listeners and close owned
clients, and SQL closes last, under the one absolute deadline. A rejected earlier close does not skip
later resources. Programmatic callers retain the original run failure, or the
first cleanup failure after a successful run. Executable and signal boundaries
emit fixed phase/class records, with the failure's text as `error.message`
and without stacks, and exit nonzero on failure. Diagnostic faults add no stderr-flush wait;
business shutdown retains the same durable outcome when diagnostics fail.

Provider request validation, caller denial and cancellation summaries use Info
while retaining the safe failure tuple. Provider transport, configuration and
final failure summaries use Error. Existing stream/timeout/discovery/review
classifications remain admitted by the shared scalar vocabulary.

The [Bun PostgreSQL pool owner](../../internal/ts-dbconnect/README.md) supplies
`max` 10 connections, `idleTimeout` 30 seconds, `maxLifetime` 1800 seconds, a
30-second `connectionTimeout` and `statementTimeoutMs` 30000 milliseconds. All
five controls accept canonical positive
safe integers. A missing or empty value uses the default;
`TETRAL_DRAIN_TIMEOUT_MS` and `TETRAL_SERVICE_CANCEL_JOIN_TIMEOUT_MS` follow
the same rule. The pool values configure each owned SQL generation. Without a CA path the database address's `sslmode` decides; a CA
path (`TETRAL_DATABASE_TLS_CA_PATH` with `TETRAL_DATABASE_TLS_SERVER_NAME`)
forces verified TLS with hostname verification and a complete verified initial
generation before readiness.
Every actual awaited store operation, including transaction commit, stays inside
the generation owner's `withSQL` callback. CA rotation follows the owner's
[trust replacement policy](../../internal/ts-dbconnect/README.md#pool-generation-owner):
a candidate verifies before it receives work, and an update that removes a
still-valid CA first stops admission on the old generation. Old-generation
borrowers are joined under the 20-second drain bound. Shutdown interrupts
candidate validation and uses the remaining application deadline; it does not
start a fresh rotation budget.
Go's independently owned pool policy remains distinct.

## Operation measurement

The metrics text holds the additive seconds histograms
`tetral_operation_duration_seconds{service,operation,outcome}`, where
`service` is the part's name, and, for the
operations a table marks long, `tetral_long_operation_duration_seconds`, with the
[shared bucket sets](../../internal/workload/README.md#metrics); a success
records as `ok`, and `cancelled` and `timeout` are codes the operations that
produce them declare. Provider Gateway operations are `StreamProviderRequest`,
`provider_first_fragment`, `provider_first_complete`, `complete_frame_write`,
`shutdown_drain` and `shutdown_cancel_join`; all but `complete_frame_write`
are long. Request duration covers the actual
service entry through owned cleanup, including authentication, validation and
capacity rejection. Stage durations retain their existing dispatch/fragment/
complete/write-callback boundaries and success/error/cancelled populations;
no-content failure observations remain included. A successful local write is
not evidence of client delivery or a valid Agent turn.

Turn admission is the pressure point `providergateway_turns`:
`providergateway_turns_in_progress` and `providergateway_turns_limit` expose
admitted turns and the configured concurrent-turn limit, and
`providergateway_turns_rejected_total{cause}` counts each turn refused because
the waiting turns were at a limit (`capacity`) or after its wait ran out
(`queue_timeout`). `providergateway_turns_queued` and
`providergateway_turns_queued_bytes` expose the waiting turns and their
encoded bytes, `providergateway_turns_oldest_queued_seconds` the age of the
oldest, `providergateway_turns_queue_wait_seconds` each wait however it ended,
and `providergateway_turns_queue_outcomes_total{outcome}` what became of each
turn that did not take a free slot at once. A turn's record carries its wait
as `wait_ms`. No label names a workspace. Refusals are recorded by
episode, one `WARN` `pressure.rejecting_started` at the first refusal after 60
quiet seconds and one `pressure.rejecting_ended` with the episode's
`pressure.rejected` count at the first admission or refusal 60 seconds or more
after the last one. The turn's `provider_request_streamed` summary stays `INFO`
for a refused admission, a request validation or caller denial and a
cancellation; every other failed turn writes `ERROR`
`provider_request_streamed_failed` instead, the first 32 of one error code in a
window each with its Session and the rest as a count. Provider stream counters,
assembly gauges and pending-frame bytes keep their meaning. Stage durations are
exported only through the operation histograms.

Each provider stream, one credential attempt from its dispatch to its end,
observes its model speed once when it ends, labelled by the catalogue's
`provider` and `model` ids, on the shell's observation clock:
`providergateway_time_to_first_token_seconds{provider,model,first_kind}` (dispatch
to the first content fragment, `first_kind` `text`, `reasoning` or `tool_call`;
none without a fragment), `providergateway_output_tokens_per_second{provider,model}`
(the provider-reported output tokens over the first to the last content
fragment, buckets `1, 5, 10, 20, 40, 80, 160, 320`; none when the provider
reported no output tokens or the interval is zero) and
`providergateway_stream_duration_seconds{provider,model,outcome}` (`ok`, `error`
or `cancelled`), both durations with the long-operation buckets.
`providergateway_tokens_total{provider,model,type}` adds the provider-reported
usage: `input` all input tokens, `cached` the part of them read from the
provider's cache, and `output`. `providergateway_provider_rejected_total{provider,cause}`
counts each attempt the provider refused for its account or its load, by
[cause](#error-classification-packagesloweringsrcerrorsts): a spent quota is
`quota_exhausted` also when it comes as a `429`, and `rate_limited` is a
throttle alone. The failed turn's record carries the same cause as `reason`.
A refusal of the request itself and a Gateway-local failure count nothing.
A value that cannot be measured drops only its own sample.

MCP operations are `RunMcpTool`, `ListMcpTools`, `shutdown_drain` and
`shutdown_cancel_join`, all long. Execution records one owning duration across claim,
credential/SDK work and settlement, with ok/error/rejected/timeout/cancelled
outcomes. Tool names remain only in the existing legacy MCP series; the new
histogram aggregates them under the fixed RPC operation. Discovery records its
actual complete-list duration, including non-success. Shutdown records actual
drain and forced worker joins, with deadline exhaustion retained as timeout.
An unjoined worker contributes no fabricated completion sample.

For all replica histograms, sum buckets by `le,service,operation` before
`histogram_quantile`; add an `outcome` selector for a conditional distribution.
Retain all-outcome counts alongside conditional latency. The existing
`mcpconnector_sessions_active` counts SDK sessions, not active tool execution.
Bun SQL's exposed pool interface has no physical acquisition-wait observation;
query/transaction duration must not be relabeled as pool wait. Go owners expose
actual SQL wait counters separately. Scheduled-arrival-to-validated-SDK-final
latency and valid completed-turn counts remain the independent load ledger's
boundary, not any one RPC or stage histogram.
