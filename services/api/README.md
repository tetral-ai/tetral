# api

## Responsibilities

The request/response half of the platform's public API surface: every SDK
route that answers immediately terminates here. The service validates the
request, writes durable rows, and returns — it executes nothing. Every request
arrives already authenticated: the edge called `auth`, stripped the raw
API key or Bearer token, and injected a signed internal principal; this service verifies that
principal and takes workspace authority from it alone. When admitted work needs
Runtime delivery or cleanup, the service writes a
Queue job in the same transaction as the business rows. Computer preparation
instead writes a connection instruction and notifies the connection owner;
Drive commits publish their durable sequence through a database notification. The HTTP layer lives in
`internal/httpapi`; each public surface has a domain package behind it
(`internal/session`, `internal/computer`, `internal/drive`, `internal/environment`, `internal/vault`),
secrets are encrypted by
`internal/encryption`, and the process is assembled in
`services/api` (`wiring.go`, `routes.go`, `bootstrap.go`). Those
`internal/…` domain packages are shared packages at the repository root, not
under `services/api/internal/`; this service wires them together but does
not own their trees.

### Replica and request lifetime

API replicas use the same durable database and object store with independent
client pools. A Session created or updated through one replica is visible
through another after commit; the signed principal and database workspace
scope determine access on every request. The existing event append
`Idempotency-Key` contract preserves the same event/inbox/Queue identity after
a response is lost, for 24 hours after the original admission. Session creation
has its own `Idempotency-Key` contract: after current authorization and request
fingerprint checks, a committed replay returns the original Session even when
creation dependencies have since been archived. Computer addition has a required
key and replays its recorded computer for the Session lifetime. Writes without a replay contract
must be reconciled through their read surface after an uncertain response.

Shutdown removes readiness and new HTTP admission, lets admitted requests
finish within the service budget, then cancels and joins remaining handlers
before closing shared-store clients. An event append canceled before commit
rolls back its event, inbox and Queue writes together. The replica composition
uses two Auth/API instances over their public HTTP routes and independent
database observations to exercise these boundaries; cluster routing remains
deployment validation.

### Boot requirements

Booting requires `TETRAL_DATABASE_URL`, `ENGINE_VAULT_KEY`,
`TETRAL_AUTH_INTERNAL_PRINCIPAL_PUBLIC_KEY_B64` and the object store settings;
the rest are optional or test-only as noted.

| Variable | Purpose |
|----------|---------|
| `TETRAL_DATABASE_URL` | PostgreSQL DSN for the restricted API serving role. Production connections require verified TLS with the explicit CA and server name; a DSN cannot enable plaintext fallback. PostgreSQL 18 is the tested target. |
| `TETRAL_DATABASE_TLS_CA_PATH` / `TETRAL_DATABASE_TLS_SERVER_NAME` | Required public CA bundle path and expected database DNS name. New connections use validated mounted trust. |
| `TETRAL_BLOB_REGION` / `TETRAL_BLOB_BUCKET` / `TETRAL_BLOB_ACCESS_KEY` / `TETRAL_BLOB_SECRET_KEY` / `TETRAL_BLOB_ENDPOINT` | The object store of attachments and drives, checked at start by `internal/blob` `LoadConfig` and `AssertProductionReady` with no request to the store (`internal/blob/README.md`). A missing or invalid setting fails the start with a `startup.failed` record of class `config_error` that names the setting and holds none of its values. |
| `TETRAL_BLOB_TLS_CA_PATH` / `TETRAL_BLOB_TLS_SERVER_NAME` | Required public CA bundle and expected endpoint name of the object store. |
| `TETRAL_TEST_DATABASE_URL` | Test-only administrative DSN for focused `go test`; not read by the running server. The helper clones one immutable schema template into a private database and unique NOBYPASSRLS login per test. |
| `ENGINE_DATA_DIR` | Optional; defaults to `/var/tetral`. Local filesystem state root — control-plane records never live here, so moving it migrates no SQL data. |
| `ENGINE_VAULT_KEY` | 32-byte hex AES key encrypting vault credential secrets at rest; never carries request authentication. |
| `TETRAL_AUTH_INTERNAL_PRINCIPAL_PUBLIC_KEY_B64` | Base64-encoded Ed25519 public key used to verify the signed internal principal injected by the auth service. |
| `TETRAL_API_DRIVE_UPLOAD_BUDGET_BYTES_PER_MINUTE` | Optional; defaults to `500000000`. The per-minute amount of each Workspace's drive upload budget, shared with the computer-hub through `drive_upload_budgets` (`internal/drive`); startup refuses a value below `65536`, the least a request counts. Helm `drives.uploadBudgetBytesPerMinute`. |
| `ENGINE_PORT` | Optional legacy fallback. Read only when `TETRAL_API_HTTP_ADDR` is unset, and then only for the port half — the listener becomes `:$ENGINE_PORT`. Setting `TETRAL_API_HTTP_ADDR` makes it inert. |

The public API listener binds `:8080` (`TETRAL_API_HTTP_ADDR`); metrics bind
`:8081` (`TETRAL_API_METRICS_ADDR`); the two addresses must differ.

Startup verifies the installed schema and the restricted serving role before
opening the public listener. It never migrates schema or installs roles, and
receives no administrative or migration-owner credential. An unprepared,
outdated, or incompatible database stops startup with a safe `startup.failed`
log; it does not trigger a repair.

Run the release's standalone `tetral-db-prepare` command before starting updated
services. See [database preparation](../../database/README.md) for ordering,
failure handling and migration diagnostics.

### Workspace isolation

Isolation rests on signed principal binding, `workspace_id` in every primary
key, and a database-enforced isolation policy. The auth middleware attaches
the resolved workspace to request context from the signed internal principal,
and every store query predicates on `workspace_id`. Independently of
application code, the PostgreSQL schema enables and forces a
`workspace_isolation` policy on every workspace-owned table
(`USING (workspace_id = current_setting('tetral.workspace_id', true))`), so a
query that omits its predicate still cannot resolve rows from another
workspace. The `true` (missing_ok) second argument makes an unset setting
resolve to `NULL` — matching zero rows — instead of raising, which is what
makes the guarantee fail closed. A new workspace-scoped table therefore needs
both the `workspace_id` primary-key column and the matching policy; the
primary key alone does not filter a predicate-less query. The engine refuses
to start under a runtime role that can bypass those policies — a superuser or
a role with the bypass attribute — so the guarantee cannot be silently
disabled.

Workspace is the sole PostgreSQL tenant boundary. Session and Thread IDs remain
explicit keys, foreign keys, query predicates, and lifecycle ownership facts;
they are not additional RLS settings. The canonical live-catalog verifier also
rejects missing FORCE RLS, altered policies, extra permissive policies, or an
unsafe effective serving role before readiness.

### Public `/v1` surface status

All public endpoints require edge authentication; `GET /health` is
unauthenticated.

| Group | Status |
|-------|--------|
| Sessions | Live create/list/get/update/archive/delete, session resources, session computers (add, get), and session drive bindings (add, change access, remove) |
| Session threads | Live read surface under `/v1/sessions/{id}/threads` (list, get, archive) |
| Session events | Live `POST /v1/sessions/{id}/events` (the admission-capped agent/session input path) and `GET` list. The SSE surfaces are owned by the `event-stream` service |
| Agents | Live create/list/get (optionally at a specific version via a query parameter)/update/archive/version list. A version is read through the get route's version selector |
| Environments | Live create/list/get/update/archive/delete |
| Vaults + Credentials | Live create/list/get/update/archive/delete |
| Drives | All `/v1/drives` routes of the developer drive API live when a BlobStore is configured; without one they are not registered |
| Models | Live `GET /v1/models` and `GET /v1/models/<model ID>` (the ID's `/` written as a plain path separator), served from the in-code catalog |
| API keys | Owned by the `auth` service |
| Health (`GET /health`) | Live (200), unauthenticated |

### Session computers

`internal/httpapi/computer_handler.go` and `internal/session/computers.go`
serve the computers of a Session on `internal/computer`, the one writer of new
computers. Session creation takes `computers`, or the top-level
`environment_id` as a one-computer list (a cloud computer at `/workspace`
holding the `github_repository` entries of `resources`); `computers` with
`environment_id`, or with a `github_repository` resource, answers `400`, and
every Session needs at least one cloud computer. Each entry is checked in
this order, and nothing is written when one fails: exactly one of
`environment_id` and `instance_id`, the Environment or instance it names,
`working_directory`, `networking`, `repositories` and `drive_exclude`. A
failure answers `400 invalid_request_error`, `404 not_found_error` (an
unknown Environment or instance), `409 instance_not_attachable_error` (a
cloud or deregistered instance) or `409 computer_already_attached_error` (an
instance named twice or already attached to the Session). A computer's `networking` copies its
Environment's value at addition. Its repositories are stored as
`github_repository` resource rows with `computer_id` and the resolved `path`
(`mount_path`, or `<working_directory>/<name>`) and are fixed: `POST
/resources` with a `github_repository` answers `400`, and so does `DELETE` of a
repository resource when the Session's state admits a change (otherwise
`409`). Token rotation stays allowed while running or rescheduling,
including with queued input, under the existing Session mutation lock. It
requires an active, nonterminated Session and an attached repository; it does
not rematerialize resources or revoke Git tickets. The next authorized proxy
request reads the new token. Two repositories of one computer
with the same path after removing trailing slashes (except all-slash paths),
or with URLs that name the same repository (owner and
name compared case-insensitively, a trailing `.git` ignored), answer `400`;
two computers of one Session may hold the same repository.
Nested destinations are allowed and the preparation payload places ancestors
first using lexical path components (`.` and redundant separators removed,
`..` applied without filesystem resolution); stored/API order and supplied path
text stay unchanged. Preparation still refuses occupied inner destinations.
An inner destination below a repository that failed in the same preparation is
reported failed without creating anything for it; a later preparation retries it
after its ancestor succeeds. Drive exclusion paths are limited to 1,024
bytes including the optional trailing slash, matching the machine protocol.

`POST /v1/sessions/{session_id}/computers` adds one entry to an idle Session
and answers `201` with the computer object. It requires `Idempotency-Key`
(trimmed, 1 to 255 bytes, scoped to the credential, method and path, kept in
`computer_idempotency_records` for the Session's life); a replay answers the
same computer, a changed body `409 idempotency_conflict_error`. Session
creation takes the same optional key and replays the same Session. `GET
/v1/sessions/{session_id}/computers/{computer_id}` answers an `attached`
computer, or a `detached` one still `closing` or `unknown`; otherwise `404`.
`DELETE /v1/sessions/{session_id}/computers/{computer_id}` removes an
`attached` computer of an idle Session under its runtime mutation lock: it
detaches the computer with a `removed` machine message and sends
`session.close` for its live binding (`internal/computer.Remove`). It answers
`409 invalid_request_error` while the Session runs or for its last attached
cloud computer. A `detached` computer is answered from its closure, with no
idle check: `202` with the computer object while it is `closing` or
`unknown`, `204` once it is `closed`. Session archive and deletion detach
every attached computer the same way in their transaction, with no machine
message and no last-cloud rule. A computer's open Controller request stays
as it is.
Every Session object carries `computers`, its `attached` computers in
addition order, and `environment_id`, the first attached cloud computer's
Environment or `""`. An instance's `computer_count` counts the computers
attached to it.

A Session binds drives (`session_drive_bindings`, `internal/session`):
creation takes optional `drives`, a list of `{drive_id, access}` with
`access` `read_only` or `read_write`, stored before the computers so a
preparation issued at creation carries them; a drive listed twice or another
access answers `400`, a drive that is not a live drive of the Workspace
`404`. `POST /v1/sessions/{session_id}/drives` with `{drive_id, access}`
answers `201`, `POST /v1/sessions/{session_id}/drives/{drive_id}` with
`{access}` `200` (the same access changes and sends nothing) and `DELETE` of
it `204`, each with the binding `{drive_id, access}` where it has a body.
Each runs under the Session's runtime mutation lock with the idle check of
resource mutations and answers `409 invalid_request_error` while the Session
is not idle; adding a bound drive answers `409`, changing or removing an
unbound one `404`. An addition or access change after which an attached
computer's `session.prepare` would exceed 65,536 bytes, with the new
bindings alone or with the drive set of its latest prepared binding or of
a binding whose `session.prepare` is not yet answered, answers `400`
(`computer.CheckDrivesFit`). Every change writes one
`session.drives` with the new bindings to each binding of the Session whose
`prepared` report is stored and whose close has not been sent
(`computer.SendDrives`). Every Session object carries `drives`, its bindings
in UTF-8 byte order of `drive_id`. `DELETE /v1/drives/{drive_id}` answers
`409 invalid_request_error` while a Session that is not deleted binds the
drive.

### Drives

`internal/httpapi/drive_handler.go` serves the developer drive API on
`internal/drive`; `beta` is accepted and never required. The writer of every
version a route creates or redacts is the request's credential: `api_actor`
for an API key, `user_actor` or `service_account_actor` for a direct token.

- Lists take `limit` (default 20, above 100 treated as 100) and `page`, and
  return `{data, next_page}`: drives by creation, files by UTF-8 byte order of
  `path`, Skills by UTF-8 byte order of `name`, a path's versions oldest first. The page token is signed with the API
  page-token secret and binds the Workspace, the list, the drive and its
  filter. `drives.changes.list` takes `after` and optional `after_index`,
  `session_id` and `limit` 1 to 1,000, and returns `{data, has_more}`. Each
  record includes its zero-based `index` within `seq`; pass the last record's
  `(seq,index)` as `(after,after_index)` to continue within a commit. Legacy
  `after` alone skips the whole commit. `after_index` requires `after`.
- Metadata updates merge keys and remove null-valued keys. The resulting map
  must hold at most 16 keys; overflow rolls back the entire update. `memory`
  and `limits` are whole-object replacements: omitted limit members become null.
- File and Skill upload body/size errors remain client errors; storage, database
  and local staging failures remain server errors. Deterministic precondition
  and path conflicts return `409` with `x-should-retry: false`. Restore rejects
  path clashes atomically and names the failing path; a narrower `path_prefix`
  can restore unrelated files without changing newer conflicting paths.
- `drives.files.upload` refuses a declared `Content-Length` above 501,000,000
  bytes with `413` before it takes from the upload budget, then takes the
  budget (`429 rate_limit_error` with `Retry-After` when refused), then streams
  the `file` part into the drive and writes it in one `all_or_nothing` commit.
- `drives.skills.upload` (`internal/httpapi/drive_skill_handler.go`) refuses
  a declared `Content-Length` above 32,505,856 bytes the same way, then takes
  the budget, stages the one part `archive` (at most 30,000,000 bytes) and
  checks it with `internal/drive/skillpackage`, the only checker of a drive
  Skill's `SKILL.md`. Common ZIP comments, extra fields and DOS attributes are
  accepted; raw UTF-8 names and file types remain validated, with Unix owner
  execute bits preserved. See its [behavior table](../../internal/drive/skillpackage/README.md). A valid archive replaces `<skills_path><name>/` in one
  `all_or_nothing` commit. `drives.skills.list` and `drives.skills.retrieve`
  check each Skill's `SKILL.md` when they read it and report a failed rule in
  `error`.
- `drives.changes.stream` is SSE: each pod holds one LISTEN connection on
  `tetral_drive_changed`, opened when the router is built and closed with it;
  it reconnects after a failure, which writes
  `drive_changes.listener_disconnected`. Every event is `event: drive.changed`
  with `{drive_id, seq}`: a stream first sends the drive's `last_seq` when it
  is above 0, then one per commit notice; notices a slow client has not
  received merge into the highest `seq`. After a LISTEN reconnect every stream
  gets its drive's `last_seq` again. Quiet streams flush comment heartbeats every
  30 seconds. Comments carry no sequence or change record. Callers reconnect
  and list authoritative changes from their last record position after stream
  end or failure; a notice's seq is not a listing cursor.
- The upload budget's pressure point exports
  `drive_upload_budget_rejected_total{cause="budget"}` on the metrics listener.
- The LISTEN connection runs on the process context, so open change streams end
  when shutdown begins instead of holding the HTTP drain to its timeout.

## States & lifecycle

### Admission gate (every request)

| Step | Rule | Failure |
| --- | --- | --- |
| Principal | Verify the `auth` signed principal's signature, audience, expiry, method, and path. The token is at most 32 KiB of strict JSON, issued no more than five seconds ahead of the receiver clock, with a lifetime of at most five minutes. Workspace authority comes from `Principal.workspace_id` only. | `401 authentication_error` |
| Workspace header | A supplied `anthropic-workspace-id` must have exactly one nonempty value equal to the verified principal workspace. A missing header is allowed; the header never supplies authority. API, Auth API-key routes and Event Stream share this check before operation authorization, with one denial audit event. | `403 permission_error` |
| Operation | Every registered business route, including authenticated stubs, declares a semantic action from `internal/auth`. The common Authorizer checks the verified principal's explicit operation ceiling against its typed workspace before any resource lookup. | `403 permission_error` |
| Request text | Public request text must not contain U+0000, because Engine stores text in PostgreSQL, which cannot store it. After the Operation step, `httpapi.PublicOperationHandler` rejects a decoded path, query parameter name or query value that contains U+0000 or is not valid UTF-8, on every business route of api, auth's `/v1/api_keys` and event-stream (a path that is not valid UTF-8 normally fails the Principal step's path match first, with 401). Each JSON body reader rejects U+0000 in any string or object key. Both checks run before any lookup or write, so a rejected request stores nothing and writes no idempotency receipt. API key `name` and SKILL.md `description` are checked by their owners. Drive file content and skill package file bodies may contain U+0000. The official API does not document how it handles U+0000. | `400 invalid_request_error` |
| Selector binding | Client-supplied `workspace_id`, `session_id`, `vault_id`, etc. are selectors, never authority. Every query binds `Principal.workspace_id` plus the route selector. | — |
| Cross-workspace / missing | Never falls back to another workspace, default resource, or default credential. | `404 not_found_error`, or `403 permission_error` where an authenticated-but-forbidden action exists |
| Beta marker | Every `client.beta.*` route requires `beta=true`; omitted, repeated, or altered is rejected. `/v1/models` accepts the marker optionally. | `400 invalid_request_error` |
| Input values | The route's query or body decoder rejects a malformed value before any lookup. A `created_at[...]` list filter must be an RFC3339 timestamp as Go's `time.RFC3339` parses it, the form the SDK sends: uppercase `T` and `Z`, seconds 00–59 with an optional fraction, and `Z` or a `±hh:mm` offset; the event list passes it to PostgreSQL as four-digit-year UTC text, so it also requires a UTC year of 1–9999. An Agent version (`version`, `agent_version`, Session `agent.version`) must be an integer from 1 to 2147483647, the positive range of the PostgreSQL `integer` it is stored as. An Environment `name` is at most 256 Unicode code points, the Agent `name` cap, and a credential URL (`auth.mcp_server_url`, `auth.refresh.token_endpoint`) is at most 2048 bytes after canonicalization; these caps keep the Environment name and MCP server URL unique btree index entries within PostgreSQL's size limit. | `400 invalid_request_error` naming the field |

Tenant isolation rests on signed principal binding with `workspace_id` in every
primary key; there is no reliance on connection-level row filtering.

### Session lifecycle_state (durable axis)

| State | Entered by | Public visibility | Exit |
| --- | --- | --- | --- |
| `admitted` | reserved | — | → `active`. Validated but unused in production; new rows are created `active`. |
| `active` | create | visible | archive → `archiving`; delete → `deleted` |
| `archiving` | archive admitted | visible | → `archived` (async), stamps `archived_at` |
| `archived` | archive settled | visible | terminal |
| `deleted` | delete admitted (synchronous tombstone) | `404` | domain-owned GC |

There is no `deleting` state — delete tombstones synchronously and enqueues its
cleanup atomically. `lifecycle_state` is one of three distinct durable axes;
mutations also read the projected Session status, which combines stored
`sessions.status` (`idle`, `rescheduling`, or `terminated`) with the live
`session_runtime_status.status` row (`running` while any thread of any role is
`running` or `rescheduling`, `idle` when none is; written only by
`runtimecontrol.RefreshSessionStatusTx`). A session mutation — `update`,
resource delete, computer addition, archive — requires the
projected status to equal `idle` exactly, read under the Session's runtime
mutation lock: any non-`idle` status (`running`,
`rescheduling`, or `terminated`) is rejected, and so is a `lifecycle_state` of
`archiving`. A non-idle or archiving target returns
`409 invalid_request_error`. Session
delete is likewise refused while the runtime status is `running` or
`rescheduling`.

### Session field mutability

| Field | Rule |
| --- | --- |
| `agent` version | canonicalized and pinned to an immutable version at create |
| `vault_ids` | create-time-only; must be supplied explicitly (empty list allowed); any update payload carrying it is `400 "field is immutable"` |
| `providers` (credential selector) | create-time-only; any update payload carrying it — an entry, `{}`, anything — is `400`; only an omitted field passes. Fixes the session's model-supply route for life; changing it means a new session. Credential *repair* (rotating the same `credential_id` through the Vault update path) is unaffected. Omitted or `{}` means platform-hosted provider access for every model (no credential row). |
| `title`, `metadata`, runtime-visible `agent.tools` / `agent.mcp_servers` | mutable only when the session locks `idle` |
| `github_repository` `authorization_token` | rotatable in any run state — a pure metadata write, encrypted at rest, never echoed; rotation never touches `git_identity` |
| `github_repository` `git_identity` | create-time-only per resource, immutable for the Session, returned unredacted; it is commit authorship configuration, not authentication material |

`providers` maps a provider ID to a credential, at most one entry for each
provider. Admission checks it at create:

| Check | Failure |
| --- | --- |
| `providers` and each of its entries are JSON objects that repeat no key, the same with or without `Idempotency-Key`; a body naming one provider twice is never read as its last entry | `400 invalid_request_error` "providers must be an object without repeated keys"; nothing is created |
| every key is the provider of the main model or of the model of an Agent that `multiagent.subagents.predefined_agents` lists, read at its pinned version; `providers` with entries needs `vault_ids` | `400 invalid_request_error` |
| each entry's credential is in one of the Session's `vault_ids`, belongs to the authenticated workspace, is neither archived nor revoked, has the auth type `provider_api_key` or `provider_oauth`, and is for that provider | `403 permission_error` |
| each model the Session may use, the main model and each listed Agent's model, is in the lineup, and its provider has an entry or is platform-hosted (`agent.PlatformHostedProviders()`: `anthropic`, `openai`, `deepseek`) | `400 invalid_request_error` naming the model and its provider; nothing is created |

A Session holds one `session_provider_auth` row for each entry. Admission reads
no platform key and never calls a provider to test a credential; the Gateway
chooses the key of each model request by the provider of its model
(`services/gateway/README.md`). Credential material never reaches a Session's
computers.

The public `model` field takes the `provider/model` form (a shorthand string or
`{ id, speed? }`); providerless IDs are rejected at admission. The engine is the
sole model gatekeeper — Agent create and update, and Session create for the
pinned Agent version and each listed Agent, reject any ID outside the lineup
`agent.SupportedModelIDs()` with `400 invalid_request_error` and the message
`agent.UnsupportedModelMessage()`, which enumerates it: `openai/gpt-6.2-astra`,
`openai/gpt-6.2-sol`, `openai/gpt-6-luna`, `anthropic/claude-opus-5-5`,
`anthropic/claude-fable-5-2`, `anthropic/claude-sonnet-5-5`,
`anthropic/claude-haiku-5-5`, `deepseek/deepseek-flash`,
`moonshotai/kimi-k3.1-pro`, `zai/glm-5.3`. A stored Agent version whose model
left the lineup is refused the same way by an update that omits `model` and by a
Session create; an update that names a lineup model succeeds. `speed` accepts
only `standard`; `speed = fast` is `400`. `deployment_id` is always `null`.
`budget` is always `null`; budget requests remain unsupported. `approval_mode`
does not exist: an Agent create or update, or a Session update, that carries it
is `400 invalid_request_error`.

### Thread lifecycle

Public Session Thread objects include `workflow_run_id: null`; Engine does not
execute workflow runs.

Public thread APIs operate on threads with `visibility = public`; internal
approval-reviewer threads are never returned. Thread status is one of `running`,
`idle`, `rescheduling`, `terminated`.

| Archive target | Result |
| --- | --- |
| `running` / `rescheduling`, or an active pending runtime input other than a machine message, or an unresolved external wait | `409 invalid_request_error` |
| primary thread (`sessions.main_thread_id`) while session runtime status ≠ `idle` | `409 invalid_request_error` |
| already archived | idempotent — returns the current archived thread DTO |
| missing or invisible | `404 not_found_error` |

Once the primary thread is archived its input lane is closed: `user.message`
admission targeting an archived `main_thread_id` is rejected at the session
admission fence.

### Events admission (`internal/sessionevent`)

`POST /v1/sessions/{session_id}/events` is the write half of the public Events
API, served here. The read half — the `GET` list snapshots and the two SSE
streams — is documented by the **event-stream** service; see
`services/event-stream/README.md` (the list endpoints are compiled into this
service through the shared `internal/eventstream` reader, the SSE streams into
the event-stream binary, as the *Event boundary* seam below records).
The route accepts the SDK batch shape `{events: […]}` and returns `{data:
[Event…]}` with the flattened fork-SDK event union (`type`, `id`,
`processed_at`, and the variant's fields at top level). Admission validates the
whole batch before any row is written; it runs behind the session admission
fence and writes any `queue_jobs` in the same transaction (see the *Admission
fence + same-transaction enqueue* seam). The input-event union and per-type
rejections are stated by the event schemas of `api/engine-v1.openapi.json`;
this README does not restate that matrix.

| Input `type` | Admission in this stage |
| --- | --- |
| `user.message` | Supported. Writes `session_events` and `queue_jobs(kind = runtime_input, input_kind = messages)` in the same transaction. Targets `sessions.main_thread_id`. |
| `user.interrupt` | Supported. Writes `input_kind = interrupt_control` work in the same transaction. Target resolution below. |
| `user.tool_confirmation` | Supported only when it resolves a current pending approval row; `input_kind = tool_confirmation`. |
| `user.custom_tool_result` | `400 invalid_request_error` "custom tools are not supported in this stage". |
| any other type (includes `user.tool_result`, `user.define_outcome`, `system.message`) | `400 invalid_request_error` "event type must be user.message, user.interrupt, or user.tool_confirmation". |

A rejected input writes no `session_events` row, pending-approval row, or queue
job.

`user.message` content is the SDK block array of `text`, `image` and
`document` blocks. Every check runs before anything is stored; a size reason
names its limit:

| Check | Rule / failure |
| --- | --- |
| Block type | `text`, `image` or `document`; any other → `400` "content block type must be text, image or document". |
| Image source | `{type: "base64", media_type, data}` with `image/jpeg`, `image/png`, `image/gif` or `image/webp`; another source type or media type → `400`. |
| Image data | standard base64 of at most 10,000,000 bytes of text, whose decoded bytes are of `media_type` (the header is read with the standard decoders and `golang.org/x/image/webp`), at most 8000 pixels on each side and at most 30,000 patches of 32×32 pixels (⌈width ÷ 32⌉ × ⌈height ÷ 32⌉); within those bounds the picture is decoded whole by the decoder of its `media_type` (a GIF's first frame), and the bytes are stored as sent; malformed base64, a mismatched image, an unreadable header or payload, or a bound passed → `400`. |
| Source fields | `type`, `media_type` and `data` of an image or document source are each a JSON string; a missing field → `400` "… source.<field> is required"; `null` or another JSON type → `400` "… source.<field> must be a string". An empty string is a string: a `text/plain` document with `data: ""` is admitted. |
| Document source | `{type: "base64", media_type: "application/pdf", data}` or `{type: "text", media_type: "text/plain", data}`; another source → `400`. |
| PDF | decoded bytes at most 10,485,760, opened by `pdfcount.Count` without encryption or password; a larger, encrypted or unreadable PDF → `400`. |
| Event text | the text blocks and the `data` of the `text/plain` documents of one event sum to at most 1,000,000 UTF-8 bytes → else `400`. |
| Batch size | ≤ `TETRAL_SESSION_EVENT_MAX_EVENTS_PER_REQUEST` (default 32) events → `400` "events exceeds the per-request limit". |
| Body bytes | ≤ `TETRAL_SESSION_EVENT_BODY_BYTE_CAP` (default 32,000,000, Helm `api.sessionEventBodyByteCap`) → `413 request_too_large` "request body exceeds the limit of N bytes", the answer of every route to a body over its limit. |

Both admission caps are startup env config validated positive
(`services/api/cmd/tetral-api`; zero or negative fails closed before the
process serves). Text blocks are stored verbatim. Each image and document is
uploaded through `imagestore.Upload` before the admission transaction and
stored through `imagestore.Store` in it, for the message's Session and main
thread. A keyed request with attachments first reads its receipt under the
Session fences, and a live matching receipt is answered from it with no upload
and no staged row; the stored payload and the stored answer of a keyed request hold the
reference `{"type": "attachment", "attachment_id", "media_type", "size_bytes"}`
in the block's source in place of `data`, and no other copy of the bytes
exists. The same bytes posted twice are two rows over one object. The first
answer of a POST renders each reference from the bytes the admission just
stored, so it reads no object back and a store read that fails after the commit
cannot turn a stored message into an error. The list and the answer of a keyed
replay render the reference back through the event stream's reader, which
bounds each list page by the rendered bytes of its events at
`TETRAL_SESSION_EVENT_BODY_BYTE_CAP` (`services/event-stream/README.md`, list
reader), so a page can hold fewer events than its `limit` and names the rest
with `next_page`: the bytes while the row is younger than
`TETRAL_API_ATTACHMENT_LIFETIME_SECONDS` (default 3600, Helm
`imageStore.lifetimeSeconds`), else `[image expired]` or `[document expired]`;
a live row whose bytes cannot be read answers a read failure, never an expiry
note (`services/event-stream/README.md`).
The client's view of the list, the stream and the attachment lifetime is in
[the Session events guide](../../docs/session-events.md).

Batch order is preserved in per-thread `session_events.sequence` and the
session-global `insert_stream_position`, both allocated in batch order inside
the admission transaction; if any event is invalid the whole request fails and
no partial rows or queue jobs commit.

Target resolution:

| Event | Target |
| --- | --- |
| `user.message` | `sessions.main_thread_id`. An archived primary thread is rejected at the session fence (Thread lifecycle above). |
| `user.interrupt` with `session_thread_id` | that one thread, validated `visibility = 'public'` (`resolveInterruptTargetThreadID`). |
| `user.interrupt` without `session_thread_id` | `sessions.main_thread_id`; one Stop creates one main-Thread interrupt custody and fences only that Thread's delivery and mutation. |
| `user.tool_confirmation` | `session_thread_id` resolved from the referenced pending approval row — never client-chosen. |

`Idempotency-Key` law:

| Header state | Behavior |
| --- | --- |
| omitted | admission reads and writes no idempotency receipt; every such request is a new admission with no cross-retry deduplication. |
| supplied | must appear at most once, be non-blank, and be ≤ 255 bytes; a violation is `400 invalid_request_error`. |
| replay — same key, identical canonical request, receipt live | `200` with the stored admitted events; no new rows, queue jobs or attachment uploads; the receipt's timestamps do not move. |
| same key, different canonical request, receipt live | `409 invalid_request_error`. |
| same key, receipt expired | an ordinary new admission that replaces the receipt in the same transaction. |

A supplied key's receipt is locked `FOR UPDATE` after the Session fences, and
only then is the database clock read, in a separate statement, as the
admission time. The receipt is live precisely while admission time <
`created_at + 24 hours`, whether or not Cleanup has deleted it yet. An expired
receipt is deleted and the new receipt is written with `created_at =
updated_at =` that admission time; a failed admission rolls both back. Cleanup
deletes receipts older than 24 hours in bounded batches; when it holds a
receipt first, admission waits and then finds none, and when admission holds
it first, Cleanup skips it (`services/cleanup/README.md`).

`session_event_idempotency_keys` stores the key's SHA-256 digest, never the
raw key; a separate `canonical_request_hash` over the decoded batch (order,
per-event thread selector, tool-use references, types, payloads); and the
complete admitted response events — ID, Thread, sequence, type, payload and
creation time — that a replay returns. The selector
in that hash is the interrupt *intent* (`session`, `thread:<id>`,
`tool_use:<id>`, or `primary`), never a resolved database identifier —
idempotency lookup precedes main-thread resolution, so a bare interrupt replays identically
regardless of threads added or archived between attempts. The idempotency row
is written in the same transaction as the events, after the session fence, so a
crash before commit leaves no reservation and a retry is a fresh admission.

Events API errors use the shared SDK envelope:

| Situation | HTTP status and error type |
| --- | --- |
| Unsupported event type, invalid batch shape, invalid content block or attachment, text over its total, over-count batch, or a Cloud-rejected `user.tool_result` / `user.custom_tool_result` | `400 invalid_request_error` |
| Missing or invisible session, thread, or referenced event | `404 not_found_error` |
| Pending approval missing, expired, already `resolving`, or the thread blocked by an unresolved external wait | `409 invalid_request_error` |
| `Idempotency-Key` reused with a different canonical request | `409 invalid_request_error` |
| Request body over `TETRAL_SESSION_EVENT_BODY_BYTE_CAP` | `413 request_too_large` |
| Admission transaction, `session_events` write, or same-transaction `queue_jobs` write fails | `5xx api_error` |

### Resource lifecycle (session-scoped)

Resources are public session-scoped objects whose metadata lives in Postgres.
The one type is `github_repository`; any other type at Session creation →
`400` "invalid session resource type".

| Route | Behavior |
| --- | --- |
| `POST /resources` | Accepts no type: a `github_repository` → `400` "a computer's repositories are fixed once it is added; only the authorization_token can be updated" (repositories come with their computer); any other type → `400` "invalid session resource type". |
| `POST /resources/{id}` | `github_repository` token rotation only — write-only `{authorization_token}`, encrypted at rest, returned redacted; admitted in any run state. |
| `DELETE /resources/{id}` | No deletion succeeds. A missing resource → `404`; otherwise a Session whose state refuses the change (archived, archiving, terminated, not idle, or with pending runtime work) → `409`, and a `github_repository` of any other Session → `400`. |

A `github_repository` resource admits `url`, `authorization_token`, optional
`mount_path`, optional `checkout`, and optional `git_identity`
(`{name, email}`, both required when the object is present). `git_identity`
declares the default Git author and committer for that mounted repository only:
admission requires nonempty UTF-8 values, at most 256 bytes for `name` and 254
bytes for `email` (defined by `gitidentity.MaxNameBytes` and
`gitidentity.MaxEmailBytes` in [the shared validator](../../internal/gitidentity/validation.go)).
It rejects controls, format characters, angle brackets,
leading/trailing name whitespace, all email whitespace, and leading/trailing
`,`, `:`, `;`, double quotes, single quotes, or backslashes that Git would trim.
Email requires exactly one `@` with nonempty parts on both sides. Unicode names,
internal punctuation, and periods are preserved; values are never silently
sanitized. Invalid values fail before any Session exists. The
identity is persisted with the resource, returned unredacted from Session and
resource reads, and cannot be changed afterward. It grants no
repository access — `authorization_token` remains the sole clone/push
credential. An omitted `git_identity` keeps the session-scoped platform
identity (`Tetral Agent <session+<session_id>@agents.tetral.ai>`).

### Vault / Credential / Environment archive

Each of these surfaces carries the durable soft-archive axis: `POST .../archive`
stamps `archived_at`, and list endpoints toggle visibility with
`include_archived`. Delete tombstones the row. Credentials additionally support
`.../mcp_oauth_validate` as a bounded read-only diagnostic; a credential still
referenced by any un-GC'd session cannot be deleted (mapped
`409 invalid_request_error`, never a raw constraint 500).

## Seams

### Signed-principal boundary (owner: auth)

- **Contract.** Requests reach this service only with a valid
  `X-Tetral-Internal-Principal` injected by the edge. This service verifies the
  signature, audience (`tetral-public-api`), expiry, method, and path, then
  attaches workspace, typed identity, credential and authority to the request
  context. API-key credentials carry their actual key ID; direct human and
  service tokens carry stable Engine identity IDs. Raw public API keys and
  Bearer tokens never reach this service.
- **Operation and resource ownership.** Actual router registrations declare
  semantic actions and use the common Authorizer. A denied operation does not
  query resources. Allowed collection/create actions use the verified typed
  workspace. Individual reads authorize their canonical service result before
  disclosure; nested lists authorize a parent proven by the successful
  tenant-scoped list. Mutations resolve the target's trusted identity before
  effects, then recheck eligibility in their own transactions; the lookup
  takes no lock.
  Session-family mutations resolve identity only: one read-only SELECT of the
  canonical ID, without assembling the public object, usage, agent version or
  provider authentication. Update, archive, event admission and resource
  attachment accept any Session that is not deleted, so an archived or
  archiving Session reaches its own archive or conflict result. Thread archive
  accepts a public, non-reviewer Thread of that Session, archived or not.
  Resource update and deletion accept an attached Resource of that Session. A
  target outside these rules, including another workspace's row, is `404`
  before any effect.
  Session creation retains its service-owned checks of all referenced agents,
  environments and vaults.
  The Session deletion lookup retains already-deleted Session rows so
  authorization preserves the idempotent Session delete.
  `workspace_full_access` is the only assignable role. Future resource policy
  filtering and pagination semantics are not implemented by this boundary.
- **Invariant a replacement must preserve.** No public handler may read identity
  from the request body or from client-supplied `X-Tetral-*` headers. Workspace
  authority is the verified principal alone.
- **Conformance.** `internal/httpapi/router_test.go` exercises the
  authenticated path; `auth` owns the principal-minting contract.

### SDK-compatibility surface

- **Models.** List and retrieve return `lifecycle: "active"`,
  `deprecated_at: null` and `retires_at: null`. Lifecycle means the Engine
  currently provides the model, not the provider's retirement schedule.
  `line` is `"opus"`, `"fable"`, `"sonnet"` or `"haiku"` for the four
  Anthropic entries and `null` for the other catalog entries.
- **MCP OAuth validation.** The refresh result's `http_response` is present
  only when `status` is `failed`. It then carries the token endpoint's status
  code and truncation flag, while `body` and `content_type` are always empty
  strings; the official API returns a scrubbed body instead. It is explicitly
  `null` for `succeeded`, `connect_error` and `no_refresh_token`. As in the
  official API, `mcp_probe` is `null` when the probe succeeds, and `refresh` is
  `null` unless a token exchange ran or the probe got a 401 with no stored
  refresh token (`no_refresh_token`). Engine refreshes before probing when the
  stored access token is expired or has no valid expiry time, and does not
  refresh after a 401; the official API refreshes after a 401.
- **Contract.** Errors use the SDK envelope
  `{"type":"error","error":{"type","message"},"request_id"}`, with the HTTP
  status chosen independently of the error `type`. The authoritative error set
  and status mapping are in `internal/httpapi/errors.go`, including the typed
  computer, Drive and repository errors. Two pagination families
  exist and a route keeps its SDK family: the `Page` shape
  (`has_more`/`first_id`/`last_id`, plain id cursors) and the `PageCursor` shape
  (`next_page`/`page`, signed opaque cursors bound to workspace, filters,
  ordering, and view). An empty `page`, which is how the SDK sends a null
  cursor, asks for the first page; any other empty query value returns 400.
- **Invariant.** Unsupported SDK *routes* (`/v1/messages`, user profiles,
  webhooks, deployments and deployment runs, self-host environment work APIs) are
  registered explicitly and answer `400 "unsupported SDK surface for this stage"` — a closed
  door, never an inert row that leaks partial behavior. The `multiagent` *field*
  is a different case (it is not a route): an Agent create or update accepts
  `null` or a `multiagent_20261001` block whose `predefined_agents` entries are
  pinned to a version on save, checked at that version, and returned as
  `{type: "agent", id, version}`; `workflows` and `advisor` read back
  `{type: "disabled"}`, and an enabled one or a `coordinator` block is
  `400 invalid_request_error` with the message `<field path>: <reason>`. A
  Session takes the block from its pinned Agent version for life, refuses it on
  update, and returns each listed Agent's whole definition at its pinned
  version.
- **Conformance.** `internal/session/sdk_compatibility_test.go`,
  `internal/vault/sdk_compatibility_test.go`,
  `internal/environment/sdk_compatibility_test.go`, and
  `internal/httpapi/sdk_compatibility_session_test.go` pin the wire shapes;
  `internal/session/pagination_test.go` pins the cursor binding.

### Admission fence + same-transaction enqueue (owner: this service)

Event admission also reads the shared child-close fence. A tool confirmation
targets its pending Tool Use's thread, so a child confirmation can reach the
committed-close branch even though ordinary user messages target Main. The API
role needs `session_bridge_operations SELECT` to inspect the close receipt;
Bridge remains its writer. Without a receipt or terminal source Tool Result,
the close fence rejects admission without persisting an event or Queue job.

- **Contract.** Work leaves this service only as durable facts. The recurring
  pattern is one PostgreSQL transaction containing both the business rows and the
  `queue_jobs` rows: an admitted `user.message` writes its events and the
  `runtime_input` job together; Session delete writes the tombstone and
  cleanup identity atomically.
- **Invariant.** Session create records the computers and resource
  declarations in the same transaction as the Session.
  The production path is
  `internal/httpapi.SessionHandler -> internal/session.Service ->
  internal/session.PostgreSQLSessionStore -> internal/dbconnect.Client`; the HTTP
  layer must not wire a session manager into `/v1/sessions`.
- **Conformance.** `internal/session/postgresql_transaction_proof_test.go` and
  `internal/session/postgresql_store_controlplane_test.go`.

### Master-key encryption of write-only secrets

- **Contract.** This service is one of the platform master-key holders. The
  primitive is AES-256-GCM with random nonces
  (`internal/encryption.AES256GCMEncryptor`, aliased as `internal/vault.Encryptor`
  and constructed from a hex-encoded 256-bit master key). It encrypts inbound
  secret material on the way in — vault credential secrets and the
  `github_repository` `authorization_token` — and decrypts only where a read or
  update path requires plaintext (presence flags, OAuth rotation, the bounded
  diagnostic). Secret fields are write-only in and redacted out; refreshed OAuth
  material re-enters through the same credential update path.
- **Invariant a replacement must preserve.** Secret material never appears in any
  response or log. The redacted response keeps routing metadata only (`type`,
  `mcp_server_url`, non-secret `refresh` fields) and omits every secret
  (`access_token`, `refresh_token`, `client_secret`, `token`).
- **Conformance.** `internal/vault/encryption_boundary_test.go`,
  `internal/vault/validation_security_test.go`,
  `internal/encryption/aesgcm_test.go`.

### Environment admission

- **Contract.** The Environment API is Cloud-only: admission requires
  `config.type = cloud` and rejects any other config type with `400`. When
  `config` is omitted on create, the API creates a Cloud environment with
  `networking.type = unrestricted` and empty `packages` (the canonical default).
- **Packages.** `config.packages` carries per-manager arrays over a closed
  manager set — `apt`, `cargo`, `gem`, `go`, `npm`, `pip`. Admission stores
  them with the Environment; Engine never builds or verifies a machine image
  from them.
- **Networking.** Networking accepts `unrestricted`, `blocked`, or
  `cidr_allow_list` with a comma-separated CIDR `network_allow_list`.
  Domain-name allow-lists are rejected; the backend never resolves domains into
  CIDRs on the caller's behalf. A computer copies its Environment's
  `networking` when it is added to a Session; updating the Environment later
  does not change that computer.
- **Session references.** A Session's Environment is the one its first cloud
  computer names. Deleting an Environment that any computer row names,
  attached or detached, answers `400 invalid_request_error` with
  `environment has session references` and keeps the row. The foreign key
  `computers_environment_fk` holds this against concurrent writes: a deletion
  that meets a computer added meanwhile gets the same `400`, and a computer
  added for an Environment deleted meanwhile gets the `404 not_found_error`
  `environment not found` of an unknown Environment.
- **Conformance.** `internal/environment/input_test.go`,
  `internal/httpapi/environment_delete_reference_integration_test.go`,
  `internal/httpapi/environment_delete_race_integration_test.go`.

### Event boundary (owner: event-stream)

- The inbound admission `POST /v1/sessions/{session_id}/events`
  (`sessionEventHandler.appendClientEvents`) and the two GET event-list surfaces
  are served here through `internal/eventstream`'s list handler, because they are
  part of this service's admission and queue partnership. The SSE stream routes
  and the public Events API contract belong to the **event-stream** service.
  Inbound admission is batch-atomic (the whole batch validates before any row
  commits), preserves per-thread and session-global order, and dedupes retries by
  optional `Idempotency-Key`.

### Outbound boundary

- This service never calls Runtime Pod, Bridge or Gateway — it holds no gRPC
  clients to any of them. The queue and the database are its only outbound
  facts. It returns after durable admission, never after execution.

## Testing guide

| Suite | Proves |
| --- | --- |
| `internal/httpapi/router_test.go`, `internal/httpapi/session_handler_test.go` | routing, principal-gated admission, per-route status/error mapping |
| `internal/httpapi/sdk_compatibility_session_test.go`, `.../sdk_compatibility_session_integration_test.go` | the public Session wire shape matches the SDK |
| `internal/session/sdk_compatibility_test.go` | Session DTO/field/immutability rules (`vault_ids` and `providers` create-time-only) |
| `internal/session/postgresql_transaction_proof_test.go` | business rows and `queue_jobs` commit in one transaction; the admission fence holds |
| `internal/session/pagination_test.go`, `.../postgresql_store_pagination_filters_test.go`, `internal/httpapi/session_page_token_integration_test.go` | signed `PageCursor` binding and list filters |
| `internal/vault/sdk_compatibility_test.go`, `internal/vault/encryption_boundary_test.go`, `internal/vault/validation_security_test.go` | credential wire shape, write-only secret redaction, encryption at rest |
| `internal/environment/sdk_compatibility_test.go`, `internal/environment/input_test.go` | Cloud-only Environment admission and CIDR-only networking |
| `internal/drive/commit_test.go`, `.../redact_test.go`, `.../retention_test.go`, `.../upload_budget_test.go`, `internal/httpapi/drive_handler_test.go` | the developer drive API: commits and path rules, version reads and redaction, restore, the change list and its stream, retention and the upload budget |
| `internal/httpapi/drive_skill_handler_test.go` | Skills published from a drive: archive rules, entries and republishing |
| `internal/httpapi/session_computer_integration_test.go` | a Session's computers: the entry checks, additions only to an idle Session, the computers at creation, fixed repositories, one `session.prepare` for an online user computer and the `session.prepare` size limit |
| `internal/httpapi/session_event_handler_test.go`, `internal/sessionevent/service_test.go`, `internal/sessionevent/idempotency_retention_test.go` | batch-atomic event admission, per-type rejection, targeted interrupt custody, idempotency-key replay/conflict, no receipt access without a key, the exact 24-hour expiry at the post-lock database admission time, rollback of a replacement, and replacement versus Cleanup pruning in either order |
| `services/api/startup_config_error_test.go`, `.../startup_config_surface_test.go` | the process fails closed on invalid startup config |
| `services/api/tetralapi_test.go`, `.../startup_test.go` | end-to-end service bootstrap |

If a PR changes the admission fence, a route family's public surface, the
pagination or error contracts, the create-time-only field rules, the
same-transaction enqueue pattern, or the event admission caps in this folder,
it updates the matching section here.

## Process diagnostics

The command follows the shared [Go process diagnostic contract](../../internal/workload/README.md#diagnostics)
for the restart-only `TETRAL_LOG_*` controls, the default Info level, bounded
suppression summaries, diagnostic drop and sink-failure metrics, and the
diagnostic close after listeners and business resources.

HTTP boundary records (`http.request.completed` for every request and
`http.request.failed` for a 5xx) and authorization
decision records carry `request.id`, the API's own `req_` ID that is also the
`request-id` response header and error `request_id`. After the Auth-signed
principal verifies, they also carry its signed request ID as `edge.request.id`,
which equals the `request.id` of the Auth Check record for the same edge
request. An incoming `X-Request-Id` header never supplies either value.

The production application closes its database and object-client trust observers
after HTTP requests join. A router returned by `BuildRouter` implements
`io.Closer` for object clients it created; explicitly supplied test clients remain
caller-owned. Construction failure closes any newly created object client.

A configuration validation error of another package (`blob.ConfigError`,
`auth.WeakBootstrapKeyError`) becomes a `workload.ConfigError` in one place,
`asStartupConfigError` (`tetralapi.go`), so the startup failure record states
`config_error` and the problem; only configuration validation sites call it, and
database, schema and blob store construction failures stay `startup_error`.
Every message so converted names a configuration key and never a value.
`EnsureDataDir` names `ENGINE_DATA_DIR` and the rejected mode but never the
path, which can hold a secret-shaped segment. `ValidateVaultKey` checks that
`ENGINE_VAULT_KEY` is hex before `encryption.NewAES256GCMEncryptor` decodes it,
because the `encoding/hex` error echoes the offending byte.

## Public backend TLS

`TETRAL_HTTP_TRANSPORT` defaults to `plaintext` for the standard routed profile.
The hardened profile selects `native-mtls` on the existing business listener and
requires `TETRAL_HTTP_TLS_CA_PATH`, `TETRAL_HTTP_TLS_CERT_PATH`,
`TETRAL_HTTP_TLS_KEY_PATH` and the exact `TETRAL_HTTP_TLS_EDGE_CLIENT_URI`.
The server verifies the edge client certificate and full role URI before HTTP
admission; Envoy verifies this service's DNS/server identity independently.
There is no additional plaintext business listener. Health/metrics use their
separate restricted listener.

Mount the complete CA/certificate/key directories read-only without `subPath`.
The shared validated loader activates valid generations for fresh TLS handshakes,
preserves established requests during leaf renewal, and retains valid last-known-good
material after malformed replacement. Its observer closes only after the public
listener and admitted requests join. CA replacement follows the
[native CA rotation order](../../deploy/cert-manager/README.md); at this
receiver, old connections drain through the service's bounded drain/join and
restart, because removing trust alone does not retire an established connection.
The [deployment guide](../../deploy/helm/tetral/README.md) owns Secret
projections, native role issuance and profile prerequisites.
