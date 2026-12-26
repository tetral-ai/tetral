# api

## Responsibilities

The request/response half of the platform's public API surface: every SDK
route that answers immediately terminates here. The service validates the
request, writes durable rows, and returns — it executes nothing. It is one part
of the public entry ([`services/entry`](../README.md)). Every request is
admitted inside the process before a handler runs (`auth.AdmissionMiddleware`):
the raw API key or Bearer token is removed, and the handler takes workspace
authority from the admitted principal in the request's context alone. When admitted work needs
Runtime delivery or cleanup, the service writes the row that says so in the
same transaction as the business rows, and Agent Controller finds it there. Computer preparation
instead writes a connection instruction and notifies the connection owner;
Drive commits publish their durable sequence through a database notification. The HTTP layer lives in
`internal/httpapi`; each public surface has a domain package behind it
(`internal/session`, `internal/computer`, `internal/drive`, `internal/vault`),
secrets are encrypted by
`internal/encryption`, and the routes are assembled by `BuildRouter`
(`tetralapi.go`). Those `internal/…` domain packages are shared packages at the
repository root; this package wires them together but does not own their
trees.

### Replica and request lifetime

API replicas use the same durable database and object store with independent
client pools. A Session created or updated through one replica is visible
through another after commit; the admitted principal and database workspace
scope determine access on every request. The existing event append
`Idempotency-Key` contract preserves the same event and inbox identity after
a response is lost, for 24 hours after the original admission. Session creation
has its own `Idempotency-Key` contract: after current authorization and request
fingerprint checks, a committed replay returns the original Session even when
creation dependencies have since been archived. Computer addition has a required
key and replays its recorded computer for the Session lifetime. Writes without a replay contract
must be reconciled through their read surface after an uncertain response.

Shutdown removes readiness and new HTTP admission, lets admitted requests
finish within the service budget, then cancels and joins remaining handlers
before closing shared-store clients. An event append canceled before commit
rolls back its event and inbox writes together. The replica composition
uses two Auth/API instances over their public HTTP routes and independent
database observations to exercise these boundaries.

### Boot requirements

Booting requires `TETRAL_DATABASE_URL`, `ENGINE_VAULT_KEY` and the object store
settings; the rest are optional or test-only as noted.

| Variable | Purpose |
|----------|---------|
| `TETRAL_DATABASE_URL` | PostgreSQL address of the one account. Without a CA path its `sslmode` decides the transport. PostgreSQL 18 is the tested target. |
| `TETRAL_DATABASE_TLS_CA_PATH` / `TETRAL_DATABASE_TLS_SERVER_NAME` | Optional CA bundle path and expected database DNS name; a CA path forces verified TLS with no plaintext fallback. |
| `TETRAL_BLOB_REGION` / `TETRAL_BLOB_BUCKET` / `TETRAL_BLOB_ACCESS_KEY` / `TETRAL_BLOB_SECRET_KEY` / `TETRAL_BLOB_ENDPOINT` | The object store of attachments and drives, checked at start by `internal/blob` `LoadConfig` and `AssertProductionReady` with no request to the store (`internal/blob/README.md`). A missing or invalid setting fails the start with a `startup.failed` record of class `config_error` that names the setting and holds none of its values. |
| `TETRAL_BLOB_DIRECTORY` | The folder object store; `tetral-server start` sets it, and then no S3 variable may be set. |
| `TETRAL_BLOB_TLS_CA_PATH` / `TETRAL_BLOB_TLS_SERVER_NAME` | CA bundle and expected endpoint name of an S3 object store. |
| `TETRAL_TEST_DATABASE_URL` | Test-only administrative DSN for focused `go test`; not read by the running server. The helper clones one immutable schema template into a private database and unique NOBYPASSRLS login per test. |
| `ENGINE_DATA_DIR` | Optional; defaults to `/var/tetral`. Local filesystem state root — control-plane records never live here, so moving it migrates no SQL data. |
| `ENGINE_VAULT_KEY` | 32-byte hex AES key encrypting vault credential secrets at rest; never carries request authentication. |
| `TETRAL_API_DRIVE_UPLOAD_BUDGET_BYTES_PER_MINUTE` | Optional; defaults to `500000000`. The per-minute amount of each Workspace's drive upload budget, shared with the computer-hub through `drive_upload_budgets` (`internal/drive`); startup refuses a value below `65536`, the least a request counts. |

Startup verifies the installed schema and that the database account is
neither a superuser nor `BYPASSRLS` before the entry opens its listener. It
never migrates schema. An unprepared,
outdated, or incompatible database stops startup with a safe `startup.failed`
log; it does not trigger a repair.

`tetral-server init` prepares the database before the services start. See [database preparation](../../../database/README.md) for ordering,
failure handling and migration diagnostics.

### Workspace isolation

Isolation rests on the admitted principal, `workspace_id` in every primary
key, and a database-enforced isolation policy. Admission attaches the resolved
workspace to the request context,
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

All public endpoints require an admitted credential.

| Group | Status |
|-------|--------|
| Sessions | Live create/list/get/update/archive/delete, session computers (add, get), and session drive bindings (add, change access, remove) |
| Session threads | Live read surface under `/v1/sessions/{id}/threads` (list, get, archive) |
| Session events | Live `POST /v1/sessions/{id}/events` (the admission-capped agent/session input path) and `GET` list. The SSE surfaces are owned by the `event-stream` service |
| Agents | Live create/list/get (optionally at a specific version via a query parameter)/update/archive/version list. A version is read through the get route's version selector |
| Vaults + Credentials | Live create/list/get/update/archive/delete |
| Drives | All `/v1/drives` routes of the developer drive API live when a BlobStore is configured; without one they are not registered |
| Models | Live `GET /v1/models` and `GET /v1/models/<model ID>` (the ID's `/` written as a plain path separator), served from the in-code catalog. The list takes `limit` (1 or more, 20 by default, above 100 read as 100) and `page`, the `next_page` of the page before, and answers `{data, next_page}` in catalog order; a `page` that is no `next_page` of this list is `400`. `include=endpoints` adds to each row `endpoints`, the values a provider API key may give `auth.endpoint_id` for the model: the provider's own, its ID being the provider's and `default` true, the one a key stored without naming one is bound to, each with the `default_effort` of the model there. A model the provider's standard API does not serve (Kimi K3.2 Flash) lists none, and an operator's endpoints are never listed. `effort` gives the levels the model takes, its `default`, and in `default_policy` whether the Engine or the endpoint decides that default |
| API keys | Owned by the `auth` service |

### Session computers

`internal/httpapi/computer_handler.go` and `internal/session/computers.go`
serve the computers of a Session on `internal/computer`, the one writer of new
computers. An entry is `{instance_id?, working_directory?, networking?,
drive_exclude?}`; any other member, `type` included, is refused. Without
`instance_id` the computer is `ephemeral`: a sandbox a Computer Controller of
the Workspace starts on the computer's first use, owned by this Session. With
`instance_id` it is `persistent`: the registered instance it names, which
connects by itself and which several Sessions may use at once. In an entry a
member set to `null` counts as absent. Session creation takes `computers`:
absent or `null` it is one ephemeral computer at `/workspace`, and an empty
list is a Session with no computer, which stores none and asks for none, and
to which computers can be added later. The three forms are three different
requests: one sent again under its `Idempotency-Key` answers the Session it
created, and another form under that key is `409
idempotency_conflict_error`. The Agent's tools are offered to the model
whatever computers the Session holds; with none, the Runtime tells the model
so and refuses a tool that runs on a computer
([Runtime core](../../agent-runtime/crates/core/README.md)). A
Session may hold any number of ephemeral computers and each instance at most
once. Each entry is checked in this order, and nothing is written when one
fails: the instance it names, `working_directory` (`/workspace` by default on
an ephemeral computer, required on a persistent one), `networking` and
`drive_exclude`. `networking` is `{type: "blocked" | "unrestricted"}`:
`unrestricted` by default on an ephemeral computer, `blocked` by default on a
computer of a `sandboxed` instance, and refused on a computer of a
`permissive` instance, which enforces none. A failure answers `400
invalid_request_error`, `404 not_found_error` (an unknown instance), `409
instance_not_attachable_error` (an ephemeral or deregistered instance) or
`409 computer_already_attached_error` (an instance named twice, already
attached to the Session, or removed from it with its computer's closure still
`closing` or `unknown`). The computer object's `kind` is `ephemeral` or
`persistent` and its `isolation` `permissive` on an ephemeral computer or,
on a persistent one, its instance's `isolation` at the addition. A computer
of a permissive instance has no `networking`: the public object holds `null`
and the machine row leaves the member out. An ephemeral computer's
networking goes to the Computer Controller in the claim result, and the
Computer Controller enforces it outside the sandbox; a sandboxed instance's
own sandbox enforces it there. An ephemeral computer starts `waiting` with no
instance and no request; a Computer Controller of the Workspace is asked for
a machine only when a tool call is admitted to it. Drive
exclusion paths are limited to 1,024 bytes including the optional trailing
slash, matching the machine protocol.

`POST /v1/sessions/{session_id}/computers` adds one entry to an idle Session
and answers `201` with the computer object. It requires `Idempotency-Key`
(trimmed, 1 to 255 bytes, scoped to the credential, method and path, kept in
`computer_idempotency_records` for the Session's life); a replay answers the
same computer as recorded, also after it was removed and closed, a changed body `409 idempotency_conflict_error`. Session
creation takes the same optional key and replays the same Session. `GET
/v1/sessions/{session_id}/computers/{computer_id}` answers an `attached`
computer, or a `detached` one still `closing` or `unknown`; otherwise `404`.
`DELETE /v1/sessions/{session_id}/computers/{computer_id}` removes an
`attached` computer of an idle Session under its runtime mutation lock: it
detaches the computer with a `removed` machine message and sends
`session.close` for its live binding (`internal/computer.Detach`). It answers
`409 invalid_request_error` while the Session runs. Removing every computer
leaves the Session with none; nothing replaces them. A `detached` computer is answered from its closure, with no
idle check: `202` with the computer object while it is `closing` or
`unknown`, `204` once it is `closed`. Session archive and deletion detach
every attached computer the same way in their transaction, with no machine
message. A computer's open Computer Controller request stays as it is.
Every Session object carries `computers`, its `attached` computers in
addition order. An instance's `computer_count` counts the computers attached
to it.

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
Session mutations and answers `409 invalid_request_error` while the Session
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
`internal/drive`. The writer of every
version a route creates or redacts is the request's credential: `api_actor`
for an API key, `user_actor` or `service_account_actor` for a direct token,
and `service_account_actor` with `service_account_id` `operator` for the
operator key.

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
  the `file` part into the drive and writes it in one `drive.ModeAllOrNothing` commit.
- `drives.skills.upload` (`internal/httpapi/drive_skill_handler.go`) refuses
  a declared `Content-Length` above 32,505,856 bytes the same way, then takes
  the budget, stages the one part `archive` (at most 30,000,000 bytes) and
  checks it with `internal/drive/skillpackage`, the only checker of a drive
  Skill's `SKILL.md`. Common ZIP comments, extra fields and DOS attributes are
  accepted; raw UTF-8 names and file types remain validated, with Unix owner
  execute bits preserved. See its [behavior table](../../../internal/drive/skillpackage/README.md). A valid archive replaces `<skills_path><name>/` in one
  `drive.ModeAllOrNothing` commit. `drives.skills.list` and `drives.skills.retrieve`
  check each Skill's `SKILL.md` when they read it and report a failed rule in
  `error`.
- `drives.changes.stream` is SSE: each API process holds one LISTEN connection on
  `tetral_drive_changed`, opened when the router is built and closed with it;
  it reconnects after a failure, which writes
  `drive_changes.listener_disconnected`. Every event is `event: drive.changed`
  with `{drive_id, seq}`: a stream first sends the drive's `last_seq` when it
  is above 0, then one per commit notice; notices a slow client has not
  received merge into the highest `seq`. After a LISTEN reconnect every stream
  gets its drive's `last_seq` again. Quiet streams flush comment heartbeats every
  30 seconds, and a write that does not complete within 10 seconds ends the
  stream. Comments carry no sequence or change record. Callers reconnect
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
| Principal | The entry admits the credential inside the process (`auth.AdmissionMiddleware`, [auth](../auth/README.md)). Workspace authority comes from the admitted principal's workspace alone. | `401 authentication_error`; a failure of the check itself `500` `internal error` |
| Workspace header | A supplied `X-Tetral-Workspace-Id` must have exactly one nonempty value equal to the admitted principal workspace. A missing header is allowed; the header never supplies authority. API, Auth API-key routes and Event Stream share this check before operation authorization, with one denial audit event. | `403 permission_error` |
| Operation | Every registered business route, including authenticated stubs, declares a semantic action from `internal/auth`. The common Authorizer checks the admitted principal's explicit operation ceiling against its typed workspace before any resource lookup. | `403 permission_error` |
| Request text | Public request text must not contain U+0000, because Engine stores text in PostgreSQL, which cannot store it. After the Operation step, `httpapi.PublicOperationHandler` rejects a decoded path, query parameter name or query value that contains U+0000 or is not valid UTF-8, on every business route of api, auth's `/v1/api_keys` and event-stream (a path that is not valid UTF-8 normally fails the Principal step's path match first, with 401). Each JSON body reader rejects U+0000 in any string or object key. Both checks run before any lookup or write, so a rejected request stores nothing and writes no idempotency receipt. API key `name` and SKILL.md `description` are checked by their owners. Drive file content and skill package file bodies may contain U+0000. The official API does not document how it handles U+0000. | `400 invalid_request_error` |
| Selector binding | Client-supplied `workspace_id`, `session_id`, `vault_id`, etc. are selectors, never authority. Every query binds `Principal.workspace_id` plus the route selector. | — |
| Cross-workspace / missing | Never falls back to another workspace, default resource, or default credential. | `404 not_found_error`, or `403 permission_error` where an authenticated-but-forbidden action exists |
| Query names | Every operation takes the query names its route declares (`OperationRoute.Query`, `internal/auth/operations.go`) and no other. After the Request text step, `httpapi.PublicOperationHandler` refuses an undeclared name, `beta` included, on every business route of api, auth and event-stream; the token exchange takes none. | `400 invalid_request_error` naming the parameter |
| Input values | The route's query or body decoder rejects a malformed value before any lookup. A `created_at[...]` list filter must be an RFC3339 timestamp as Go's `time.RFC3339` parses it, the form the SDK sends: uppercase `T` and `Z`, seconds 00–59 with an optional fraction, and `Z` or a `±hh:mm` offset; the event list passes it to PostgreSQL as four-digit-year UTC text, so it also requires a UTC year of 1–9999. An Agent version (`version`, `agent_version`, Session `agent.version`) must be an integer from 1 to 2147483647, the positive range of the PostgreSQL `integer` it is stored as. A credential URL (`auth.mcp_server_url`, `auth.refresh.token_endpoint`) is at most 2048 bytes after canonicalization, which keeps the MCP server URL unique btree index entries within PostgreSQL's size limit. | `400 invalid_request_error` naming the field |

Tenant isolation rests on the admitted principal with `workspace_id` in every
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
computer addition — requires the
projected status to equal `idle` exactly, read under the Session's runtime
mutation lock: any non-`idle` status (`running`,
`rescheduling`, or `terminated`) is rejected with
`409 invalid_request_error`. Archive and delete need the status `idle` or
`terminated` and nothing else: no work inside the Engine refuses them. An
archive voids the inputs the Session has not started
([session](../../../internal/session/README.md#archive)).

### Session field mutability

| Field | Rule |
| --- | --- |
| `agent` version | canonicalized and pinned to an immutable version at create |
| `vault_ids` | create-time-only; must be supplied explicitly (empty list allowed); any update payload carrying it is `400 "field is immutable"` |
| `agent.model.effort` | create-time-only: inherited from the pinned version, or given in `agent_with_overrides`; no update of a Session or a thread takes it ([Effort](#effort)) |
| `providers` (credential selector) | chosen at create; an update may replace the credential of a provider that has one, while nothing of the Session is unfinished ([Changing a credential](#changing-a-credential)). At create, omitted or `{}` means platform-hosted provider access for every model (no credential row). |
| `reviewer_instructions` | create-time-only and optional: 1 to 65,536 bytes holding more than white space, else `400 invalid_request_error` "reviewer_instructions must hold 1 to 65536 bytes and more than white space"; stored in `sessions.reviewer_instructions` and shown on the Session object (`null` when not given); any update payload carrying it is `400 "field is immutable"`. The Session's Approval Reviewer judges by this text in place of the built-in policy (`services/agent-runtime/crates/core/README.md`) |
| `title`, `metadata`, runtime-visible `agent.tools` / `agent.mcp_servers` | mutable only when the session locks `idle` |

`providers` maps a provider ID to a credential, at most one entry for each
provider. Admission checks it at create:

| Check | Failure |
| --- | --- |
| `providers` and each of its entries are JSON objects that repeat no key, the same with or without `Idempotency-Key`; a body naming one provider twice is never read as its last entry | `400 invalid_request_error` "providers must be an object without repeated keys"; nothing is created |
| every key is the provider of the main model or of the model of an Agent that `multiagent.subagents.predefined_agents` lists, read at its pinned version; `providers` with entries needs `vault_ids` | `400 invalid_request_error` |
| each entry's credential is in one of the Session's `vault_ids`, belongs to the authenticated workspace, is neither archived nor revoked, has the auth type `provider_api_key` or `provider_oauth`, and is for that provider | `403 permission_error` |
| each model the Session may use, the main model and each listed Agent's model, is in the lineup, and its provider has an entry or is platform-hosted (`agent.PlatformHostedProviders()`: `anthropic`, `openai`, `deepseek`, `stepfun`, `minimax`) | `400 invalid_request_error` naming the model and its provider; nothing is created |
| a credential bound to an operator's endpoint: its rule and address are configured as when the key was stored, the rule's workspace is the Session's, the Session's metadata holds every pair of the rule, and the endpoint maps every model the Session may use of that provider | `403 permission_error` "the endpoint of the provider credential does not admit this Session"; nothing is created |

A provider API key names its endpoint with `auth.endpoint_id`: omitted, or the
provider's ID, is the provider's standard API. A new Kimi or GLM key is bound to
that address and shows the provider's ID as its endpoint; a key of another
provider shows none. A Kimi or GLM key stored before keys were bound this way
shows none either and stays at the provider's coding address, through a
rotation too; a new key for a coding address needs an endpoint the operator
registered. An operator's endpoint
([handbook](../../../docs/bootstrap.md#provider-endpoints)) binds the key at
create to the one rule that the credential's workspace and metadata meet, or
answers `400 invalid_request_error` "auth.endpoint_id names no endpoint this
credential may be bound to", the same for an unknown, refused or ambiguous
endpoint, and no provider is called. The endpoint never changes (`400`
"auth.endpoint_id is immutable"), and a rotation keeps it: `{"auth":{"token":"…"}}`
rotates every key. A Kimi or GLM key that shows no endpoint refuses its
provider's ID as well, which would name another address than the key has. A
metadata update of the credential, or of a Session that uses it, that drops or
changes a pair of the rule is `403 permission_error`.
`include=compatible_models` on a credential's read or list adds
`auth.compatible_models` to each provider API key: the lineup's models it serves
now, none once it is archived or revoked or its rule or address changed.

A Session holds one `session_provider_auth` row for each entry. Admission reads
no platform key and never calls a provider to test a credential; the Gateway
chooses the key of each model request by the provider of its model
(`services/gateway/README.md`). Credential material never reaches a Session's
computers.

#### Changing a credential

`POST /v1/sessions/{id}` with
`{"providers":{"deepseek":{"credential_id":"<another credential>"}}}` replaces
the credential of the providers it names and keeps the others. It applies to
every thread of the Session, a sub-agent spawned later included, starts no
model request, and keeps the Agent version, the effort, the history, the
computers and the Drives. It is one transaction with the other fields of the
update: a refusal changes none of them. After a lost answer, read the Session.

| Refusal | Answer |
| --- | --- |
| `null`, `{}`, a removed entry, a provider for which the Session has no credential, so also a Session on platform keys | `400 invalid_request_error` |
| an unknown credential | `404 not_found_error` |
| of the credentials the Session would then have, the kept ones included, one is outside its `vault_ids`, archived, revoked, for another provider or bound to an endpoint that does not admit the Session, its metadata after the update and each of its models | `403 permission_error`; two credentials revoked at once are replaced in one update |
| a model of the Session would lose its effort at the new endpoint. An effort that only the endpoint knows (`model_effort_source` `provider`) is kept only by a credential of the address and the model name there that the Session was created with, however the operator has edited the endpoints since | `400 invalid_request_error` |
| the Session has unfinished work | `409 invalid_request_error` at once; nothing is queued, interrupted or retried |

Unfinished work is all that can still lead to a model request without a new
message, in any thread:

| Still open | Ends when |
| --- | --- |
| a turn that runs, is rescheduled or recovers, an input not yet taken, a sub-agent's work or its answer on the way | the turn or the input settles |
| an approval or a custom tool result that is awaited | it is answered, or the turn is interrupted, and the turn settles |
| a command that runs on in the background, since its end starts a turn | the command ends and that turn settles; an interrupt leaves a command that runs on. A command runs at most 30 minutes from its start, so a refusal for it can last that long |
| a summary the Runtime asks for in the background, while the Session shows `idle` | the summary is stored or fails, its thread leaves the Runtime's memory, or the Runtime is lost |

The parked notice of a closed sub-agent does not count: it is read only once
the sub-agent is reopened, and then with the new credential. Rotating a key
under the same `credential_id` needs none of this and never waits.

#### Effort

`model.effort` is a level of the model, `"high"` or `{"type":"high"}`; answers
give the object. `GET /v1/models` lists each model's levels; any other level is
`400 invalid_request_error`, before anything is stored.

| Where | Omitted |
| --- | --- |
| Agent create | the model's default |
| Agent update | the same model keeps the stored level; another model starts at its default |
| Session create, no `model` in `agent_with_overrides` | the level of the pinned version |
| Session create, `model` in `agent_with_overrides` | the model's default, not the version's level |

`{"agent":{"type":"agent_with_overrides","id":"<agent>","version":1,"model":{"id":"deepseek/deepseek-flash","effort":"max"}}}`
starts a Session at a level of its own with no new Agent version. `model.id`
must be that of the pinned version, also when a later version has another, and
only the effort may differ. The main thread, inline sub-agents and copies of
the Session's Agent run at the Session's level, a listed Agent at that of its
own version, an earlier version of the same Agent included. Later versions and
changes of credentials leave the levels of a Session as they are.

`model_effort_source` beside the `model` of an Agent, a Session and a thread
says where the level comes from: `explicit`, `default`, or, on a Session and its
threads, `provider` when the address of a key decides it and the Engine does not
state it; `model.effort` is then absent, as it is on an Agent whose default the
address of the key will decide. A Session of a Kimi model created before efforts
were stored reads that way. On a key with no endpoint it was at the coding
address, whose level it keeps when its credential is changed to another address;
on a key of an operator's endpoint there is no record of the model name it was
asked under, and its credential cannot be changed. A newer Session that reads
`provider` asks its model only while the endpoint has the address and the model
name of the creation: once the operator gives the model another name there, its
next model request, also one after a tool result, ends the turn with
`credential_unavailable` and nothing is sent. It goes on with its history when
the name is back or with a credential whose endpoint still has it. The Approval
Reviewer has its own effort.

The public `model` field takes the `provider/model` form (a shorthand string or
`{ id }`, the object also with `effort` and `context_window_tokens`); providerless IDs are rejected at admission. The engine is the
sole model gatekeeper — Agent create and update, and Session create for the
pinned Agent version and each listed Agent, reject any ID outside the lineup
`agent.SupportedModelIDs()` with `400 invalid_request_error` and the message
`agent.UnsupportedModelMessage()`, which enumerates it: `openai/gpt-6.2-astra`,
`openai/gpt-6.2-sol`, `openai/gpt-6-luna`, `anthropic/claude-opus-5-5`,
`anthropic/claude-fable-5-2`, `anthropic/claude-sonnet-5-5`,
`anthropic/claude-haiku-5-5`, `deepseek/deepseek-flash`,
`moonshotai/kimi-k3.1-pro`, `moonshotai/kimi-k3.2-flash`, `zai/glm-5.4`,
`stepfun/step-5`, `minimax/minimax-m4`. A stored Agent version whose model
left the lineup is refused the same way by an update that omits `model` and by a
Session create; an update that names a lineup model succeeds. Such a version
still reads as it was stored. The API file names a model two ways: a request
names one of the lineup (`EngineAgentModelID`, an enum, in the bodies of Agent
create and update only), and an answer names any model by its shape
(`EngineResponseModelID`, a `provider/model` string; `ModelInfo.line` likewise
a string of a fixed shape). An answer therefore reads the same for a model of
the lineup, one that left it (now `zai/glm-5.3`) and one a later release adds,
which a rollback leaves in the database, and a strict client's page of Agents
or Sessions is never refused for one row's model. What decides a model stays
closed: the request enum, the lineup check above, the refusal below and the
Gateway's own catalog, which refuses a model it does not list
(`services/gateway/README.md`). A Session that may use a model outside the
lineup, as its Agent's own or a listed Agent's, takes only `user.interrupt`:
any other event is refused with `400 invalid_request_error` naming the model,
before anything of the request is stored, and no model is asked
(`sessionevent.WithModelOutOfTheLineup`). `model.speed`,
`approval_mode`, a Session's `budget` and `deployment_id` do not exist: a
request that carries one is `400 invalid_request_error`, and no answer holds
one.

### Thread lifecycle

Public thread APIs operate on threads with `visibility = public`; internal
approval-reviewer threads are never returned. Thread status is one of `running`,
`idle`, `rescheduling`, `terminated`.

A thread's `current_context_tokens`, alike in its list item, its detail and
its archive answer, is read from `session_model_requests` when the thread is
read (`runtimecontrol.CurrentContextTokensTx`): the uncached input, cache read,
cache write and output tokens of the thread's most recent `completed` model
request, an ordinary request or an approval review, whose context reaches its
latest compaction: the request a Runtime that loads the thread receives as its
latest completed one (`runtimecontrol.LatestEndedModelRequestTx`). It is
`null` before such a request and after a compaction until the next one
completes; a tool result, and a request that fails or is interrupted, leave it
as it was.

| Archive target | Result |
| --- | --- |
| a thread that is not `idle` (`running` or `rescheduling`) | `409 invalid_request_error` `session thread must be idle to be archived` |
| primary thread (`sessions.main_thread_id`) while the Session is not `idle` | `409 invalid_request_error` `the primary session thread can be archived only while the session is idle` |
| an idle thread with inputs it has not started, or with calls that wait for the client's approval | archived: its mailbox rows `queued`, `delivering`, `accepted` and `parked` become `cancelled` (`runtimecontrol.VoidThreadInputsTx`), and the waiting approvals and the scripts still running with their calls that wait for the client are closed out as at a Session's archive (`runtimecontrol.CloseOutArchivedThreadApprovalsTx`) |
| already archived | idempotent — returns the current archived thread DTO |
| missing or invisible | `404 not_found_error` |

A thread's archive takes the Session's lock before the thread's row, the order
a Runtime's writes take them in, so an archive and a Runtime's start of a run
on that thread at the same moment are stored one after the other and neither
ends in an internal error
(`TestEngineChainAThreadArchiveAndARuntimesStartOfARunAtTheSameTimeBothEndWithNoInternalError`).

Once the primary thread is archived its input lane is closed: `user.message`
admission targeting an archived `main_thread_id` is rejected at the session
admission fence.

### Events admission (`internal/sessionevent`)

`POST /v1/sessions/{session_id}/events` is the write half of the public Events
API, served here. The read half — the `GET` list snapshots and the two SSE
streams — is documented by the **event-stream** service; see
`services/entry/eventstream/README.md` (the list endpoints are compiled into this
service through the shared `internal/eventstream` reader, the SSE streams into
the event-stream binary, as the *Event boundary* seam below records).
The route accepts the SDK batch shape `{events: […]}` and returns `{data:
[Event…]}` with the flattened fork-SDK event union (`type`, `id`,
`processed_at`, and the variant's fields at top level). Admission validates the
whole batch before any row is written; it runs behind the session admission
fence and writes the inputs' mailbox rows in the same transaction (see the
*Admission fence* seam). The input-event union and per-type
rejections are stated by the event schemas of `api/engine-v1.openapi.json`;
this README does not restate that matrix.

| Input `type` | Admission in this stage |
| --- | --- |
| `user.message` | Supported. Writes `session_events` and the `session_runtime_inbox` row (`input_kind = messages`) in the same transaction. Targets `sessions.main_thread_id`. |
| `user.interrupt` | Supported. Writes `input_kind = interrupt_control` work in the same transaction. Target resolution below. |
| `user.tool_confirmation` | Supported only when it resolves a current pending approval row; `input_kind = tool_confirmation`. A custom tool call is no approval: `409` "pending approval not found". |
| `user.custom_tool_result` | Supported only when it answers a `custom_tool` call row that is still `pending`; the row becomes `resolving` with no decision and the answer is owed as `input_kind = custom_tool_result`. An approval, an unknown call or a call that is not a custom tool call → `409` "pending custom tool call not found"; a custom tool call already answered or closed by its script → `409` "custom tool call is not pending". |
| any other type (includes `user.tool_result`, `user.define_outcome`, `system.message`) | `400 invalid_request_error` "event type must be user.message, user.interrupt, user.tool_confirmation, or user.custom_tool_result". |

A rejected input writes no `session_events` row, pending-approval row or
mailbox row.

`user.custom_tool_result` is `{custom_tool_use_id, content?, is_error?}`;
an absent or `null` `content` is `[]` and an absent or `null` `is_error` is
`false`. Its blocks are `text` (non-empty), `image` (the `user.message`
image rules), `document` (only the base64 `application/pdf` source and the
`user.message` PDF rules) and `search_result` `{source, title, content:
[text…], citations?: {enabled}}` with a non-empty source, title and at least
one non-empty text block; any other block, source or field → `400`. Its text
blocks and the texts of its search results count toward the event text limit.
Images and PDFs are uploaded and stored as for `user.message`, for the
Session and the thread of the answered call. The mailbox row's `content_json`
is `[{"custom_tool_use_id", "content", "is_error"}]`, whose `content` names
each image as `{"type": "image", "attachment_ref", "size_bytes",
"mimeType"}` and each PDF as `{"type": "document", "attachment_ref",
"mimeType": "application/pdf"}` and holds text and search results as sent;
its `event_ids_json` names the one answering event.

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
| Encoded size | the event, as Engine will hand it to its thread, fits one runtime command of 4,194,304 bytes with every identifier Engine adds at its widest; text JSON escapes counts at its escaped length. A `user.message` or `user.custom_tool_result` that does not → `400 invalid_request_error` "the content of a <type> is too large once encoded as JSON; shorten its text". |
| Batch size | ≤ `TETRAL_SESSION_EVENT_MAX_EVENTS_PER_REQUEST` (default 32) events → `400` "events exceeds the per-request limit". |
| Body bytes | ≤ `TETRAL_SESSION_EVENT_BODY_BYTE_CAP` (default 32,000,000) → `413 request_too_large` "request body exceeds the limit of N bytes", the answer of every route to a body over its limit. |

Both admission caps are startup env config validated positive
(`services/entry`; zero or negative fails closed before the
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
`TETRAL_SESSION_EVENT_BODY_BYTE_CAP` (`services/entry/eventstream/README.md`, list
reader), so a page can hold fewer events than its `limit` and names the rest
with `next_page`: the bytes while the row is younger than
`TETRAL_API_ATTACHMENT_LIFETIME_SECONDS` (default 3600), else `[image expired]` or `[document expired]`;
a live row whose bytes cannot be read answers a read failure, never an expiry
note (`services/entry/eventstream/README.md`).
The client's view of the list, the stream and the attachment lifetime is in
[the Session events guide](../../../docs/session-events.md).

Batch order is preserved in per-thread `session_events.sequence` and the
session-global `insert_stream_position`, both allocated in batch order inside
the admission transaction; if any event is invalid the whole request fails and
no partial rows commit.

Target resolution:

| Event | Target |
| --- | --- |
| `user.message` | `sessions.main_thread_id`. An archived primary thread is rejected at the session fence (Thread lifecycle above). |
| `user.interrupt` with `session_thread_id` | that one thread, validated `visibility = 'public'` (`resolveInterruptTargetThreadID`). |
| `user.interrupt` without `session_thread_id` | `sessions.main_thread_id` and every public sub-agent thread of the Session, at any depth, that is not archived, not ended (`closed_for_runtime`, `terminated`, `failed`) and neither being closed nor under an ancestor that is closed or being closed, where only an unfinished `close` control counts and an interrupt still on its way does not (`sessionInterruptTargetThreadIDs`), resolved in the admission transaction. One Stop writes one `user.interrupt` event and one interrupt custody per Thread, each fencing that Thread's delivery and mutation. The main thread's event takes the sent ID and is the one the answer and the idempotency receipt hold; a child's event has its own ID and stands in that Thread's events alone. A child whose run the interrupt ends sends its parent no mail, so the Session comes to rest. |
| `user.tool_confirmation` | `session_thread_id` resolved from the referenced pending approval row — never client-chosen. |
| `user.custom_tool_result` | `session_thread_id` resolved from the referenced pending custom tool call row — never client-chosen. |

`Idempotency-Key` law:

| Header state | Behavior |
| --- | --- |
| omitted | admission reads and writes no idempotency receipt; every such request is a new admission with no cross-retry deduplication. |
| supplied | must appear at most once, be non-blank, and be ≤ 255 bytes; a violation is `400 invalid_request_error`. |
| replay — same key, identical canonical request, receipt live | `200` with the stored admitted events; no new rows or attachment uploads; the receipt's timestamps do not move. |
| same key, different canonical request, receipt live | `409 invalid_request_error`. |
| same key, receipt expired | an ordinary new admission that replaces the receipt in the same transaction. |

A supplied key's receipt is locked `FOR UPDATE` after the Session fences, and
only then is the database clock read, in a separate statement, as the
admission time. The receipt is live precisely while admission time <
`created_at + 24 hours`, whether or not `upkeep` has deleted it yet. An expired
receipt is deleted and the new receipt is written with `created_at =
updated_at =` that admission time; a failed admission rolls both back. Cleanup
deletes receipts older than 24 hours in bounded batches; when it holds a
receipt first, admission waits and then finds none, and when admission holds
it first, `upkeep` skips it (`services/agent-controller/upkeep/README.md`).

`session_event_idempotency_keys` stores the key's SHA-256 digest, never the
raw key; a separate `canonical_request_hash` over the decoded batch (order,
per-event thread selector, tool-use references, types, payloads); and the
admitted response events, one per sent event — ID, Thread, sequence, type,
payload and creation time — that a replay returns. The selector
in that hash is the interrupt *intent* (`session`, `thread:<id>`,
`tool_use:<id>`, `custom_tool_use:<id>`, or `primary`), never a resolved database identifier —
idempotency lookup precedes main-thread resolution, so a bare interrupt replays identically
regardless of threads added or archived between attempts. The idempotency row
is written in the same transaction as the events, after the session fence, so a
crash before commit leaves no reservation and a retry is a fresh admission.

Events API errors use the shared SDK envelope:

| Situation | HTTP status and error type |
| --- | --- |
| Unsupported event type, invalid batch shape, invalid content block or attachment, text over its total, over-count batch, or a Cloud-rejected `user.tool_result` | `400 invalid_request_error` |
| Missing or invisible session, thread, or referenced event | `404 not_found_error` |
| Pending approval missing, expired, already `resolving`, or the thread blocked by an unresolved external wait | `409 invalid_request_error` |
| Custom tool call missing, not a custom tool call, already answered or closed by its script | `409 invalid_request_error` |
| `Idempotency-Key` reused with a different canonical request | `409 invalid_request_error` |
| Request body over `TETRAL_SESSION_EVENT_BODY_BYTE_CAP` | `413 request_too_large` |
| Admission transaction or any write in it fails | `500 api_error` `internal error` |

### Vault / Credential archive

Each of these surfaces carries the durable soft-archive axis: `POST .../archive`
stamps `archived_at`, and list endpoints toggle visibility with
`include_archived`. Delete tombstones the row. Credentials additionally support
`.../mcp_oauth_validate` as a bounded read-only diagnostic: a workspace has 10
validations a minute and 2 at once, the process 120 a minute and 16 at once,
and one over a budget is answered `429 rate_limit_error` with
`Retry-After: 60` before any request leaves the entry; a credential still
referenced by any un-GC'd session cannot be deleted (mapped
`409 invalid_request_error`, never a raw constraint 500).

## Seams

### Admitted-principal boundary (owner: auth)

- **Contract.** A handler runs only after admission has attached workspace,
  typed identity, credential and authority to the request context. API-key
  credentials carry their actual key ID; direct human and service tokens carry
  stable Engine identity IDs. Raw public API keys and Bearer tokens never reach
  a handler.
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
  provider authentication. Update, archive and event admission accept any
  Session that is not deleted, so an archived or
  archiving Session reaches its own archive or conflict result. Thread archive
  accepts a public, non-reviewer Thread of that Session, archived or not. A
  target outside these rules, including another workspace's row, is `404`
  before any effect.
  Session creation retains its service-owned checks of all referenced agents,
  instances and vaults.
  The Session deletion lookup retains already-deleted Session rows so
  authorization preserves the idempotent Session delete.
  `workspace_full_access` is the only assignable role. Future resource policy
  filtering and pagination semantics are not implemented by this boundary.
- **Invariant a replacement must preserve.** No public handler may read identity
  from the request body or from client-supplied `X-Tetral-*` headers. Workspace
  authority is the admitted principal alone.
- **Conformance.** `internal/httpapi/public_authorization_test.go` exercises the
  authenticated path; `auth` owns admission.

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
  computer and Drive errors. A list pages with `next_page`/`page`, signed
  opaque cursors bound to workspace, filters, ordering, and view; the drive
  change list alone pages with `after`/`after_index` and answers `has_more`. An empty `page`, which is how the SDK sends a null
  cursor, asks for the first page; any other empty query value returns 400.
- **Invariant.** Unsupported SDK *routes* (`/v1/messages`, user profiles,
  webhooks, deployments and deployment runs) are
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
- **Conformance.** `internal/vault/sdk_compatibility_test.go` and
  `internal/httpapi/sdk_compatibility_session_integration_test.go` pin the wire shapes;
  `internal/session/pagination_test.go` pins the cursor binding.

### Admission fence (owner: this service)

Event admission also reads the shared child-close fence. A tool confirmation
targets its pending Tool Use's thread, so a child confirmation can reach the
committed-close branch even though ordinary user messages target Main. The API
role needs `session_runtime_operations SELECT` to inspect the close receipt;
Agent Controller remains its writer. Without a receipt or terminal source Tool Result,
the close fence rejects admission without persisting an event or a mailbox row.

- **Contract.** Work leaves this service only as durable facts. The recurring
  pattern is one PostgreSQL transaction containing both the business rows and
  the row that is owed: an admitted `user.message` writes its events and its
  mailbox row together; Session delete writes the tombstone and the cleanup
  identity atomically.
- **Invariant.** Session create records the computers in the same
  transaction as the Session.
  The production path is
  `internal/httpapi.SessionHandler -> internal/session.Service ->
  internal/session.PostgreSQLSessionStore -> internal/dbconnect.Client`; the HTTP
  layer must not wire a session manager into `/v1/sessions`.

### Master-key encryption of write-only secrets

- **Contract.** This service is one of the platform master-key holders. The
  primitive is AES-256-GCM with random nonces
  (`internal/encryption.AES256GCMEncryptor`, aliased as `internal/vault.Encryptor`
  and constructed from a hex-encoded 256-bit master key). It encrypts inbound
  secret material on the way in — vault credential secrets — and decrypts only where a read or
  update path requires plaintext (presence flags, OAuth rotation, the bounded
  diagnostic). Secret fields are write-only in and redacted out; refreshed OAuth
  material re-enters through the same credential update path.
- **Invariant a replacement must preserve.** Secret material never appears in any
  response or log. The redacted response keeps routing metadata only (`type`,
  `mcp_server_url`, non-secret `refresh` fields) and omits every secret
  (`access_token`, `refresh_token`, `client_secret`, `token`).
- **Conformance.** `internal/vault/validation_security_test.go`,
  `internal/encryption/aesgcm_test.go`.

### Event boundary (owner: event-stream)

- The inbound admission `POST /v1/sessions/{session_id}/events`
  (`sessionEventHandler.appendClientEvents`) and the two GET event-list surfaces
  are served here through `internal/eventstream`'s list handler, because they are
  part of this service's admission. The SSE stream routes
  and the public Events API contract belong to the **event-stream** service.
  Inbound admission is batch-atomic (the whole batch validates before any row
  commits), preserves per-thread and session-global order, and dedupes retries by
  optional `Idempotency-Key`.

### Outbound boundary

- This service never calls a Runtime, Agent Controller or Gateway — it holds no gRPC
  clients to any of them. The database is its only outbound fact. It returns after durable admission, never after execution.

## Testing guide

| Suite | Proves |
| --- | --- |
| `internal/httpapi/public_authorization_test.go`, `internal/httpapi/middleware_test.go`, `internal/httpapi/contract_error_types_test.go` | every public operation's route and query names, principal-gated admission, the request boundary's records, and the answer of each contract error type |
| `internal/httpapi/sdk_compatibility_session_integration_test.go`, `internal/httpapi/session_integration_test.go` | the public Session wire shape and its null clears through service and store; create, list, read, update, archive and delete |
| `internal/session/pagination_test.go`, `internal/httpapi/session_page_token_integration_test.go` | signed `next_page` cursor binding and list filters |
| `internal/vault/sdk_compatibility_test.go`, `internal/vault/validation_security_test.go`, `internal/httpapi/vault_handler_test.go` | credential wire shape and validation, write-only secrets, the OAuth validator's destinations |
| `internal/drive/commit_test.go`, `.../redact_test.go`, `.../retention_test.go`, `.../upload_budget_test.go`, `internal/httpapi/drive_handler_test.go` | the developer drive API: commits and path rules, version reads and redaction, restore, the change list and its stream, retention and the upload budget |
| `internal/httpapi/drive_skill_handler_test.go` | Skills published from a drive: archive rules, entries and republishing |
| `internal/httpapi/session_computer_integration_test.go` | a Session's computers: the entry checks, additions only to an idle Session, the computers at creation (none listed, persistent only, several ephemeral), removal down to none, one `session.prepare` for an online persistent computer and the `session.prepare` size limit |
| `internal/httpapi/removed_surface_integration_test.go` | removed routes, members and the `web` tool config answer as their unknown neighbours; a custom tool and an MCP toolset still reach the Session; usage has no web member |
| `internal/httpapi/public_request_refusals_integration_test.go`, `internal/httpapi/custom_tool_result_integration_test.go` | event admission: a body over the cap, a batch over the count and a request outside the contract are refused with no effect; a custom tool result is admitted all or nothing and replayed under its `Idempotency-Key` |
| `services/entry/api/startup_config_error_test.go`, `config_validators_test.go`, `data_dir_test.go` | invalid startup settings are refused with a message that names the setting and never its value |

If a PR changes the admission fence, a route family's public surface, the
pagination or error contracts, the create-time-only field rules, the
admission fence, or the event admission caps in this folder,
it updates the matching section here.

## Process diagnostics

HTTP boundary records (`http.request.completed` for every request and
`http.request.failed` for a 5xx other than a refusal while the disk is below
its floor, see `services/entry/README.md`) and authorization
decision records carry `request.id`, the API's own `req_` ID that is also the
`request-id` response header and error `request_id`. An incoming
`X-Request-Id` header never supplies it. A drive download that breaks after
its `200` and headers are sent gets no second answer; its record keeps the
status sent and adds `request.outcome`: `transfer_failed` when the content's
source failed or ended early, which is also counted as a `5xx` and written as
`http.request.failed`, or `client_closed` when the client stopped reading,
which is counted as status `499` and is no failure. A request whose client
left before its handler answered with a `5xx` keeps that status in its record
and is `client_closed` the same way.

A configuration validation error is a `workload.ConfigError`, so the startup
failure record states `config_error` and the problem; database, schema and blob
store construction failures stay `startup_error`. Each such message names a
configuration key and never a value. `EnsureDataDir` names `ENGINE_DATA_DIR` and the rejected mode but never the
path, which can hold a secret-shaped segment. `ValidateVaultKey` checks that
`ENGINE_VAULT_KEY` is hex before `encryption.NewAES256GCMEncryptor` decodes it,
because the `encoding/hex` error echoes the offending byte.
