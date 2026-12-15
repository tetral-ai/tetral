# computerhub

## Responsibilities

The part of the public entry ([`services/entry`](../README.md)) between Engine
and the machines it uses. It serves every path
under `/v1/client/` (the routes a CLI calls with its connection key), and the
Computer Controller and developer routes under `/v1/instance_requests` and
`/v1/instances`; `api` keeps every other `/v1` route.

The service owns no table. It reads and writes through `internal/instance`
(instances, their connection credentials, the idempotency records of the
issuing routes, connections, their replay ledger, protocol-error reports,
Session instructions and MCP tool lists), `internal/computer` (Computer
Controller requests, the computer whose request a ready fulfils, preparation bindings
and their reports, and the Session errors a report writes),
`internal/runtimecontrol` (tool reports and drive sync reports, with the
settlements and inputs they write), `internal/drive` (a binding's drive
transfer: content uploads, machine commits, lists and downloads), and runs
the steps of `internal/hubflow` that span packages. It connects to PostgreSQL with the
one database account and holds the blob store open through
`internal/blob` for drive content and images.

## Design rules

- A connection key is accepted only under `/v1/client/` and a workspace
  credential only on the management routes; `NewRouter` decides the class per
  route group (`routes.go`).
- A client request runs one transaction that checks size, shape, identity,
  authority, connection and replay in that order before it changes anything,
  and a refusal changes nothing (`client_checks.go`).
- A stream is the only writer of its response. A connection notice only wakes
  it; the stream reads its connection and instructions itself, in write passes
  that each choose in one transaction and write after it commits
  (`stream.go`, `dispatch.go`, `notice.go`).
- Any replica serves any request and holds only the streams it serves, so a CLI
  resumes on another replica when its replica drains or dies (`Streams.Drain`).
- Every time a request or pass compares is the database clock
  (`instance.Now`), never the replica's.

## Files

| File | Holds |
|---|---|
| `run.go` | `Build` and `Application.Run`: the streams, the instance event fan-out and the drain at shutdown |
| `config.go` | Every `TETRAL_COMPUTER_HUB_*` setting (`ConfigFromEnv`) |
| `routes.go`, `errors.go` | `NewRouter`, the route groups, the principal check and the client and API error bodies |
| `instance_routes.go` | Instances, credentials and their idempotency |
| `request_routes.go` | The Computer Controller's requests: list, claim, release and fail |
| `pagination.go` | List pages and their signed page tokens |
| `instance_stream.go` | The instance event stream (`InstanceEvents`) |
| `request_stream.go` | The request event stream (`RequestEvents`) |
| `client_checks.go` | The client checks and their transaction |
| `client_events.go` | `GET /v1/client/events`: new, resumed or refused |
| `client_session_status.go` | Preparation reports (`computer.StoreReport`) |
| `tool_status.go` | Tool reports (`runtimecontrol.StoreToolReportTx`) and their Session errors, log record and spans |
| `drive_sync.go` | Drive sync reports (`runtimecontrol.StoreDriveSyncReportTx`) |
| `client_mcp_tools.go` | MCP tool lists (`instance.ReportMCPToolList`) |
| `mcp_images.go` | Uploads the images of a successful `mcp` tool report before its transaction |
| `drive_transfer.go` | A binding's drive transfer: file and change lists, content uploads and downloads, machine commits |
| `drive_notices.go` | `drive.changed`: a commit's notice to the streams whose bindings hold the drive, and the resend at a stream start |
| `client_disconnect.go` | `POST /v1/client/disconnect`: the CLI ends its connection |
| `client_ready.go`, `client_heartbeat.go`, `client_protocol_error.go`, `client_credential.go` | The other client routes, one each |
| `stream.go` | Held streams, heartbeats, the age limit and the drain |
| `dispatch.go` | The write pass: renewals and Session instructions |
| `notice.go` | The connection notice listener (`Streams.Run`) |
| `metrics.go` | The hub's metric families and pressure point |

## Routes and credential classes

Connection keys and workspace credentials (API keys and access tokens) are
separate classes, decided by the admission of each route group:

| Path | Accepted principal | Any other principal |
|---|---|---|
| under `/v1/client/` | `connection_key`, authority `instance_connection`, scope `{workspace_id, type: "instance", id}`, operation `client.connect` | `401` with the client error body, code `credential_invalid` |
| `/v1/instance_requests`, `/v1/instances` and below | a workspace credential, through the shared operation gate (`httpapi.DeclarePublicOperation`) | a `connection_key` principal: `401` `authentication_error`, also on a path with no route |

Every request is first admitted inside the process
(`auth.AdmissionMiddleware`, with the credential class of its route group); a
missing or invalid credential is answered as a credential failure in the body
of its path's surface. A client route that does not exist answers `404 not_found` with the
client error body; a management path that does not exist answers `404
not_found_error`, and one the public API file declares only for other methods
answers `405 invalid_request_error` with the declared methods in `Allow`.

Error bodies:

- Client routes answer `{code, message}` with a code of the client error table;
  `message` is displayable and never holds a credential. The protocol defines
  no body for a `5xx`, which keeps the API envelope.
- Management routes answer the API error envelope through
  `httpapi.WriteError`.

## Instance routes

`POST /v1/instances`, `GET /v1/instances`, `GET /v1/instances/stream`,
`GET /v1/instances/{instance_id}`, `DELETE /v1/instances/{instance_id}`, and
`POST|GET /v1/instances/{instance_id}/credentials` and
`DELETE /v1/instances/{instance_id}/credentials/{credential_id}` run under the
operations `instances.*` and `instance_credentials.*`.

- Bodies are read by `httpapi.ReadJSONBody` (at most 1 MiB, else `413
  request_too_large`; U+0000 refused; a body that cannot be read `400
  invalid_request_error`) only after the instance and key checks below, and
  must be one JSON object without repeated or unknown keys.
- Creation takes `{name, isolation?, credential}`. `isolation` is
  `sandboxed` (the default: a whole machine whose CLI confines each command
  in the machine's own sandbox) or `permissive` (a container whose CLI runs
  commands unconfined); another value answers `400 invalid_request_error`
  `isolation must be "sandboxed" or "permissive"`. The instance is
  `persistent`; the instance object carries its `kind` and `isolation`.
- The issuing routes require `Idempotency-Key` once, 1 to 255 bytes after
  trimming, checked before any idempotency record is read. Creation checks the
  key, the record, then the body; issuance checks that the instance exists, the
  key, the record, a deregistered instance (`403 instance_unavailable_error`),
  `delivery`, `expires_at`, then the credential limit (`409
  credential_limit_error`). A replay with an equal canonical fingerprint
  answers the stored status with the current objects and `connection_key:
  null`; a different request with the key answers `409
  idempotency_conflict_error`. A record is written with the effect, and a
  transaction that loses the record's unique key to a concurrent identical
  request runs once more and replays.
- `expires_at` is absent (issuance plus `TETRAL_COMPUTER_HUB_MAX_CREDENTIAL_LIFETIME`)
  or an RFC 3339 time ending in `Z`, later than issuance and at most the
  maximum lifetime after it, stored to the microsecond; issuance time is the
  database clock of the transaction.
- `delivery: response` creates an `active` credential and answers `201` with
  its key. `delivery: stream`, also when `delivery` is absent, is a live
  renewal: when the instance's connection is `online` (not ended, a live
  lease, an accepted ready, held `FOR SHARE`), the transaction creates a
  `pending` credential without a digest that renews that connection and
  replaces its credential, notifies the stream's replica, which writes
  `credential.renew`, and answers `202` with `connection_key: null`; with no
  online connection, after the credential limit, `409
  instance_offline_error` and nothing written. A renewal whose connection
  ends stays `pending` until it expires or is revoked.
- Revocation and deregistration answer `204` and change nothing when
  repeated; deregistration revokes every credential not yet revoked with cause
  `deregistration` and keeps the instance as a tombstone. Revoking the live
  connection's credential ends that connection in the same transaction
  (`hubflow.EndConnection`, cause `revoked`), holding its row `FOR UPDATE`.
- Deregistration runs `hubflow.Deregister` in one transaction and answers
  `204` after the commit. It ends the instance's connection that has not
  ended, whatever its lease, with cause `deregistered`. A `persistent` instance is
  removed from every Session that uses it, whatever the Session's run state:
  each computer becomes `detached` with a `removed` machine message, and
  `unknown` when it ever had a binding, since no close can reach the
  instance. An `ephemeral` instance that is the current instance of an `attached`
  computer is retired: the computer keeps its ID with no current instance,
  its Session gets a `replaced` machine message and one
  `session.computer_replaced`, and its next call records a `new` request.
  Every open `wake` request for the instance, `pending` or `claimed`, becomes
  `failed`, and the calls waiting for it end not executed. The transaction
  takes the runtime mutation lock of each Session involved, in Session ID
  order, then locks the instance, then its connection; one that finds a
  Session it did not lock runs again up to three times and then answers
  `500` `internal error`.
- The instance object's `connection` is the latest connection, kept after it
  ends: `online` with an accepted ready and a live lease, `registering` while
  its ready is neither accepted nor refused and it has not ended, otherwise
  `offline`; `error` is a refused ready's `{code, message}`; `capabilities`
  come from the instance's latest accepted ready. `cli_version` is the latest
  ready's, accepted or refused, and `cli_update_available` compares it with
  `TETRAL_COMPUTER_HUB_RECOMMENDED_CLI_VERSION`. A credential is `in_use`
  when the live connection uses it.
- Lists take `limit` (default 20, at most 100, a positive integer given once)
  and `page`, a token signed with `TETRAL_ENTRY_PAGE_TOKEN_KEY` that
  binds the workspace, the route, the filters and the order; items come in
  creation order and `next_page` is `null` after the last page.
- A missing or other-workspace object answers `404 not_found_error`; any other
  failure than the ones above is a database failure, `500` `internal error`
  with nothing changed. The key appears only in the first successful issuance response;
  nothing logs a request or response body.
- `GET /v1/instances/stream` answers SSE: `event: credential_reused` or
  `event: unused`, `data:` the instance object. A writer that produces an
  event calls `instance.NotifyInstanceEvent` in its transaction
  (`pg_notify` on `tetral_hub_instance_events`); every replica listens on that
  channel (`InstanceEvents.Run`, reconnecting after a failure, which writes
  `instance_events.listener_disconnected`), reads the instance object of each
  notice and queues the event for its own subscribers in that workspace.
  A notice is handled off the connection that listens (`internal/dbconnect`
  hands it over through its buffer), and its instance is read only when the
  Workspace has a subscriber, so a slow read never holds the listener. With
  no event the stream writes `: heartbeat`
  every 30 s, and a write that does not complete within 10 s ends the stream
  (`workspace_events.go`, shared with the request stream).
  Delivery is best effort: a subscriber more than 64 events behind is closed,
  a reconnecting subscriber gets no backlog, every stream ends at shutdown,
  and every open stream ends when the replica listens again after a failure,
  since the notices sent meanwhile are lost, so that its Computer Controller reads
  the instances again.
- `last_credential_reuse` is the latest use of a credential that an
  activation revoked (client routes below).
- Each issued, fetched, activated or revoked credential writes one
  `instance_credential_audit` record (`log.type` `audit`) after the commit,
  with the actor's credential kind and ID, `instance.id`, `credential.id` and
  `operation` `issue`, `fetch`, `activate` or `revoke`; the client routes'
  actor is the connection key.

## Computer Controller request routes

An ephemeral computer without a usable instance holds at most one open request,
represented by `computer.EnsureRequest`: `new` without a current instance,
`wake` for an offline current instance. Request creation is a transaction
helper; these HTTP routes serve already stored requests.
`GET /v1/instance_requests`, `GET /v1/instance_requests/stream` and
`POST /v1/instance_requests/{request_id}/claim`, `…/release` and `…/fail` run
under the operations `instance_requests.*`. Release and fail lock the
request's Session and the Sessions on its claim credential's connection, then
its instance row, then the request row; a wake request's claim locks its
instance row before the request row, the order ready keeps. A release or fail
that finds a Session it did not lock runs again up to three times and then
answers `500` `internal error`; callers retry the unchanged request.

- The list and the stream are scoped by the Computer Controller's workspace alone. The
  list accepts `state` only as `pending`, and another value answers `400
  invalid_request_error`; a parameter the routes do not read, such as
  `environment_id`, is ignored like any unknown one. The list pages the workspace's pending requests
  in creation order as the instance lists do, with the filter and the
  workspace bound into the token. A request object carries its `session_id`
  and `computer_id`, so a Computer Controller can tell the computers of one Session
  apart. A request of another workspace is answered as an unknown one.
- Claim takes `{worker_id}`, a nonempty string. A pending `new` request gets, in
  one transaction, a new active unnamed `ephemeral` instance of the computer,
  `permissive`, with an `active` credential of delivery `claim` expiring after
  the maximum lifetime, and answers `request`, `bootstrap` (`server_url` from
  `TETRAL_COMPUTER_HUB_SERVER_URL`, `instance_id`, `credential_id`,
  `connection_key`, `expires_at`) and the computer's `working_directory` and
  `networking` (`{type: "blocked" | "unrestricted"}`, which the Computer
  Controller enforces outside the sandbox). A pending `wake` request first
  revokes its instance's never-used `pending` credentials with cause
  `request_ended` and then issues a `pending` claim credential, answered with
  the same `working_directory` and `networking`; at the credential limit the
  transaction rolls back and answers `409 credential_limit_error`. The worker
  holding a claim gets the same IDs, `working_directory` and `networking`
  again with `connection_key: null`, another
  worker `409 request_already_claimed_error`, and an ended request `409
  request_not_pending_error`.
- Release returns a claimed request to `pending` and fail ends it as `failed`,
  each through `internal/hubflow` (`ReturnRequestToPending`, `FailRequest`),
  which also ends the live connection of the claim credential the writer
  revoked; a request already in the target state answers `200` unchanged, any
  other `409 request_not_claimed_error`. A returned or failed `new` claim
  revokes its credential (causes `new_claim_returned`, `request_ended`); its
  instance, never made the computer's current one, stays registered and reads
  unused. A failed `wake` claim revokes its credential only while it is still
  `pending`.
- An accepted ready fulfils the requests of its instance
  (`hubflow.AcceptReady`): a claimed `new` request, whose instance becomes the
  computer's current instance, and a pending or claimed `wake` request.
- The first use of a `claim` credential activates it and revokes every other
  usable credential of the instance with cause `pending_activation`, so a
  later use of one is recorded as reuse.
- `instances.unused` changes only through `instance.SetUnused`, which
  `computer.RefreshUnused` calls after each claim, return, fail and fulfilment.
- Each transition calls `pg_notify` on `tetral_hub_instance_requests` in its
  transaction; every replica listens (`RequestEvents.Run`, which writes
  `request_events.listener_disconnected` after a failure) and writes
  `created`, `claimed`, `pending` or `expired` with the request object to its
  subscribers of that workspace, best effort as the instance
  stream is: a replica that listens again after a failure ends every open request
  stream, and its Computer Controller lists the requests again.

## Client connection routes

`GET /v1/client/events`, `POST /v1/client/ready`, `POST /v1/client/heartbeat`,
`POST /v1/client/protocol-error`, `POST /v1/client/credential`, `POST
/v1/client/session-status` and `POST /v1/client/disconnect` check each request in this order, the first failing
check answering (`client_checks.go`);
`POST /v1/client/tool-status`, `POST /v1/client/drive-sync` and
`POST /v1/client/mcp-tools` have their own size rules and order, below:

1. size: at most 65,536 bytes of a JSON body are read; a longer body answers
   `413 request_too_large`, with no ACK and nothing recorded;
2. shape: the `internal/protocol` decoder of the body or query, `400
   invalid_message` (`protocol_version` other than `1` included);
3. identity, on `GET /v1/client/events` only: the query's `instance_id` and
   `credential_id` must be the principal's, else `401 credential_invalid`;
4. authority: the instance and credential rows locked `FOR SHARE` in the
   request's transaction, except that a ready, which sets the instance's
   `cli_version`, a `closed` session-status report, a disconnect and an
   events request that ends an expired connection, which can set its
   `unused`, and a use of a credential an activation revoked
   lock the instance `FOR NO KEY UPDATE`, chosen by an unlocked read of the
   credential first; a use that an activation overtook between that read
   and the locks runs its transaction again. A deregistered instance answers `403
   instance_unavailable`, a revoked credential `401 credential_revoked`, an
   expired one `401 credential_expired` and a `pending` one `401
   credential_invalid`, except on `GET /v1/client/events`, which activates
   it (below). A use of a credential revoked with cause
   `pending_activation` also sets the instance's `last_credential_reuse` to
   it and the database clock and sends `credential_reused` on the instance
   stream, and that refusal commits; a credential revoked by `DELETE` or
   deregistration records nothing;
5. connection, on every POST: `connection_id` must name the instance's live
   connection, not ended and with its lease later than the database clock,
   else `409 stale_connection`;
6. the replay ledger: the same `message_id` with an equal canonical
   fingerprint on the same route returns the stored answer byte for byte and
   applies nothing; with another fingerprint or route, `409 message_conflict`;
7. the route's own checks.

A database failure answers `500` `internal error` and changes nothing. Every transaction locks
the instance, then credentials, then the connection, each at once in the mode
its writes need (`internal/instance`):

- a protocol-error report, a tool-status report, a drive sync report and an
  MCP tool list lock the connection `FOR UPDATE`, so a copy in flight waits
  and then finds the first one's replay record and gets the stored ACK;
- a disconnect is never saved in the ledger, so a record under its
  `message_id` is another message's and answers `409 message_conflict`;
- a credential fetch reads the credential it names without a lock and, when
  it is `pending` and the principal is `active`, locks it `FOR UPDATE` before
  the principal's, the order of the renewal's activation; otherwise it
  leaves it unlocked;
- a ready or heartbeat reads the connection without a lock first and, when
  the connection's credential, which caps the grant, is not the principal's,
  locks it `FOR SHARE` after the principal's and before the connection.

The ledger records the messages Engine accepts and the refused ready; a
message refused by an earlier check records nothing. The connection row holds
the ready's record and the latest heartbeat's; other messages are rows of
`connection_upstream_messages`, deleted when the connection ends.

- `GET /v1/client/events` locks the instance's connection that has not ended
  `FOR UPDATE` and applies the predecessor rules in one transaction. With no
  live connection it ends one whose lease passed (`hubflow.EndConnection`,
  cause `lease_expired`) and creates a connection: `conn_` and 32 hexadecimal
  characters, the principal's credential, this replica as `hub_replica`, a lease of the
  earlier of 45 seconds and the credential's expiry; `connected` carries
  `resumed: false`. A live connection that `previous_connection_id` names with
  `resume=true` resumes (`instance.ResumeConnection`): `hub_replica` becomes this
  replica and `stream_count` increases, the lease stays, the previous replica is
  notified and closes its stream without a `disconnect`, and `connected`
  carries the same connection and `resumed: true`. With `resume=false` it
  answers `409 previous_connection_active` with `retry_after_ms`, the
  remaining lease in milliseconds rounded up; without its ID, `409
  connection_conflict`. A refusal changes nothing. A `pending` credential,
  a renewal whose key was fetched, is activated in the transaction that
  resumes the connection or creates the new one: it becomes `active`
  (`used_at`), the connection's credential, so later grants are capped at its
  expiry, and the credential it replaces is revoked with cause
  `pending_activation` unless it has expired, so a later use of an expired one
  answers `401 credential_expired` and records no reuse; a refused request
  activates nothing. A `200` has
  `Content-Type: text/event-stream` and `Cache-Control: no-store`. A
  draining replica answers `500` `internal error` to a stream it would have
  to hold; once the entry itself stops taking requests, every new request is
  answered `503` with `Retry-After` by the workload
  ([`internal/workload`](../../../internal/workload/README.md)).
- `POST /v1/client/ready` on a connection whose ready is unanswered: a CLI
  older than `TETRAL_COMPUTER_HUB_MIN_CLI_VERSION` by semantic version
  precedence is refused with `403 cli_upgrade_required`, recorded on the
  connection, whose lease is not renewed; otherwise the grant is the earlier of
  45 seconds and the connection credential's expiry, refused with `401
  credential_expired` below one millisecond, and `hubflow.AcceptReady` stores
  it with the ready's `os`, `arch`, `cli_version` and `capabilities` and
  notices the stream's replica. The ACK's `valid_for_ms` is the grant in whole
  milliseconds. A second ready under a new `message_id` answers `400
  invalid_message`. `tool_execution.isolation` is `sandboxed` when absent or
  `container_permissive`, which lists only the `direct` network mode (else
  `400 invalid_message`); Engine sends such a CLI no call of a computer of a
  sandboxed instance and no sandbox policy other than the open one: the call
  ends not executed (`capabilityGap` in `internal/runtimecontrol`). An accepted ready whose `local_mcp` lists
  `servers` deletes the instance's rows of `instance_mcp_tool_lists` of every
  server it does not list (an empty list deletes all); `local_mcp` without
  `servers` deletes none, and a ready without `local_mcp` deletes all.
- `POST /v1/client/heartbeat` is accepted after the ready, when
  `request_message_id` is `hb_<connection_id>_<heartbeat_seq>` and
  `heartbeat_seq` is above the latest accepted one; it renews the lease by
  the grant rule of ready. Any other new heartbeat answers `400
  invalid_message` and renews nothing.
- `POST /v1/client/protocol-error` stores the report in
  `connection_protocol_errors`, as given, and writes one `WARN`
  `client.protocol_error` record with `connection.id`, `message.id`,
  `error.code` and `request.message.id`, never the report's message.
- `POST /v1/client/disconnect` ends the live connection with cause
  `disconnected` (`hubflow.EndConnection`), with every effect of a lease
  expiry, and answers the ACK; the stream's replica closes the stream without a
  `disconnect`. The end deletes the ledger, so a copy of the request answers
  `409 stale_connection`, and a `message_id` of another message on the
  connection answers `409 message_conflict`.
- `POST /v1/client/credential` fetches a renewal's key once: it generates the
  key, stores its digest and `fetched_at`, and answers `200` with
  `{credential_id, connection_key, expires_at}` and `Cache-Control: no-store`.
  An unknown credential, another instance's, one delivered in a response or
  renewing another connection than the request's (its `renewal_connection_id`),
  one that is not `pending`, is revoked or expired, or was already fetched
  answers `404 not_found` and changes nothing. The ledger keeps the fetch's route and
  fingerprint but no answer, so a retry with the same `message_id` and content
  is checked again and answers `404`.
- An accepted ready first applies the `lost_changes` it carries, by the rule
  of closed reports below with no `request_message_id` to match, then
  fulfils its requests, then issues a `session.prepare`
  (`computer.IssuePreparation`) for every `attached` computer whose current
  instance is the readying one and which holds no `preparing`, `prepared` or
  `failed` binding on that connection, and a late `session.close` with a new
  `binding_id` for every `detached` computer on the instance whose closure is
  `unknown`; Session creation and the computer add route issue a preparation
  for each new computer whose instance is already online.
- `POST /v1/client/session-status` takes the Session's runtime mutation lock
  first, the order of every writer of a Session event. A `prepared` or
  `failed` report whose `request_message_id` names a `session.prepare` issued
  on this connection for its `session_id` and `binding_id` is stored with its
  ACK in the ledger, marks the instruction reported and the connection's
  first Session report, and applies to a `preparing` binding: `prepared` makes
  the binding `prepared` and the computer `ready` with the report's `cwd`,
  `failed` makes both `failed`; the same transaction writes the report's
  `session.error` events (one `computer_preparation_error` per new failure
  code and one `drive_mount_error` per mount failure). When the drives that
  binding's `session.prepare` carried differ from the Session's drive
  bindings, a `prepared` report also issues one `session.drives` with the
  Session's bindings before it releases the computer's waiting calls. A
  binding in any other state changes nothing.
  A `closed` report must name the `session.close` recorded for the same binding
  and connection. It transitions a `closing` binding and its current computer
  to `closed`, marks the instruction reported and saves the ACK in that same
  transaction. Nonempty `cleanup_failures` writes one terminal
  `computer_cleanup_error` with the root paths and reasons. Each
  `lost_changes` entry whose `request_message_id` names a `session.close` or
  `session.drives` Engine issued to this instance, and for a report the one
  it answers, writes one terminal `drive_changes_lost_error` per new
  (instruction, drive) on the Session of that instruction's computer. Any other entry is skipped and logged
  after commit as one `WARN` `client.lost_changes_ignored` record with
  `connection.id`, `message.id`, `request.message.id`, `session.id`,
  `binding.id` (both empty for a ready) and `reason`
  (`unknown_instruction` or `request_message_id_mismatch`); the report is
  still accepted. A closed
  report confirms execution/access closure, not complete local deletion;
  residual files require operator cleanup. A second report of that close
  instruction writes no further events, including a new upstream message ID.
  An `applied` report must name a `session.drives` issued on this connection
  to its `session_id` and `binding_id`, as the instruction's stored envelope
  shows. Its first report retires the binding's earlier drive sends, so the
  binding's drive set becomes that message's, and writes one
  `drive_mount_error` per mount failure and its `lost_changes` by the rule
  above; a second report of that instruction writes nothing.
  Other reports answer `409 unknown_instruction`; an exact replay returns the
  stored ACK and writes nothing. A `session.close` is issued by
  `computer.Detach` (computer removal, Session archive and deletion,
  deregistration) and by the late closes of a ready. When the close's
  connection ends first, the binding becomes `invalid` and the computer
  `unknown` until the instance's next ready closes it late.
- `POST /v1/client/tool-status` (`tool_status.go`) reads at most 14,680,064
  bytes, within 10 seconds per 65,536 bytes of its `Content-Length` and 10
  seconds without a byte, bounds the handler lifts from the connection once
  the body is read, since they would otherwise end the server's read of the
  next request; a longer body answers `413`, a cut or short one
  ends with no ACK and nothing stored. Then, the first failure answering with
  nothing stored: more than 524,288 JSON values (`400 invalid_message`, read
  no further); the report schema with each member's budget (`400
  invalid_message`) and the complete limit its own result chooses (`413`);
  the live connection (`409 stale_connection`); the replay ledger; the
  instruction record the report answers (`409 unknown_instruction`); the
  complete limit of that record's tool, 14,680,064 bytes for `view_image` and
  `mcp` and 327,680 otherwise (`413`); the result's tool and a `view_image`
  image's content against its MIME type (`400 invalid_message`). The
  credential, the live connection and the replay ledger are read once before
  any upload, so an exact replay answers its stored ACK and stages nothing. An
  image is uploaded to the image store first and stored in the transaction, and
  the stored report keeps its reference in place of `data_base64`; an upload
  the transaction does not consume, because a replay of the same report won
  the race, the report was refused or the transaction failed, is released. In a
  successful `mcp` result (`mcp_images.go`), each `image` block's `data` and
  each `resource` block's `blob` that is a PNG, JPEG, GIF or WebP image whose
  bytes match its `mimeType` is uploaded the same way and replaced by
  `attachment_ref` and `size_bytes`, the block's other members kept; any other
  binary block (audio, another type, bytes that do not match) becomes the
  text block `[Binary MCP content omitted: <mimeType>, <N> bytes]`, with
  `application/octet-stream` for a missing type. A failed upload or store
  answers `500 internal error` with no ACK, so the CLI sends the report again.
  One transaction, under
  the Session's runtime mutation lock, stores the report and applies it
  (`runtimecontrol.StoreToolReportTx`), writes its `session.error` events (a
  `computer_sandbox_error` at the Session's first `sandbox_unavailable`
  rejection on the connection, one `drive_mount_error` per unmounted drive)
  and saves the ACK. After the commit a rejection with
  `invalid_input`, `task_conflict`, `unsupported_policy` or
  `resource_exhausted` is logged as `WARN` `tool.report_rejected` without the
  CLI's own message, the rejection's only text, and a
  terminal report's metrics become the spans `execute_tool <tool>`, `queued`,
  `drive_wait`, `run` and `sync` in the admitting turn's trace, with
  `tool.settle` for a report that settled its call.
- `POST /v1/client/drive-sync` (`drive_sync.go`) reads at most 131,072 bytes
  under the same deadlines; a longer body answers `413`. Then, the first
  failure answering with nothing stored: the report schema, which admits no
  `downloading` or `unmounted` and a `drive_sync` of at most 65,536 bytes
  (`400 invalid_message`); the live connection (`409 stale_connection`); the
  replay ledger; `binding_id`, which must name a binding issued on this
  connection for `session_id`, in any state, and `task_id`, which must name
  a task of a `tool.execute` record of the Session issued on any connection
  (`409 unknown_instruction`). One transaction, under the Session's runtime
  mutation lock, stores the report and its `drive_sync` input
  (`runtimecontrol.StoreDriveSyncReportTx`) and saves the ACK. The input goes
  to the thread that made the task's call, or to the main thread when that
  thread has failed or terminated, it or an ancestor is closing or closed,
  or the report has no `task_id`. It never starts a run: Agent Controller delivers
  it only to a Runtime that holds the Session.
- `POST /v1/client/mcp-tools` (`client_mcp_tools.go`) reads at most 4,194,304
  bytes under the same deadlines; a longer body answers `413`. Then, the
  first failure answering with nothing stored: more than 524,288 JSON values
  (`400 invalid_message`, read no further); the `McpTools` schema, which
  admits no tool name twice (`400 invalid_message`); authorization; the live
  connection (`409 stale_connection`); the replay ledger. One transaction
  replaces the instance's row of the server in `instance_mcp_tool_lists`
  when it is absent, came from another connection or holds a lower `seq`
  (`instance.ReportMCPToolList`), and saves the ACK, which answers an older
  report too. Any replica accepts the report, whichever holds the stream. Rows
  outlive their connection; an accepted ready deletes the rows of servers it
  does not list (above), and a deregistration deletes the instance's rows.
  Engine sends no `initialize` or `tools/list` to a local server.

## Drive transfer routes

`GET /v1/client/drives/{drive_id}/files`, `GET
/v1/client/drives/{drive_id}/changes`, `PUT` and `GET
/v1/client/drives/{drive_id}/content/{sha256}` and `POST
/v1/client/drives/{drive_id}/commits` (`drive_transfer.go`) serve a binding's
drives to its CLI on `internal/drive`. After the authority check of the
connection routes (step 4 above), the first failing check answers, and
nothing before it is changed or spent:

1. shape: path parameters, query, headers and a commit's body, `400
   invalid_message`, and `416 range_not_satisfiable` for more than one range;
   a commit with no change, a path twice or a `writer` fails here;
2. `connection_id` names the instance's live connection, `409
   stale_connection`;
3. `binding_id` names a binding of that connection whose `prepared` report is
   stored and whose `closed` report is not, `409 stale_binding`;
4. `drive_id` is in the binding's drive set (`drive.BindingDriveSet`), with
   `read_write` for an upload and a commit, `403 drive_access_denied`;
5. a commit's change count, `413 request_too_large`, then, while the entry's
   disk is below its floor (see `services/entry/README.md`), a commit with
   any write, `503 api_error` with `Retry-After: 60`; an upload's
   `Content-Length`, missing `400 invalid_message` and above 500,000,000 `413
   file_too_large`, then, while the entry's disk is below its floor, `429
   rate_limited` with `Retry-After: 60` before a byte of the body is read,
   then the Workspace's upload budget, `429 rate_limited` with
   `Retry-After`.

A commit's body is read through a 16,777,216-byte bound first; a longer one
answers `413 request_too_large` once the authority check passes, before
check 1. The checks run in one transaction, which locks the connection `FOR
SHARE`; the read or write after them runs in `internal/drive`'s own
transactions.

- List files: the drive's current files after `after_path` in UTF-8 byte
  order of path, at most 1,000 and fewer when the next one would take the
  body past 4,194,304 bytes, with `has_more`; without `after_path`, the
  drive's `last_seq`, read before the page, is its `start_seq`.
- List changes: the listed change records after `(after_seq, after_index)`,
  or after the whole commit `after_seq`, in `(seq, index)` order with the same
  bounds; a cursor below the newest removed record answers `410
  drive_cursor_expired`.
- Upload content: `PutContent` streams the body; a body whose SHA-256 is not
  the URL's answers `400 content_hash_mismatch` and keeps nothing, otherwise
  `200 {content_sha256, size_bytes}`, also for content the drive held.
- Download content: the content a kept, unredacted version of this drive
  names, whole or as one RFC 9110 range (`206` with `Content-Range`, `416
  range_not_satisfiable`), else `404 content_not_found`, also when another
  drive holds it.
- Commit: a `machine` commit by `session_actor` with the binding's Session and
  computer; `409 content_missing` with `missing_sha256` when the drive holds
  no named content, otherwise `200 {seq, results}` in request order.
- A drive deleted after the checks answers `403 drive_access_denied`. Neither
  a listing nor a download has a total write deadline.
- Each `4xx` answer of an upload or a commit writes one `WARN`
  `drive.transfer_refused` record with its `error.code`, which the CLI logs
  as well, and the `drive.id`, `connection.id` and `binding.id` of a request
  that passed the shape check.

Drive change notices (`drive_notices.go`): every drive commit notifies
`tetral_drive_changed` with `{"workspace_id", "drive_id", "seq"}` in its
transaction (`internal/drive`). Each replica listens on it on the connection of
its connection notices, so it receives both in the commit order of their
transactions, and handles them one at a time. For a drive notice the replica
selects, among the streams it holds in that Workspace, those whose ready
declared `drives.mount` and whose connection has a `prepared` or `closing`
binding with the drive in its drive set (`computer.DriveListeners`), and
queues `drive.changed {drive_id, seq}` on each behind the instructions the
notices before it released; an unsent one of the same drive takes the higher
`seq` and keeps its place. A stream's first pass, and every held stream's
next pass each time the listening connection is in place, writes first, on a
stream whose ready declared `drives.mount`, `drive.changed` with the
`last_seq` of every drive above 0 in the drive sets of its connection's
`prepared` or `closing` bindings, read after the pass has chosen its
instructions. A selection that fails writes `WARN`
`drive_notices.route_failed` and asks the streams it chose among for the same.
There is no ACK.

Streams (`stream.go`): each event is one `data:` line holding one envelope
and a blank line, flushed as it is written, with no `event:`, `id:` or
comment. A write has no total deadline: it is made in pieces of at most
16 KiB, and a piece that the stream's socket does not accept within 10
seconds breaks the stream (`streamStallTimeout`), so a reader that frees no
room in that socket's send buffer for 10 seconds loses its stream. `connected` and
`disconnect` get a new `msg_` ID. Once the connection's ready is accepted the
stream writes `heartbeat` every 15 seconds, the first one 15 seconds after it
learns of the acceptance, or right after `connected` on a resumed stream of an
accepted connection; the n-th heartbeat of the stream counted s carries
`heartbeat_seq` s × 1,048,576 + n and `message_id`
`hb_<connection_id>_<heartbeat_seq>`. A stream is registered after its
connection commits, and its first pass reads what changed meanwhile. At
`TETRAL_COMPUTER_HUB_STREAM_MAX_AGE` plus a uniform extra of 0 to a tenth of
it, drawn per stream and counted from `connected`, the stream writes
`disconnect` with `scope: "stream"` and closes. On shutdown the replica turns
unready, refuses new streams, writes that `disconnect` to each of its n
streams, the i-th at i/n of `TETRAL_COMPUTER_HUB_STREAM_DRAIN_WINDOW`, and
only then stops; a stream whose pass is writing when its drain is due is
closed at the window's end without a `disconnect`. Each listener drains
within the window plus 10 seconds.

Instruction writes (`dispatch.go`): a stream writes renewals and Session
instructions in passes, one at its start and one each time a notice or the listener's return
wakes it. A pass chooses what to write inside a transaction that reads the
connection without a lock and then locks the instance, the connection's
credential and the connection `FOR SHARE`, in that order, and writes it only
after that transaction commits. An
ended connection writes `disconnect` with `scope: "connection"`, `retryable:
false` and `code` `credential_revoked` (revoked) or `instance_unavailable`
(deregistered), none for `lease_expired` or `disconnected`, and closes the
stream; a connection whose `hub_replica` or `stream_count` names another stream
closes it without one. While the lease has passed, the credential is revoked or
expired, the instance is deregistered or the ready is unaccepted, the pass
chooses nothing. Otherwise it chooses `credential.renew` once per stream for
each `pending`, unexpired renewal of the connection, under `message_id`
`renew_<credential_id>` on every stream; then, in issue order and each once
per stream, the stored envelope of every instruction without `reported_at`
whose `issue_seq` is at most the stream's bound, and until
`first_session_report_at` is set only `issue_seq` 1 to 64. The bound is the
highest `issue_seq` a notice released; a stream start and the listener's
return release all the connection row counts. Before each instruction it
writes the `drive.changed` notices queued before that instruction's notice
was handled, and after the last instruction the rest. Before each instruction a pass
writes, and before the pass that follows one that wrote, the stream writes a
heartbeat that fell due; one that falls due while an instruction is being
written waits until that instruction is written. While a pass writes, a notice
that finds the connection, read without a lock, ended or held by another
stream, or the stream's close, cuts the write and ends the stream; any other
write in progress ends by its stall timeout. A pass's
transaction has 10 seconds. A pass whose transaction fails, by a database
error or by that deadline, runs again after 1 second, the wait doubling after
each failed pass up to 30 seconds and multiplied by 1 + r, r uniform in 0 to
0.2; a pass that commits returns the wait to 1 second. A pass that wrote
instructions is followed at once by one whose transaction records their
first write to any stream: it sets `first_written_at`, observes
`computerhub_instructions_queue_wait_seconds` and, when the instruction has a
`trace_context`, is one span `instruction.deliver` in that trace with
`connection.id`, `message.id` and `message.type`, each once that transaction
commits; when it fails, the stream's next pass records the write without
writing the instruction again. Pending recording retains only message/type/trace
metadata, independently of the unreported delivery selection: a report stored
during the writing pass does not discard its successful write. Entries are
removed only after recording commits, and an already recorded write emits no
second observation.

Connection notices (`notice.go`): each replica listens on `tetral_hub_` and the
first 16 hexadecimal characters of the SHA-256 of
`TETRAL_COMPUTER_HUB_REPLICA`, after `tetral_drive_changed` on the same
connection. Every writer that changes what a stream must
write (`instance.IssueInstruction`, `instance.MarkFirstSessionReport`,
`instance.EndConnection`, `hubflow.AcceptReady`) notifies the channel of the
connection's `hub_replica` with `{"workspace_id", "connection_id", "issue_seq"}`
in its transaction, and `instance.ResumeConnection` the previous replica's. A
notice for a stream the replica holds raises the stream's bound to its
`issue_seq` and wakes it; each time the listening connection is in place,
the first time included, every held stream is woken to write all its
unreported instructions, since notices sent while none was in place are lost.
A listener disconnect writes `connection_notices.listener_disconnected`.
Delivery of a `disconnect` is best effort.

Metrics: `computerhub_open_streams`, the streams this replica holds, which the
autoscaler averages; `computerhub_connections_started_total{kind}`, each
`connected` written, `new` or `resumed`;
`computerhub_streams_ended_total{cause}`, each stream the replica held, once when
it ends, by the first cause that ended it: `drain` (the replica's drain or
shutdown closed it, with or without its `disconnect`), `age_limit`,
`stalled` (the socket accepted no byte of a write for 10 seconds),
`connection_ended` (lease expiry, revocation, deregistration or the CLI's
disconnect), `moved` (it
resumed on another stream) or `client_closed` (the client closed it, or a
read or write failed otherwise); the pressure point
`computerhub_instructions`: `_in_progress` (written, final report not
stored), `_queued` (stored, never written) and `_oldest_queued_seconds` (by
the database clock), read at scrape over the unreported instructions of every
live connection in every Workspace through
`tetral_computer_hub_instruction_pressure`, so every replica reports the same
totals and dashboards and alerts aggregate them with `max`, never `sum`; and
`_queue_wait_seconds`. The hub refuses no instruction, so the
point has no rejection counter. The pressure point
`computerhub_controller_requests` reads `_queued` (pending), `_in_progress`
(claimed, not yet fulfilled) and `_oldest_queued_seconds` the same way through
`tetral_computer_hub_request_pressure`; `_queue_wait_seconds` is observed from
creation to claim by the replica that handles the claim, and
`_rejected_total{cause}` counts each Computer Controller `fail` as `failed`, with the
episode records `pressure.rejecting_started` and `pressure.rejecting_ended`.

A ready that carries `startup` and is answered for the first time records the
`cli` cold start: the CLI's `config`, `connect` and `ready` phases with the
reported durations, and `register`, from receiving the ready to answering it
(`workload.BeginReportedColdStart`); an accepted ready completes it, a refused
one ends it with `cli_upgrade_required` and observes nothing.

A stored preparation report ends the computer's `session_computer` cold
start (`workload.RecordStoredColdStart`). Every phase is the difference of two
database clock times stored by the transaction that made the transition:
`request` (the request's `created_at` to its `claimed_at`) and `instance`
(that `claimed_at` to the `ready_accepted_at` of the instance's first
connection whose ready was accepted after the claim), present only for the
computer's first preparation on that connection, and `prepare` (the binding's `created_at` to
its `reported_at`). `start_kind` is `new` for the computer's first preparation
and `reloaded` for a later one. A `prepared` report records `outcome` `ok` and
observes both histograms, the `engine` scope leaving out `request` and
`instance`; a `failed` report records the error code and observes nothing.

Computer Controllers authenticate with the workspace API key; there is no
Computer Controller-specific credential. Every management route acts only in the
principal's workspace, under that workspace's row-level security; no body field
names a workspace.

## Settings

| Variable | Default | Meaning |
|---|---|---|
| `TETRAL_COMPUTER_HUB_MAX_CREDENTIAL_LIFETIME` | `720h` | how far after issuance an issued credential's `expires_at` may lie, and the lifetime of one issued without it; a positive Go duration |
| `TETRAL_ENTRY_PAGE_TOKEN_KEY` | required | 32 bytes as 64 hexadecimal characters that sign list page tokens; every replica reads the same key; `tetral-server init` writes it to `secrets/page-token.key` |
| `TETRAL_COMPUTER_HUB_SERVER_URL` | required | the Engine base URL a claim's bootstrap names as `server_url`: an absolute `http` or `https` URL with a host; `tetral-server start` sets the public entry's address |
| `TETRAL_COMPUTER_HUB_MIN_CLI_VERSION` | `0.0.0` | a ready from a CLI older than this semantic version is refused with `cli_upgrade_required` |
| `TETRAL_COMPUTER_HUB_RECOMMENDED_CLI_VERSION` | `0.0.0` | an instance whose CLI is older than this semantic version reads `cli_update_available: true`; never lower than the minimum |
| `TETRAL_COMPUTER_HUB_REPLICA` | the host's name | this process's name, which two entries on one database never share: the `hub_replica` of the connections whose streams it holds and the source of its connection notice channel |
| `TETRAL_COMPUTER_HUB_STREAM_MAX_AGE` | `30m` | a stream's age limit before its stream-only `disconnect`, plus a random extra of up to a tenth of it drawn per stream; a positive Go duration |
| `TETRAL_COMPUTER_HUB_STREAM_DRAIN_WINDOW` | `10s` | the time over which a stopping replica spreads the stream-only `disconnect`s of its streams; a positive Go duration of at most `15s`, so the drain ends within the 30 seconds `tetral-server stop` waits before it kills the process |
| `TETRAL_COMPUTER_HUB_DRIVE_UPLOAD_BUDGET_BYTES_PER_MINUTE` | `500000000` | the per-minute amount of each Workspace's drive upload budget, shared with `api` through `drive_upload_budgets` (`internal/drive`); an integer of at least `65536`, the least a request counts |
| `TETRAL_BLOB_*` | | the blob store settings `api` and Agent Controller use (`internal/blob`) |

The entry opens the database and the blob store and verifies the schema once
for all its parts. Shutdown drains the streams over the drain window, and the
entry's listeners within the window plus 10 seconds.

Replicas: any replica serves any request, and a replica holds only the
streams it serves, so a CLI resumes on another replica when its replica drains
or dies. `tetral-server start` runs one, `entry-1`.

## Seams

- `ConfigFromEnv` parses every `TETRAL_COMPUTER_HUB_*` setting and the
  principal key.
- `NewRouter(verifier, ...)` is the public route table with its class checks;
  `WithInstanceRoutes` serves the instance and request routes over a database
  client and the `InstanceEvents` and `RequestEvents` fan-outs, which `Run`
  starts; `WithClientRoutes` serves
  the client routes over a database client and the replica's `Streams`, whose
  `Run` listens for connection and drive notices and whose `StreamClock`
  tests drive, and the transfer routes over a `drive.Service` and the
  Workspaces' `drive.UploadBudget`;
  tests mint principals with `auth.InternalPrincipalSigner` and send them
  here directly.
- `Build(cfg, Dependencies)` assembles the router, the metrics collectors and
  the streams into an `Application`, which the entry process
  (`services/entry/run.go`) serves.

## Testing guide

- `config_test.go`: the required settings, overrides and each rejected setting.
- `instance_routes_test.go`, over HTTP as the `computer_hub` role with minted
  principals: a lost creation response replayed without a second instance and
  a changed request refused; the name and `Idempotency-Key` bounds, a refused
  key reading no record; ten concurrent issuances against the credential
  limit; no key outside its issuance response, in reads, lists, error bodies,
  idempotency rows, logs or audit records; the states and fields of instance
  and credential reads; repeated revocation and deregistration; expiry bounds
  and an omitted expiry resolved once; paging 101 instances.
- `instance_stream_test.go`: two streams in two workspaces each receive only
  their own workspace's noticed event.
- `request_routes_test.go`, over HTTP with requests recorded in-process by
  `EnsureRequest`: two workers claiming a `new` and a `wake` request at once,
  the repeated claim and the claim after release; every other action on a
  request in every state; a `wake` claim at the credential limit changing nothing; a
  returned `new` claim retiring its instance and an expired request making way
  for the next; a refused ready leaving the claim and a Computer Controller's fail
  ending it; readies fulfilling a `wake` and a `new` request; reuse recorded
  for a credential a `wake` claim replaced and not for a returned claim's;
  malformed queries; paging one workspace's pending requests, its cursor
  refused under another workspace; a claim of another workspace's request
  answered as an unknown one; one workspace's stream events through another
  replica, none of another workspace's; the queue wait, the
  pressure gauges read through two pools, and a fail counted once.
- `client_routes_test.go`, over HTTP and SSE with the test CLI of
  `integration/enginetest` and a hand-driven `StreamClock`: each credential
  failure on the events route with no connection written; grants capped by the
  credential's expiry and by 45 seconds, and a heartbeat after the expiry
  refused; replayed ready and heartbeat answering their original bytes with
  the lease unchanged, and a second ready, an early heartbeat and a stale one
  refused without a change; a report on an ended connection stale; a
  protocol-error report replayed, conflicting and logged without its message;
  `protocol_version` 2 refused and an unknown optional member accepted; a CLI
  below the minimum refused and read offline with its error; the connection
  states of instance reads and `in_use`; the 65,536-byte body limit; the
  heartbeat schedule and sequences of a first and a resumed stream; a
  revocation or deregistration ending the live connection with its
  disconnect; the old Git ticket route answering as an unknown client route.
- `client_failure_test.go`: first ready/heartbeat cross-route replay conflicts
  return typed 409 before response reconstruction. Authority and replay-ledger
  query failures return 500 without accepting a message or changing the lease
  or replay ledger.
- `instruction_delivery_test.go`, with two hub servers of different replica names
  on one database: a resume on the other replica writing each unreported
  instruction once more as stored, the previous replica's stream closed without a
  disconnect and the lease kept; a resume with 5 seconds of lease left whose
  first heartbeat's answer renews 45 seconds past it; a resume of another
  connection and a fresh start refused with nothing replaced;
  `previous_connection_active` with the remaining lease, then a new connection
  once it passed; the stream-only disconnect between 10 and 11 minutes of a
  10-minute age; each stream of a stopping replica held in a pass getting its
  stream-only disconnect and counted once as `drain`; a notice on the
  holding replica's channel only, and an
  instruction whose notice was lost written after a listener restart and a
  resume; 64 of 70 instructions before the first Session report; a
  revocation waiting for a pass that holds the row and ending the stream,
  and a pass after a revocation choosing nothing; the stored traceparent on a resend,
  one `instruction.deliver` span and the started counter; the pressure gauges
  of a written and a queued instruction whose stream is gone.
- `slow_reader_test.go`, with a test CLI whose socket receive buffer is
  4 KiB: a 16 MB backlog read at 1 MiB/s arriving whole on one stream; one
  read for more than 45 seconds keeping its connection, the two heartbeats
  that fell due written between its edits and answered; a reader that stops
  losing its stream 10 seconds after its last byte, counted once as
  `stalled`, and then resuming on a second hub server; a revocation
  committing while a write is blocked and closing the stream.
- `credential_renewal_test.go`: a stream issuance on an online connection
  answering `202` with one notice and one `credential.renew`, its replay `202`,
  and `409 instance_offline_error` with nothing written without a connection
  or before the ready is accepted; a renewal of an ended connection kept
  `pending` and never written on the next connection; `404 not_found` for every
  credential that may not be fetched and for the retry of a fetch whose answer
  was lost, `409 message_conflict` for its `message_id` with other content; a
  heartbeat with the fetched credential refused, then the resume that
  activates it and revokes the old one in one commit, with grants capped by
  the new expiry; a new connection with it after the old lease passed
  activates it too, revoking the old credential unless it has expired; a use
  of the revoked old credential recorded with one `credential_reused` event,
  a use of a deleted or an expired one not.
- `client_preparation_test.go`, over HTTP and SSE with the test CLI: a
  `session.prepare` for each attached computer at ready, and one for a
  persistent computer added while its connection is online and none after its prepared
  report; a failed preparation prepared again with a new binding and no second
  error for the same code; each failure of a prepared report written once,
  and its replay writing nothing; a binding left preparing for 10 minutes
  taking its report; a late report for an invalid or closing binding changing
  nothing; the `session_computer` cold start from the
  stored times; and a `session.prepare` of exactly 65,536 bytes in one event.
- `client_cold_start_test.go`, with the process telemetry installed: one `cli`
  cold start with the reported phases for the first answered ready, none for a
  replay or a ready without `startup`, and a refused one observing nothing.

## Process diagnostics

The service records through `internal/workload` with the shared HTTP request
records and metrics, the cold start of a service replica, and the `auth.*`
decision records of admission and the operation gate, and the
`instance_credential_audit` record, the three notice listeners' disconnect
records, `client.protocol_error`, `client.lost_changes_ignored` and
`drive.transfer_refused`, declared in
[`observability.json`](../observability/observability.json),
and the `cli` cold start reported by each first answered ready. Every record
of a request the principal check admitted carries its `workspace.id` and
`request.id` (`routes.go`). A `POST
/v1/client/heartbeat` writes no request record, starts no trace and observes no
request histogram; a `GET /v1/client/events` stream writes its record and
stream sample when it ends but starts no span (`routes.go`).

Session-computer phase records are emitted after committed transitions: a fresh
claim ends `request` and starts `instance`; accepted ready ends the claimed
instance phase and starts each issued `prepare`; a changed preparation report
ends `prepare` and records the existing completion summary. Replays emit no
transition. Durations use the stored database endpoints. The request-creation
helper exposes fresh creation and its stored time. Session creation and computer addition emit preparation starts from the
API transaction boundary when an online persistent computer receives its binding.

A fresh Computer Controller claim also records admission at the request pressure point,
ending rejection episodes that have been quiet for at least 60 seconds. Replayed
claims do not count another admission or queue wait.
