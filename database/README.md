# PostgreSQL contracts

This directory owns the machine-readable PostgreSQL isolation contract shared by
Go services, Bun services and test infrastructure.

- `postgresql.json` enumerates the Workspace-RLS surface of the live schema
  (versions one to three; its own `version` is the format of the file) used by
  Go and TypeScript readiness checks. Workspace is the sole database tenant
  dimension; Session and Thread isolation remains explicit relational and
  lifecycle ownership inside a Workspace. Ordinary Workspace tables get one
  read/write isolation policy. The append-only Workspace tables
  (`session_message_parts`, `session_machine_messages`,
  `computer_lost_changes` and
  `session_drive_sync_reports`) get only a Workspace SELECT policy and a
  Workspace INSERT policy, so nobody updates or deletes their rows.
  `columns` lists every column of that version's tables with its type as
  PostgreSQL prints it, whether it refuses a null, and its default, identity
  or generation; `constraints` lists every primary key, unique, foreign key,
  check and exclusion constraint with its definition as PostgreSQL prints it.
  A readiness check requires each of them, unchanged and each constraint
  validated, which is how it knows the database of the next version still
  holds what this version reads and writes. On that database a table of this
  version may hold a column the list does not name only when the database
  fills it itself (it takes a null, or has a default, an identity or a
  generation), since this version's writes never name it; on this version's
  own database it may hold none. `internal/storage` holds both lists to a
  fresh schema and rewrites them under `TETRAL_UPDATE_CONTRACT=1`.

## One account

Every process connects with the same ordinary account, and that account owns
the schema: `tetral-server init` creates it with the address it is given. The
account is neither a superuser nor `BYPASSRLS` (`VerifyRuntimeRole` refuses
either at startup), and every Workspace table has `FORCE ROW LEVEL SECURITY`,
so the owner is held to its policies. This isolates Workspaces on every
ordinary code path. It does not isolate the programs that share the account
from each other: which service writes which rows is a rule of the code, not of
a grant.

The functions below read across Workspaces. Each is `SECURITY DEFINER` with
`search_path = pg_catalog`, qualified objects and revoked public execution. Each
sets its purpose flag with `set_config(..., true)` when it starts and clears it
before every return; an error inside the function aborts the statement, and a
savepoint rollback restores the setting with it. So the flag never outlives the
call, neither in the caller's transaction nor on its pooled connection. A
policy that admits rows for a purpose requires only the flag, so clearing the
flag is what keeps it from leaking; no database check stops code that shares
the account from setting a flag outside its function, so a new place that sets
one is reviewed in the schema SQL. A statement after the call,
in the same transaction, sees only the Workspace it set. (A function's own
`SET` clause would scope the flag by itself, but PostgreSQL lets only a
superuser, or a role a superuser granted `SET` on the parameter, put a custom
setting there.)

The Runtime identity tables are global, with no Workspace column or policy:
`runtime_identities` holds each Runtime identity and its last promoted
registration, `runtime_processes` each registered incarnation with its address,
capacity, phase and retirement, and `runtime_process_liveness` one row per
incarnation with its last report time by the database clock (NULL until the
first report, kept after retirement). Retiring an incarnation reads its bound
Sessions across Workspaces through
`public.tetral_runtime_process_bindings(text,text)`, whose flag
`tetral.runtime_retirement` admits only SELECT on `session_runtime_bindings`
and returns Workspace and Session IDs only.

Agent Controller has one non-tenant table, `agent_controller_incarnation`: a
singleton row, inserted by initialization, holding the number of the latest
started controller. Each start raises it; a decision or an idle release is
committed only while the row still holds the number of the process that makes
it.

Agent Controller's `delivery` finds the Sessions that are owed something
across Workspaces through the account-owned security-definer
`public.tetral_delivery_due_sessions(text,text,integer)`, which sets
`tetral.delivery_discovery` for the SELECT-only delivery discovery policies on
`session_runtime_inbox`, `session_threads`, `session_runtime_bindings`,
`sessions` and `session_machine_messages`, and returns Workspace and Session
IDs only. Its `upkeep` finds the Sessions due for idle release through the
account-owned security-definer
`public.tetral_cleanup_due_sessions(timestamptz,timestamptz,text,integer)`,
which has a fixed search path, qualified objects and revoked public execution.
It sets `tetral.cleanup_discovery`, and the SELECT-only `cleanup_discovery`
policy on `session_runtime_status` admits a row only when that flag is set. The function returns Workspace, Session and
due time, never Session content.

The daily drive cleanup discovers drives the same way:
`public.tetral_cleanup_drive_page(text,text,integer)` sets
`tetral.cleanup_drive_discovery`, which the SELECT-only
`cleanup_drive_discovery` policy on `drives` checks, and
returns Workspace and drive IDs only, deleted drives included. Every per-drive
step then runs in that drive's Workspace-scoped transactions. After the drives,
`public.tetral_cleanup_due_blob_workspaces(text,integer)` sets
`tetral.cleanup_due_blob_discovery` for the
`cleanup_due_blob_discovery` policy on `drive_blob_cleanup` and returns the
IDs of the Workspaces holding a due entry, including those that no longer have
a drive.

The computer phase discovers the same way:
`public.tetral_cleanup_expired_connections(timestamptz,integer)` sets
`tetral.cleanup_connection_discovery` for the
`cleanup_connection_discovery` policy on `instance_connections`, and
`public.tetral_cleanup_due_requests(timestamptz,timestamptz,integer)` sets
`tetral.cleanup_request_discovery` for the
`cleanup_request_discovery` policy on `computer_requests`. Each returns
Workspace and row IDs only; every end, return and expiry then runs in that
row's Workspace-scoped transaction.

Retention uses the same pattern with the flag `tetral.retention_maintenance`.
`upkeep` calls
`public.tetral_prune_event_idempotency(timestamptz,timestamptz,text,text,bytea,integer)`
and `public.tetral_prune_event_changes(timestamptz,timestamptz,text,text,bigint,integer)`.
Each has `search_path = pg_catalog`, qualified
objects and revoked public execution, and takes only a cutoff it caps at its own
database clock minus the fixed age, a continuation key, and a
limit it clamps to 0..256; none accepts a table, role, duration or SQL text.
Each returns only counts, the last examined key, and `more_remaining` from one indexed
`LIMIT 1` probe for another eligible row, never content. The
`retention_maintenance_select`, `_insert`, `_update` and
`_delete` policies require the flag
and grant exactly: SELECT/UPDATE/DELETE on `session_event_idempotency_keys`
and `session_event_stream_changes` (UPDATE is needed for
`FOR UPDATE`); SELECT/INSERT/UPDATE on `session_event_feed_retention`; SELECT on
`session_events` and `session_threads` for feed eligibility, reading only scope,
visibility and type or role columns.

`session_event_feed_retention` is a Workspace-RLS table holding, per Session
feed (`feed_key = 'session'`) and per Thread feed (`'thread:' || session_thread_id`),
the highest pruned stream position that feed's reader would have returned. Its
CHECK ties the key to the nullable Thread column, and its composite foreign keys
cascade only from a future Session or Thread purge, so watermarks outlive the
change rows they summarize. Event Stream only reads it; only the change
retention function writes it. Its `(workspace_id, session_id, pruned_through
DESC)` index serves Event Stream's shared idle check, which reads a Session's
highest watermark across its feeds.

`instances` and `instance_credentials` are Workspace-RLS tables of CLI
registrations and their connection credentials, which only Computer Hub writes. A credential row holds the SHA-256 digest of its key, never the
key; a revoked one names its cause, `delete`, `deregistration` or
`pending_activation`, `new_claim_returned` or `request_ended`. A credential delivered on the stream renews a live
connection: it names that connection and the credential it replaces, has no
digest until the CLI fetches its key, and records the fetch and its first
authenticated use. An instance row keeps the latest use of a credential that
such an activation revoked. `instance_idempotency_records`, also
Workspace-RLS and written by the hub alone, holds one row per issuing request's
`Idempotency-Key`, scoped to the principal's credential and the route, with
the request body's fingerprint, the instance and credential the request
created and the status it answered.
`instance_connections` holds one row per CLI connection of an instance, kept
after it ends: its credential, the Computer Hub replica holding its stream, its lease, the
accepted or refused ready, the latest accepted heartbeat and the end. A
partial unique index allows one connection per instance that has not ended.
`connection_upstream_messages` is the connection's replay ledger of accepted
upstream messages other than ready and heartbeat, keyed by the SHA-256 of the
`message_id`, with the request fingerprint and the exact answer; ending the
connection deletes its rows. `connection_protocol_errors` keeps each accepted
protocol-error report, its message as UTF-8 bytes, since a JSON string may hold
U+0000. `connection_instructions` holds one row per Session
instruction issued on a connection: its `message_id`, unique over all
connections, its issue sequence on the connection, the exact envelope every
write sends with the issuing work's trace context, and the times of its first
write and of its final report; the connection row keeps its latest issue
sequence and the time of its first Session report. Computer Hub
writes these four tables and only inserts protocol errors. API also updates
the connection issue sequence and inserts preparation instructions when Session
creation or computer addition attaches an online persistent instance.
The hub's instruction pressure gauges read across Workspaces through the
account-owned security-definer
`public.tetral_computer_hub_instruction_pressure()`, which only
Computer Hub calls. It sets `tetral.instruction_pressure`, and the
SELECT-only `instruction_pressure` policies on `instance_connections` and
`connection_instructions` admit a row only when that flag is set; it returns the two counts and the age of
the oldest queued instruction by the database clock, and nothing else. Its
request pressure gauges read the same way through
`public.tetral_computer_hub_request_pressure()`, which only Computer Hub
calls: it sets `tetral.request_pressure` for the
SELECT-only `request_pressure` policy on `computer_requests` and returns the
pending and claimed counts and the age of the oldest pending request.
Auth resolves a connection key before it knows the Workspace through the
account-owned security-definer
`public.tetral_auth_lookup_connection_key(bytea)`, which only Auth calls,
with a fixed search path, a qualified table and revoked public execution. It
sets `tetral.auth_lookup`, and the SELECT-only `auth_lookup` policy on
`instance_credentials` admits a row only when that flag is set. The function returns the Workspace, instance
and credential IDs that hold the exact digest, whatever the credential's state,
and nothing else.

`session_runtime_handoffs` and `session_runtime_handoff_threads` are internal
Workspace-RLS receipts retained through Session lifetime. They preserve exact
old binding/process release identity, immutable all-Thread continuation decisions
and each thread's recovery identity; Session deletion cascades them. They are not public
events. Ordinary receipt replay still requires the unchanged exact live binding;
release replay uses separately authenticated old-owner proof.

### Migration diagnostics

The migrator emits `schema.migration.started` and `schema.migration.completed`
for the initial schema, or `schema.migration.failed` when migration fails.
Records include `operation=database.migrate`, `schema.version` when known,
`schema.step`, `duration_ms`, and `transaction.outcome`. Outcomes describe the
initialization transaction, not the complete deployment:

- `not_started`: no transaction was established for this attempt.
- `committed`: `Commit` acknowledged success. A later lock-release failure does
  not undo it.
- `rolled_back`: an explicit rollback before any commit attempt succeeded.
- `unknown`: no acknowledgement establishes the transaction result, including a
  failed `Commit` or an unconfirmed rollback. Reconnect and check history before
  deciding whether to retry; never infer rollback from a connection error.

Failure records contain a constant safe message and classification,
`db.sqlstate` when the PostgreSQL driver supplies a valid code, and the
driver's error as `error.message`. SQL, parameters and connection strings are
not logged.
An exact-current database produces no per-version migration records.

## Tests

`internal/storage/storagetest` gives each test a private clone of one template
database initialized with the current schema, whose login owns the clone's
objects as the one account does in production.

The supported database and test baseline is PostgreSQL 18, including when a
focused test receives an administrative `TETRAL_TEST_DATABASE_URL`. That override
selects the server, not an older-version compatibility profile.
