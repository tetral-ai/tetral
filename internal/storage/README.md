# internal/storage

## Design notes

### `postgresql_schema.go`

#### `const`

PostgreSQL DDL constants for the workspace/auth foundation: the `workspaces`
system table, the `api_keys` table, and PostgreSQL row-level security
policies that enforce workspace
isolation at the database level even when application SQL forgets
its explicit workspace_id predicate.

Each statement is idempotent: tables use IF NOT EXISTS, indexes use
IF NOT EXISTS, and RLS policies are recreated through DROP POLICY IF EXISTS
+ CREATE POLICY so a second call against an already-initialized database is
a no-op.

The DDL only relies on ordinary table/index DDL plus the standard
row-level security feature, so it stays portable across self-managed
PostgreSQL and managed providers (RDS, Cloud SQL, Azure Database for
PostgreSQL). This portability applies to the DDL, not the complete database
preparation command: the current role installer requires a PostgreSQL
superuser, which these managed providers do not grant to customer accounts.

#### `createPostgreSQLSessionsTable`

sessions.status is a projected surface, not a single stored axis.

```text
  value          meaning                    source / writer                            precedence
  running/idle   live residency status      projected at READ time from                yields to a direct value
```
session_runtime_status.status
```text
  rescheduling   request-turn retry pending  written directly here by Bridge            wins over the projection
  terminated     terminal runtime closeout   written directly here by Bridge            wins over the projection

```
Read projection (internal/session sessionSelectSQL): a stored terminated
or rescheduling is returned as-is; every other read returns
COALESCE(session_runtime_status.status, sessions.status), so the live
running/idle value comes from session_runtime_status, not from this row.

lifecycle_state {admitted, active, archiving, archived, deleted} is a
separate durable admission/archive/tombstone axis, not the public status.
The admission/archive/delete handlers and the Bridge cleanup scheduler do
branch on the active-vs-archiving distinction: UpdateResource admits an
active session but rejects archiving/archived ("session is archived"),
ArchiveSession runs the active->archiving UPDATE only from active,
DeleteSession rejects an in-progress archiving, and the cleanup claim
proceeds only while lifecycle_state = 'active'.

UPDATE-WITH: internal/session sessionSelectSQL (read projection);
services/bridge bridge_api_events.go (running/idle/
rescheduling/terminated status writes); internal/session service.go and
postgresql_store.go plus services/job-runner
runtime_session_cleanup.go (lifecycle_state branches).

#### `createPostgreSQLSessionThreadsTable`

session_threads is the runnable conversation lane. Its durable status and
visibility carry couplings the CHECK/UNIQUE DDL cannot state.

Status ownership (durable value -> public projection; every write is Bridge):
```text
  durable status       written by                                    public thread status / event
  running              child-thread status write                     running / thread_status_running
  idle                 child idle / finalization                     idle / thread_status_idle
  requires_action      pending external-wait projection              idle + stop-reason / requires-action metadata
  closed_for_runtime   CloseChildControl (close_agent)               idle; resumable by resume_agent
  rescheduling         child retry settlement                        rescheduling / thread_status_rescheduled
  terminated           terminal closeout (CommitRuntimeTermination)  terminated / thread_status_terminated
  failed               terminal closeout (CommitRuntimeTermination)  terminated / thread_status_terminated

```
failed and terminated both project the single public "terminated" (the
public SDK has no thread "failed"): failed is written when the terminal
trigger is the thread's own unrecoverable failure, terminated when the
thread is closed out for another proven-non-resumable cause; a closeout
writes exactly one of the two.

archived_at is a separate public archive lifecycle, not closed_for_runtime:
ordinary close_agent never sets archived_at and never emits
thread_status_terminated.

Visibility (reader rule): public APIs never return visibility='internal'
rows and never expose main_thread_id or role='main' (the primary thread's
internal names). visibility='internal' rows (such as approval_reviewer)
reach only internal service paths that ask for them.

Partial-unique intent (indexes below): idx_session_threads_main_unique
pins one role='main' row per session; idx_session_threads_subagent_task_unique
pins one subagent task_name per parent; idx_session_threads_reviewer_trunk_unique
pins one approval_reviewer trunk (is_trunk) per parent, leaving ephemeral
reviews (is_trunk=false) unconstrained.

UPDATE-WITH: services/bridge child-thread and
runtime_termination status writers; the createPostgreSQLSessionThreads*Index
constants below; internal/session and internal/eventstream reader
projections.

#### `createPostgreSQLSessionEventsTable`

session_events column semantics the DDL does not carry:

processed_at is set only when Runtime has actually processed that input
(the Bridge delivery/commit path), NOT at admission. A NULL processed_at
is an admitted-but-unprocessed public input; idx_session_events_pending_client
indexes exactly those rows.

insert_stream_position is the immutable session-global insert order: the
stream_position of the event's revision-1 change in
session_event_stream_changes. The writer reserves that identity value
after taking its Session serialization and stores it in both stream
positions with the event's one INSERT, then inserts the change at the
same value; a later revision moves only latest_stream_position. It is the
session-level list cursor.
Thread-level list paging uses the per-thread sequence column instead.

model_tool_call_id and tool_use_event_id are the Tool relation. A Tool
Use or MCP Tool Use carries its model call ID; an ordinary or MCP Tool
Result carries the event ID of the Tool Use it answers; only the
synthetic invalid-tool repair result carries a call ID and no Tool Use.
The single writer of each row derives these columns, its payload and its
projection from one validated fact. session_events_tool_relation_shape
checks presence from scalar columns only: a PostgreSQL JSON field read
fails on every key of a document containing an escaped U+0000.
idx_session_events_model_tool_call_unique is the only Thread-scoped
call-ID admission check; idx_session_events_tool_result_unique admits at
most one result of either kind per Tool Use. Tool Use rows alone must stay
JSONB-storable, because readers still cast their payload and projection.

agent_mail_delivery_id, agent_mail_source_thread_id,
agent_mail_target_thread_id and agent_mail_source_tool_use_event_id are the
envelope identity of agent.thread_message_sent and
agent.thread_message_received rows. The writer stores the values it puts
in the payload; a received row's target is its own Thread. Mail carries
model text verbatim, including escaped U+0000, so no index or reader may
cast a mail payload to JSON or JSONB: every mail lookup and join uses
these columns, and session_events_agent_mail_shape checks their presence.

UPDATE-WITH: internal/sessioneventwrite and its event append/delivery
callers; internal/eventstream list/cursor reader;
internal/runtimecontrol, services/bridge and services/job-runner Tool
relation and agent mail writers and readers.

#### `createPostgreSQLSessionMessagesTable`

session_messages is the durable context-window projection LoadContext
replays on cold start. The kind CHECK lists the values; their projection
meaning:

```text
  kind                   projects
  user                   an accepted user-input context message
  assistant              assistant output and tool state (agent.tool_use /
```
agent.tool_result append parts to the model
request's assistant message)
```text
  runtime_notification   an internal, model-visible runtime notice (e.g.
```
background command completion); NOT a public
user.message and NOT a second tool result
```text
  compaction             the active context-window boundary; LoadContext
```
starts at the latest compaction row and loads
later rows by sequence

Usage, status, request/transport metadata, billing data, and raw
attachment bytes never enter this table.

content_storage says where a message's parts live. An embedded message
(user, notification, compaction, and an assistant message without a
model request) stores its whole {"parts":[...]} document in data_json.
The assistant message of a model request is a parts-mode header: its
parts are immutable session_message_parts rows, data_json is NULL, and
the header holds only next_part_index (the part count and the next
zero-based index) and the request's admitted reasoning count and bytes.
An append locks the header, inserts the new parts at the next indexes
and advances the counters once; no part is ever rewritten. The
reasoning caps repeat the Bridge per-request budget.

UPDATE-WITH: services/bridge projection, compaction, and
fork writers and LoadContext; internal/runtimecontrol part append;
services/job-runner Pod-loss repair.

#### `createPostgreSQLSessionMessagePartsTable`

session_message_parts holds the immutable parts of a parts-mode
assistant message, one row per part at its zero-based index. data_json
is the part exactly as its writer admitted it; readers assemble a
message's parts in index order and never re-serialize them. part_kind
and model_tool_call_id are scalar copies the writer derives from the
same validated part: the identity CHECK reads no JSON, and
idx_session_message_parts_tool_identity makes one call and one result
per model call per message independently queryable. Tool events, not
parts, remain settlement authority. Serving roles may only SELECT and
INSERT; the foreign key binds a part to its message's scope and to
parts mode.

UPDATE-WITH: internal/runtimecontrol part append; services/bridge
LoadContext and prefix readers; services/job-runner Pod-loss repair.

#### `createPostgreSQLSessionThreadContextPrefixesTable`

A child thread's parent transcript is durable context material, not a
child message. It remains outside child message sequencing until a
successful compaction checkpoint atomically consumes it.

#### `createPostgreSQLSessionPendingToolUsesTable`

session_pending_tool_uses is the durable route for every public Tool Call
until its terminal Tool Result commits. It closes the crash gap between
the Tool Use declaration and executor admission; approval is one route
state, not the table's ownership boundary.
The row is a cold-resume and stale-reply routing record, NOT a context
message: LoadContext installs unresolved rows as thread-local ToolJob
state, and a rehydrated decision is applied, never re-evaluated under
current policy.

```text
  status      meaning                             entered on                                 legal next
  pending     approval opened, undecided          agent.tool_use(ask) projection             resolving, cancelled
  resolving   execution authorized or denied,     agent.tool_use(allow/deny) projection or   resolved, cancelled
              awaiting the terminal Tool Result   user.tool_confirmation processing
  resolved    terminal agent.tool_result          markPendingToolResultResolved              (terminal)
```
committed (sets result_event_id)
```text
  cancelled   route closed without Tool Result    interrupt or request closeout              (terminal)

```
UPDATE-WITH: services/bridge pending-tool projection, input-commit,
terminal settlement, and LoadContext paths.

#### `createPostgreSQLSessionBackgroundTasksTable`

session_background_tasks is the durable recovery record for background
commands that already returned a model-visible running result but may
finish after the owning Runtime Pod hot state is gone: a command on a
computer, with the computer, connection and tool.execute message that
run it.

UPDATE-WITH: internal/runtimecontrol/tool_reports.go (startMachineTaskTx,
endMachineTaskTx).

#### `createPostgreSQLSessionEventIdempotencyKeysTable`

session_event_idempotency_keys stores one receipt per client-supplied
Idempotency-Key: the key's digest, the canonical request hash and the
complete admitted response events a replay returns. It never stores raw
Idempotency-Key values, auth headers, bearer tokens, provider credentials,
or raw request bodies. A request without the header writes no receipt. A
receipt is live for 24 hours after created_at, the database admission time.

#### `createPostgreSQLSessionRuntimeBindingsTable`

session_runtime_bindings stores current routing identity for Runtime Pod
targets only. Bridge owns this binding row and allocates
binding_generation from the database-backed monotonic sequence below;
Runtime Pod does not own durable idle or expiry lifecycle state.

#### `createPostgreSQLSessionMachineMessagesTable`

session_machine_messages holds one row per machine message: a change to
one of the Session's computers that the Runtime learns through a
machine_message input of the same runtime_input_id. payload_json is the
change and the computer's Runtime row at that moment.

#### `createPostgreSQLSessionDriveSyncReportsTable`

session_drive_sync_reports holds each drive sync report a CLI connection
sent, once per connection and message_id, with the drive_sync input of
the same runtime_input_id it was delivered as. computer_id is its
binding's, session_thread_id the thread it was stored for: a later move
of the input to the main thread changes the input only. drive_sync_json
is the report's drive_sync.

#### `createPostgreSQLSessionAttachmentsTable`

One row per image or document a client posted or a tool returned,
stored once per Workspace and content hash in the blob store
(internal/imagestore). created_at is the storing transaction's database
clock, from which the attachment's lifetime counts.

#### `createPostgreSQLSessionAttachmentUploadsTable`

One row per attachment upload whose bytes are in the blob store and
whose caller has not committed its session_attachments row
(internal/imagestore). check_after is one hour after the upload's
database clock; the collection releases the bytes of an entry still
present then.

#### `createPostgreSQLWorkspacesTable`

workspaces is the system/catalog table that lists every isolation
scope. This stage exposes no public workspace lifecycle API; rows
are supplied by deployment/bootstrap data and never chosen by the
schema initializer.

#### `createPostgreSQLApiKeysTable`

api_keys stores workspace-scoped bearer credentials. The full
raw key is never persisted; only a deterministic non-recoverable
digest plus a non-secret prefix and metadata are stored.

`key_kind` distinguishes the single bootstrap row per workspace
(refreshed by startup from ENGINE_API_KEY) from the standard rows
created by POST /v1/api_keys. A partial unique index on
(workspace_id) WHERE key_kind = 'bootstrap' enforces the
"exactly one bootstrap key per workspace" invariant without
blocking multiple standard keys.

`last_used_at` is Auth's asynchronous, approximate usage sample. A
trigger in postgresql_auth_schema.go advances `usage_generation` on
every digest or revocation change, so a delayed sample of earlier
credential material cannot update a later instance of the key.

#### `createPostgreSQLSessionsWorkspaceSeqIndex`

Phase 2 query-path indexes. Each one supports the
rowid-replacement list path or the cascade lookup. CREATE INDEX
IF NOT EXISTS keeps idempotence; the index set is intentionally
minimal and behavior-aligned, not speculative.

#### `createPostgreSQLApiKeysBootstrapUniqueIndex`

Partial unique index: at most one bootstrap row per workspace.
Standard rows are unconstrained, so a workspace can have many
active API keys created through POST /v1/api_keys.

#### `const`

Direct Job Runner discovery indexes, restricted to pending rows of the five
Job Runner kinds: tenant seeks and per-tenant raw windows ordered by the scan
key, and the next-future-job seek. The scan key leads with the stored
negative_priority column rather than an expression: unary minus is not
leakproof, so under row-level security a range bound on the expression would
run as a filter after the policy instead of an index condition.

#### `postgresqlContract`

postgresqlContract enumerates the workspace-owned tables on which Engine's
runtime traffic must be subject to RLS. Each table is enabled with
FORCE ROW LEVEL SECURITY so even the table owner is subject to RLS
in normal connections; superuser/BYPASSRLS roles still bypass it,
which is why VerifyRuntimeRole rejects those roles before serving.

#### `PostgreSQLSchemaError`

PostgreSQLSchemaError is the storage-local origin error for the
PostgreSQL schema initialization path. Error() text is public-safe:
it names the failed step but does not embed pgx error text, raw SQL,
or connection details. It keeps the driver's error in an unexported
field, which a migration's failure record reads as its cause.

Tables. Order follows foreign-key ownership: workspaces before
api_keys, agents before agent_versions, environments and agent_versions
before sessions, and vaults before credentials.

#### `for`

RLS: enable + force on every workspace-owned table, then
(re)create the workspace_isolation policy. Each ALTER TABLE is
idempotent. Policy refresh uses DROP IF EXISTS + CREATE because
CREATE POLICY does not have IF NOT EXISTS in PostgreSQL 18.

#### `for`

Append-only workspace tables (attachment-consumption accounting and
assistant message parts): serving roles may read and insert rows in
their workspace, but no policy admits an update or delete.

#### `for`

Only a fixed SECURITY DEFINER function executing as the actual table
owner can use this path. A serving caller setting the same GUC gains
neither global reads nor writes after the function returns.

Narrow transient-attachment sweep policy: the blob garbage
collector reclaims expired and consumed attachments across every
workspace, so it cannot carry a workspace predicate. The policy is
enabled only inside that sweep transaction.

SELECT and UPDATE only: the sweep reads candidates and marks them, and
nothing else. A FOR ALL policy would also let a bug inside the sweep
transaction insert or delete rows in any workspace.

The attachment collection reads expired rows and upload entries
across every workspace and deletes them in each one's own
workspace transaction, so its cross-workspace policies are SELECT
only.

#### `quoteIdentifier`

quoteIdentifier double-quotes a PostgreSQL identifier. The rls
targets are hardcoded constants and never user input, so the helper
is a lightweight safety wrapper for embedding identifiers in
fmt.Sprintf — not a general-purpose escape.

#### `WithWorkspaceTx`

WithWorkspaceTx opens a PostgreSQL transaction, sets the
transaction-local `tetral.workspace_id` GUC to workspaceID, invokes
fn against the transaction, and commits if fn returns nil. On any
error the transaction is rolled back.

Workspace-owned business writes/reads must run through this helper
so PostgreSQL row-level security policies see a configured
workspace_id. A SELECT/INSERT/UPDATE/DELETE that runs without the
setting hits the workspace_isolation policy with NULL = workspace_id
(which is false), so RLS fails closed when workspace context is missing.

Connection-pool safety: the helper uses set_config with the
transaction-local flag (third argument true), equivalent to
`SET LOCAL`. The setting reverts at COMMIT/ROLLBACK so a
connection returned to the pool does not leak workspace context to
the next caller.

#### `if`

set_config with the third argument true is the transaction-local
equivalent of SET LOCAL. Unlike SET LOCAL the value can flow
through a bind parameter, which avoids any string concatenation
of the workspace identifier into SQL.

#### `transactionExecutor`

SessionRuntimeMutationAdvisoryLockCategory serializes the runtime
mutations of one session across Engine instances. It is session-scoped,
not workspace-scoped, so two sessions in the same workspace can still
change concurrently.
"sesr"

#### `AcquireSessionRuntimeMutationLock`

AcquireSessionRuntimeMutationLock joins a transaction to the short,
database-wide Session arbitration boundary shared by Queue lease admission
and Session infrastructure mutations. Callers must take this lock before
locking pre-existing Queue, Inbox, Thread, or operation rows.

#### `RuntimeRoleError`

RuntimeRoleError indicates that the active PostgreSQL connection
role bypasses RLS. Engine startup must reject such a role before
serving traffic because workspace isolation cannot be enforced
against superusers or roles with the BYPASSRLS attribute.

#### `VerifyRuntimeRole`

VerifyRuntimeRole checks that the active connection role is not a
PostgreSQL superuser and does not have the BYPASSRLS attribute.
Engine startup runs this against the runtime *sql.DB before serving
requests so a misconfigured DSN cannot silently disable RLS.
