# internal/storage

The Engine control plane's PostgreSQL durable schema: the DDL of each version
(version one's in `postgresql_schema.go` and its sibling schema files, version
two's in `postgresql_schema_version_two.go`), schema initialization
and verification, connection opening, and the Workspace-scoped transaction and
advisory-lock helpers that other packages build their stores on. This file
states what the DDL cannot: what the columns mean, who writes and reads each
row family, and the rules the isolation, transaction and lock helpers enforce.

Durable rows are the source of truth. A Runtime's hot state is residency and
execution state only; Agent Controller loads it again from the rows, so losing it loses no
committed fact.

## Schema files

| File | Holds |
| --- | --- |
| `postgresql_schema.go` | the version-one table, index, policy and trigger DDL |
| `postgresql_runtime_schema.go` | Runtime identity, incarnation, liveness and handoff tables; the process bindings function and the `runtime_retirement` policy |
| `postgresql_auth_schema.go` | Auth policy and token tables; lookup, lock and prune functions; key and grant triggers (see Auth rows below) |
| `postgresql_instance_schema.go` | instance, credential, idempotency, connection, replay, protocol-error, instruction and MCP tool list tables; the connection key lookup and instruction pressure functions |
| `postgresql_computer_schema.go` | computer, request, binding, lost-change and computer idempotency tables; the machine message and drive sync report tables; the request pressure function and the `request_pressure` policy |
| `postgresql_drive_schema.go` | drive, file, version, change, content, blob cleanup, usage, upload budget, Session drive binding and binding drive set tables |
| `postgresql_cleanup_schema.go` | the `agent_controller_incarnation` row and the idle-release due index; the due-Session, drive page, due-blob Workspace, expired connection and due request discovery policies and functions |
| `postgresql_delivery_schema.go` | the indexes of owed work on `session_runtime_inbox`, `session_threads` and `sessions`; the delivery discovery policies and the function `tetral_delivery_due_sessions` |
| `postgresql_retention_schema.go` | feed retention metadata, age and head indexes, flag-checked retention policies and functions |
| `postgresql_schema_version_two.go` | version two: the provider `CHECK` of `platform_provider_keys` (see Platform provider keys below) |
| `postgresql_schema_version_three.go` | version three: a Session's efforts, the flag its binding repeats, and the binding whose Runtime asks for a background summary of a thread (see Efforts and summaries below) |
| `postgresql_migrator.go` | version checksums, baseline steps, `MigrateSchema` and `VerifySchema` |
| `postgresql_migration_logging.go` | safe transaction diagnostics |
| `postgresql_database.go` | `OpenPostgreSQLDatabase` and `OpenPostgreSQLDatabaseFromEnv` |
| `postgresql_readiness.go` | `VerifyRuntimeRole` and the schema readiness checks |
| `durable_time.go` | durable timestamps |

## Auth rows

- Lookup functions take an exact credential digest or identity ID, never SQL or
  a predicate, and take no credential lock: admission locks the policy roots
  first (rule, identity, grant), then rechecks and locks the credential in its
  resolved Workspace. The lock function holds the root row locks for its
  caller.
- Token pruning enforces its cutoff and maximum by the database clock.
- An API key's parent token ID is audit data without a foreign key; token expiry
  never severs the identity and grant lineage.
- A revoked grant ID is terminal: a trigger refuses clearing its tombstone.
- An issued key's lineage, ceiling and scope cannot change after insertion.
- A key's usage generation advances whenever its digest or revocation changes
  and cannot be set by an UPDATE. A usage sample carries the generation it was
  admitted under, so an earlier sample cannot update the key after a rotation
  away and back or a revocation and reactivation. The increment fails past
  bigint instead of wrapping.

## Controller, owed work and retention rows

- `agent_controller_incarnation` is one global row (no Workspace data, no
  policy): the number of the latest started Agent Controller. Initialization
  inserts the row; a missing row is an invariant failure.
- Owed work has no table of its own. The partial indexes
  `idx_session_runtime_inbox_owed`, `idx_session_threads_owed` and
  `idx_sessions_delete_cleanup_owed` serve
  `public.tetral_delivery_due_sessions`, which returns the Sessions with an
  owed input (a notice of a Session with no binding only once a try of it is
  spent), a recovery or an interrupted run, a configuration later than their
  binding's, or an unfinished deletion cleanup, in
  `(workspace_id, session_id)` order, each with `urgent`: whether it owes an
  interrupt that is still to be delivered and was not refused.
- The global due index serves discovery in `(cleanup_after, session_id)` order;
  its predicate repeats the due predicate, and Session IDs are globally unique,
  so the pair is a total order. Each paged discovery has a separate first and
  next statement so the position stays an index condition under a generic plan.
- The discovery functions refuse a cutoff later than the database clock, a
  partly NULL or empty position and a limit outside 1..100 with
  `invalid_parameter_value`; the connection and request discoveries clamp their
  limit to 1..256 and cap each cutoff at the database clock.
- `session_event_feed_retention.feed_key` is `session` or `thread:<id>`, so the
  key never depends on a NULL column. Rows live until a parent purge; change
  expiry never removes them.
- The retention age indexes serve pruning in (age, primary key) order; the head
  indexes bound each feed's newest-first seek to public changes; the pruned
  index serves Event Stream's idle check. None replaces a uniqueness
  constraint.
- Receipt and change pruning lock their candidate page in age and key order,
  skipping rows another transaction holds, and repeat the age condition on the
  locked row. Only rows a statement actually deleted advance a feed watermark,
  and only for a scope whose reader would have returned them; watermarks are
  upserted in key order, never move back, and commit with the deletion.

Besides tables, indexes and row-level security, the baseline holds the
`sessions` agent-version trigger, the Auth key-lineage, key usage-generation and
terminal-grant triggers, and `SECURITY DEFINER` functions with a fixed
`search_path`, each setting its purpose flag at its start and clearing it before
every return: the
Runtime process bindings read, the Auth credential lookup, authority lock and
token prune functions, the Auth connection key lookup, the Computer Hub
instruction and request pressure functions, the delivery and upkeep discovery
functions, and the receipt and change retention functions
([database/README.md](../../database/README.md) states their contracts). It
also inserts the one row of `agent_controller_incarnation`. It runs on
self-managed PostgreSQL and on managed providers, with an ordinary account that
owns the database.

## Efforts and summaries

| Column | Holds |
| --- | --- |
| `sessions.model_efforts_json` | the effort and its source for the main Agent and each listed version, with the model, the address and the model name there where only they decide it, which the Gateway compares before it sends; `NULL` for a Session created before version three |
| `sessions.needs_model_efforts` | whether a release without efforts would leave one of them out |
| `session_runtime_bindings.sends_model_efforts` | the same value, held to the Session's by a foreign key with `ON UPDATE CASCADE`. It defaults to false, so a program that does not write it cannot bind a Session that needs its efforts sent |
| `session_threads.background_summary_binding_id` | the binding whose Runtime said it asks for a summary of the thread beside its turns. It counts only while that binding is the Session's, so a lost Runtime leaves nothing to clear |

## Schema readiness (`postgresql_migrator.go`)

The registry holds three versions: the version-one baseline, version two,
which widens the provider `CHECK` of `platform_provider_keys`, and version
three, which adds the columns of [efforts and summaries](#efforts-and-summaries).
`MigrateSchema`
initializes an empty namespace, committing the baseline with its history entry
in one transaction; on a database whose history is a proper prefix of the
registry it applies each later version in order, one transaction a version;
on a current database it verifies and applies no DDL. Only `tetral-server init`
(`internal/launcher`) calls it. Serving processes call `VerifySchema` and repair
nothing. Every migrator holds `PostgreSQLSchemaAdvisoryLockID` while it inspects
and applies history, so one connection migrates at a time, and a version that
fails, is canceled or loses its connection leaves nothing of itself.

A version, once released, is never edited: its checksum is pinned in
`internal/schemaidentity`, and a change to its DDL is a new version appended to
the registry. A version only adds. Dropping a table or a column, or tightening
a rule, waits until no supported earlier version reads the database.

The database of the next version is served. Both operations accept a history
that is the registry followed by one more version, and then require only what
this version needs: each of its tables with its row security, exactly its
policies on those tables, and each of its constraints, validated and unchanged
(`constraints` in [database/postgresql.json](../../database/postgresql.json),
which a test holds to a fresh schema and rewrites with
`TETRAL_UPDATE_CONTRACT=1`). Tables, policies on them and constraints that the
next version added are not judged, except that a table with a `workspace_id`
must force row security. This is what lets a release be rolled back to the one
before it after the newer one has migrated and written. Two versions on is
refused. Version two is the one exception, accepted during the alpha: it
changes a constraint of version one, so v0.1.0-alpha.4 refuses its database,
and going back to alpha.4 restores the backup taken before the upgrade
([docs/bootstrap.md](../../docs/bootstrap.md#upgrade-and-rollback)). The Gateway judges the same way
(`services/gateway/packages/schema/src/verify.ts`); one table of cases is run
through both.

`MigrateSchemaWith` runs the same migrator over the registry followed by the
migrations it is given. No program calls it; tests use it with
`storagetest.SimulatedNextVersion` to stand in for the next version.

| State | Meaning | `MigrateSchema` | `VerifySchema` |
| --- | --- | --- | --- |
| absent | no history table and no namespace objects | initializes to current | `SchemaErrorMissing` |
| current | history equals the registry | verifies only | accepts |
| occupied, no history | namespace objects without a history table | `SchemaErrorUnexpectedState` | `SchemaErrorMissing` |
| behind | history is a proper prefix of the registry | applies the later versions; an empty history table is `SchemaErrorBehind` | `SchemaErrorBehind` |
| next version | history is the registry and one more version | verifies what this version needs | accepts on the same check |
| ahead | history is two or more versions past the registry | `SchemaErrorAhead` | `SchemaErrorAhead` |
| gap or duplicate | history not contiguous or repeated | rejected | rejected |
| checksum drift | an applied checksum of a version in the registry differs from its pinned identity | `SchemaErrorChecksumDrift` | `SchemaErrorChecksumDrift` |
| RLS drift | tables, row security or policies differ from the contract | `SchemaErrorRLSDrift` | `SchemaErrorRLSDrift` |
| constraint drift | a constraint of this version is missing, changed or not validated, or a current database holds one more | `SchemaErrorConstraintDrift` | `SchemaErrorConstraintDrift` |

## Platform provider keys

The Engine's own provider keys are global rows of `platform_provider_keys`.
Version two replaced its `CHECK` of Anthropic, OpenAI and DeepSeek with one on
the shape of a provider ID. Which providers the Engine hosts is the
application's list (`internal/agent`), which `tetral-server provider-key add`
and the operator script check; the Gateway leaves aside a row of a provider it
does not host, so a later release can add a provider without a schema version.

## Workspace isolation

- Row-level security isolates Workspaces even when a statement forgets its
  `workspace_id` predicate. `postgresqlContract` lists the Workspace-owned
  tables; each has `FORCE ROW LEVEL SECURITY`, so the table owner is subject to
  it too. A superuser or `BYPASSRLS` role still bypasses it, so
  `VerifyRuntimeRole` refuses such a role at startup, before serving, with
  `RuntimeRoleError`.
- `WithWorkspaceTx` sets `tetral.workspace_id` with `set_config(..., true)`: the
  value lives only until the transaction ends, so a pooled connection carries
  no Workspace into its next use, and it travels as a bind parameter, never
  concatenated into SQL. A statement that runs without it compares `NULL` with
  `workspace_id` and sees no rows.
- Policies are dropped and created again, because PostgreSQL 18 has no
  `CREATE POLICY IF NOT EXISTS`.
- Append-only Workspace tables (attachment consumption accounting and Assistant
  message parts) admit `SELECT` and `INSERT` in the caller's Workspace and no
  update or delete.
- The purpose-flag policies (`auth_lookup`, the upkeep discovery and retention
  policies, the pressure policies, `runtime_retirement`) admit rows only while
  one of the `SECURITY DEFINER` functions runs, since each function clears its
  flag before it returns. All processes share the owning account, so a program
  that set a flag itself would pass. Two do, each for one transaction: the
  operator's `tetral-auth-policy` sets `auth_lookup` while it applies a policy
  document, and the attachment collection below sets `attachment_gc`. Row
  security therefore guards against a statement that forgot its Workspace, not
  against a process that was taken over.
- Every setting a policy reads is set with `set_config(..., true)` and by no
  other statement, in Go and in the Gateway, so it ends with its transaction.
  `internal/dbconnect` proves it on one connection of a role that is neither
  superuser nor `BYPASSRLS`: after a commit, a rollback and a canceled
  statement of one Workspace's transaction the connection shows no row and
  refuses a write with no Workspace, shows another Workspace only its own
  rows, and a collector's flag opens no table but its own. The Gateway's
  `credentials-postgresql.test.ts` proves the same of its scoped read.
- The attachment collection reads expired rows and upload entries of every
  Workspace and deletes each in its own Workspace transaction, so its
  cross-Workspace policies admit only `SELECT`.

## Locks

`AcquireSessionRuntimeMutationLock` joins a transaction to the Session
arbitration boundary shared by every decision of `delivery` and every Session
infrastructure mutation. It is per Session, so two Sessions of one Workspace
change concurrently. A caller takes it before it locks any existing Inbox,
Thread or operation row.

## Errors

`PostgreSQLSchemaError` names the failed step and never carries driver text,
SQL or connection details; it keeps the driver's error unexported for the
migration failure record.

## Row-family ownership

The DDL defines columns and constraints, not which service writes or reads a
row; that is a rule of the code, listed here.

| Row family | Writers | Readers |
| --- | --- | --- |
| `sessions` | api Session admission (row and pinned config); Agent Controller writes the `usage_json` projection | Agent Controller LoadContext, Gateway provider lookup, Event Stream |
| `session_threads` | Agent Controller through `internal/runtimecontrol` (status, run, retry and stop-reason columns); Agent Controller child creation; api creation and archive admission | Runtime LoadContext, Event Stream, public Threads API, `internal/childcontrol` |
| `session_events` | api public input admission; Agent Controller runtime events; computer-hub preparation errors and close diagnostics | api list reads, Event Stream |
| `session_event_stream_changes` | `internal/sessioneventwrite` in the event writer's transaction: revision 1 with each event insert, and the processed revision (Agent Controller's commit and delivery); Cleanup deletes rows older than 24 h through its retention function | Event Stream cursor and SSE; Cleanup retention |
| `session_event_feed_retention` | `upkeep`'s change retention, in the deleting transaction, through its function only | Event Stream feed head, gap check and shared idle signal |
| `session_event_idempotency_keys` | api event admission with a supplied key; `upkeep` deletes receipts older than 24 h through its function | api replay and conflict lookup |
| `session_messages` | Runtime declarations stored by Agent Controller; Assistant header counters advanced by Agent Controller appends | Agent Controller LoadContext and prefix readers, Runtime cold repair |
| `session_message_parts` | the `internal/runtimecontrol` append primitive (Agent Controller declaration and settlement, Agent Controller settlement and retirement repair); insert-only | Agent Controller LoadContext and prefix readers; retirement repair reads identities only |
| `session_model_requests` | Agent Controller request start and end; Agent Controller closeout; the one write of an ended background summary request, all through `internal/runtimecontrol` | Agent Controller LoadContext and child forks, Event Stream final messages, api Session usage |
| `session_thread_summaries` | Agent Controller: `StoreSummary` and the end of a synchronous summary request insert a row, `CommitCompaction` and `VoidSummary` settle it | Agent Controller LoadContext, `CommitCompaction` and `VoidSummary` |
| `session_tool_calls` | Agent Controller declaration, settlement and interrupt; Agent Controller settlement through `internal/runtimecontrol`; api approval decision (`pending` to `resolving`) | Agent Controller LoadContext, api approval lookup, `internal/childcontrol` |
| `session_runtime_operations` | Agent Controller, one receipt per operation and idempotency key | Agent Controller replay of the same operation |
| `session_scripts` | Agent Controller through `internal/runtimecontrol`: the declaration of an allowed `execute` and of each call of its script, the script's results, `SettleScriptCompletion`, `SettleLostScript`, an interrupt's commit, `LoadContext`, the notice's append, `delivery`, retirement repair, idle release and termination | each writer, for the row it changes; `LoadContext` and an interrupt's receipt for a thread's notices |
| `session_runtime_status` | status: `runtimecontrol.RefreshSessionStatusTx` (Agent Controller), Session creation, Session termination; binding and cleanup columns: Agent Controller (delivery, retirement repair, Session cleanup), the Cleanup scheduler | Cleanup scheduler, Agent Controller, repair, api idle check |
| `session_runtime_bindings` | Agent Controller (placement, delivery, retirement repair, Session cleanup); Agent Controller termination closeout and Agent Controller handoff release through `internal/runtimecontrol` | Agent Controller delivery, reconcile and repair; Agent Controller receipt fences |
| `runtime_identities`, `runtime_processes` | Agent Controller process registration, report and promotion | Agent Controller receipt fences; Agent Controller placement and delivery fences |
| `runtime_process_liveness` | Agent Controller registration (a `NULL` row) and every successful report | Agent Controller final loss classification, through its lock-only function |
| `session_runtime_handoffs`, `session_runtime_handoff_threads` | Agent Controller handoff release | Agent Controller replay; Agent Controller recovery source checks |
| `session_runtime_inbox` | api input admission; Agent Controller settlement and child control admission; Agent Controller delivery and repair; task notifications | Agent Controller lifecycle and child control, retirement custody, `internal/childcontrol`, api thread archive, Agent Controller Session cleanup |
| `session_background_tasks` | computer-hub (a machine call's running and terminal reports); Agent Controller conversation commit | Runtime task notifications, `upkeep` |
| `session_runtime_tool_results` | Agent Controller accept and consume; computer-hub reports through `internal/runtimecontrol` | Runtime result wait, Agent Controller replay, MCP life cycle |
| `session_attachments` | `internal/imagestore` `Store` in its callers' transactions; Agent Controller collection past the lifetime (`CollectExpired`); Agent Controller Session deletion (`DeleteSession`) | Agent Controller `ResolveAttachment` through `imagestore.Resolve` |
| `session_attachment_uploads` | `internal/imagestore` `Upload` and `Store`; Agent Controller collection past `check_after` | Agent Controller collection, Agent Controller Session deletion |
| `session_attachment_objects` | `internal/imagestore`: `Upload` makes a content's live object, every release marks it, the delete after a release removes it | every read of an attachment's bytes, Agent Controller collection |
| `session_provider_auth` | api inserts each binding once at the Session's creation; it goes with its Session's delete | Gateway provider credential resolution |
| `agent_controller_incarnation` | each start of Agent Controller raises the number (`incharge.Register`) | every writing transaction of `delivery` and `upkeep`, and every transaction that decides by a controller's time limit (`internal/incharge`) |
| `platform_provider_keys` | the operator ops CLI (`services/gateway/scripts/platform-key.ts`) and `tetral-server provider-key add` | Gateway platform key pool (read-only, cached); `tetral-server verify-restore` |
| `auth_federation_rules`, `auth_identities`, `auth_workspace_grants` | `tetral-auth-policy` over the administrative connection (import, removal, grant revocation) | Auth exchange rule and identity reads; grant lookup and authority lock functions |
| `auth_access_tokens` | Auth exchange issuance; pruning through the prune function; `tetral-auth-policy` revocation | Auth admission (lookup function), derived-key issuance |
| `instances`, `instance_credentials`, `instance_idempotency_records` | computer-hub through `internal/instance` | computer-hub; Auth admission (connection key lookup function) |
| `instance_connections`, `connection_upstream_messages`, `connection_protocol_errors`, `connection_instructions` | computer-hub through `internal/instance` and `internal/hubflow`; api and Agent Controller update the issue sequence and insert preparations and tool instructions | computer-hub (the instruction pressure function across Workspaces) |
| `instance_mcp_tool_lists` | computer-hub through `internal/instance` (`ReportMCPToolList`; `Deregister` deletes the instance's rows) | Agent Controller (the local tools of a Session's computers); computer-hub |
| `computers`, `computer_idempotency_records` | api through `internal/computer` (creation, add; idempotency is api only); computer-hub transitions execution and binding state and last error | api Session and computer reads, instance `computer_count`; computer-hub |
| `session_machine_messages` | api through `internal/computer` (`WriteMachineMessageTx`); insert-only | Agent Controller delivery of `machine_message` inputs |
| `computer_requests` | computer-hub through `internal/computer` and `internal/hubflow` (claims, fulfilment, release, fail); Agent Controller creates one at tool call admission | computer-hub request routes (the request pressure function) |
| `computer_bindings` | api, Agent Controller and computer-hub through `internal/computer` | computer-hub reports, instance `binding_count` |
| `session_tool_dispatches` | Agent Controller (admission, controls, turn-end cancel) and computer-hub (fulfilment, reports) through `internal/runtimecontrol` | Agent Controller and computer-hub through `internal/runtimecontrol` |
| `session_tool_reports` | computer-hub through `internal/runtimecontrol` (`StoreToolReportTx`); insert-only, under the CLI's `message_id` | computer-hub (a Session's first `sandbox_unavailable` rejection on a connection) |
| `session_drive_sync_reports` | computer-hub through `internal/runtimecontrol` (`StoreDriveSyncReportTx`); insert-only, under the CLI's `message_id` | Agent Controller delivery of `drive_sync` inputs |
| `computer_lost_changes` | computer-hub through `internal/computer` (`RecordLostChanges`); insert-only | computer-hub |
| `session_drive_bindings` | api through `internal/session`; a deleted drive's row takes its deleted Sessions' bindings with it (`ON DELETE CASCADE`) | api Session reads and drive deletion; api, computer-hub and Agent Controller preparations |
| `drive_binding_sets` | api, computer-hub and Agent Controller through `internal/drive` (`RecordBindingDrives`, `ApplyBindingDrivesReport`) | api, computer-hub and Agent Controller (a preparation's drives, drive transfer access) |

A change to a table's DDL, its writers or readers changes this table.

## Tables

### sessions

`sessions.status` is projected, not one stored axis:

| Value | Meaning | Source |
| --- | --- | --- |
| `running`, `idle` | live residency status | `session_runtime_status.status`, at read time |
| `rescheduling` | a request turn's retry is pending | written here by Agent Controller; wins over the projection |
| `terminated` | terminal runtime closeout | written here by Agent Controller; wins over the projection |

`lifecycle_state` (`admitted`, `active`, `archiving`, `archived`, `deleted`) is a
separate admission, archive and tombstone axis. Only an `active` Session starts
archiving.

### session_threads

The runnable conversation lane. `internal/runtimecontrol` writes every status,
called by Agent Controller:

| Stored status | Written by | Public status or event |
| --- | --- | --- |
| `running` | Thread status write | `running` / `thread_status_running` |
| `idle` | idle or finalization | `idle` / `thread_status_idle` |
| `closed_for_runtime` | the commit of the interrupt that a `close_agent` starts with | `idle`; `resume_agent` resumes it |
| `rescheduling` | retry settlement | `rescheduling` / `thread_status_rescheduled` |
| `terminated` | terminal closeout for a cause other than the Thread's own failure | `terminated` / `thread_status_terminated` |
| `failed` | terminal closeout for the Thread's own unrecoverable failure | `terminated` / `thread_status_terminated` |

A closeout writes exactly one of `failed` and `terminated`; the public SDK has no
failed Thread. `archived_at` is the public archive life cycle: `close_agent`
never sets it and never emits `thread_status_terminated`. Public APIs never
return `visibility = 'internal'` rows (such as `approval_reviewer` Threads) and
never expose `role = 'main'`.

The Thread's turn state is in its row, never derived from events:

| Columns | Meaning |
| --- | --- |
| `run_id`, `run_interrupted` | the open run and whether an interrupt reached it; a terminal Thread has no run |
| `turn_error`, `turn_error_stop_reason` | the last request's error and the stop reason it ends the turn with (`retries_exhausted` or `end_turn`) |
| `provider_attempts`, `compaction_attempts`, `retry_at` | the retry counters, `provider_attempts` of the reply the turn waits for and `compaction_attempts` of the whole turn; `retry_at` is set only while `rescheduling` |
| `background_summary_failures` | how many background summaries of the Thread failed in a row; a summary that is swapped in sets it to 0 |
| `stop_reason`, `stop_reason_event_ids` | the last idle's stop reason; `requires_action` names the Tool Use events it waits on |
| `parent_thread_id`, `task_name`, `source_tool_use_event_id` | a child's lineage: its parent, its task name and the Tool Use that spawned it |

### session_events

- `payload_json` holds only keys its served event carries; Agent Controller refuses an
  event whose payload holds another key.
- `processed_at` of a client's input event is Engine's completion time for
  that input. It is set once, never at admission, by whichever ends the input
  first: the commit of its row, or of an interrupt that cancels it (in
  `runtimeapi`); `delivery`'s settlement of an input whose tries are used up
  and whose row no run took; or `delivery`'s decision of an interrupt, for the queued messages that the interrupt's fence
  cancels (`runtimecontrol.CancelInterruptFencedMessagesTx`); or Agent Controller's end of a
  message row whose command cannot fit one delivery. It does not show that a
  Runtime acknowledged the input: the mailbox row's status records the Runtime's
  acceptance.
- `delivery_status` is `undelivered` on the `user.message` whose row Agent Controller
  ended because its command cannot fit one delivery, and null on every other
  event, an input that a cancellation or exhausted deliveries ended included.
  It is set with `processed_at` in one revision
  (`sessioneventwrite.RecordUndeliveredRevisionTx`), so a stream viewer receives
  the event again under the same ID with the field.
- `insert_stream_position` is the immutable Session-wide insert order: the
  position of the event's first change in `session_event_stream_changes`. The
  writer reserves that identity value under the Session's serialization, stores
  it in both position columns with the event's one insert and inserts the change
  at the same value; a later revision moves only `latest_stream_position`. Thread
  lists page by `sequence` instead.
- `model_tool_call_id` and `tool_use_event_id` relate Tool Uses and results: a
  Tool Use or MCP Tool Use carries its model call ID; a Tool Result or MCP Tool
  Result carries the event ID of the Tool Use it answers.
- A PostgreSQL JSON field read fails on every key of a document that contains an
  escaped U+0000, and mail and tool payloads carry model text verbatim. So
  `session_events_tool_relation_shape` checks scalar columns only, no index or
  reader casts a mail payload to JSON, and only Tool Use rows must stay storable
  as JSONB, because readers cast their payload.

### session_messages and session_message_parts

The context-window projection that `LoadContext` replays on a cold start.

| `kind` | Projects |
| --- | --- |
| `user` | an accepted input; `source` names it (`user`, `agent_message`, `tool_confirmation`, `approval_review`) |
| `assistant` | assistant output and tool state; `agent.tool_use` and `agent.tool_result` append parts to the model request's Assistant message |
| `runtime_notification` | a model-visible runtime notice, such as a background command's completion or the end of a script that the Runtime watched; neither a public `user.message` nor a second tool result. A notice that a thread appends and the end of a script carry their `notice_key`, unique for one thread; only this kind holds one |
| `compaction` | the active context-window boundary; `LoadContext` starts at the latest one and loads later rows by sequence |

Usage, status, request and transport metadata, billing data and attachment bytes
never enter it. A message row is a header: `next_part_index` is its part count
and next zero-based index, and an Assistant message of a model request also
counts its admitted reasoning parts and bytes, whose caps repeat Agent Controller's
per-request budget. An append locks the header, inserts the new parts at the
next indexes and advances the counters once.

A `session_message_parts` row is one part at its zero-based index, exactly as
its writer admitted it; readers assemble parts in index order and never
serialize them again. `part_kind` and `model_tool_call_id` are copies taken from
the same validated part, so the identity check reads no JSON.

### session_thread_context_prefixes

A child Thread's parent transcript, stored as context and not as a child
message, outside the child's message sequence until a successful compaction
consumes it.

### session_thread_prompts

One row per thread: the system segments, tool definitions and announced state
that the thread's Runtime built, at `prompt_version`, which starts at 1 and
grows by one with each replacement and each appended notice. Agent Controller writes it;
the cold load returns it.

### session_model_requests

One row per model request, from its start to its end: its kind
(`agent_provider_request`, `compaction_summary`, `approval_reviewer`), the
message sequence its context runs through, its run, its state (`open`,
`completed`, `failed` with an `error_kind`, `interrupted`) and its usage
columns. The Session's usage is summed from these rows.

A summary request that a thread makes while it goes on working (a background
summary request) has no open row: its row and both of its spans are written
once, already ended, by the first of `CommitCompaction`, `VoidSummary` and
`RecordModelRequestSpans` that names it, with the times the Runtime measured.
`failure_counted` says that this request's failure is in the Thread's
`background_summary_failures`; it turns from false to true at most once.
`counted_input_ids_json` is set only on a summary request that a turn waits
for: the mailbox inputs the Runtime had counted into the context when the
request started. A turn that ends with that request commits exactly these
inputs, whether its end, a void of its summary or the loss of its Runtime
ends it; when its summary is swapped in, the run commits those it had not
claimed. `LoadContext` returns them with the stored summary and with the
last swapped one.

### session_thread_summaries

One row per summary a thread's summary request produced, under the request's
`model_request_id`: its `path` (`background` or `sync`), the text, the
sequence of the last entry it covers (`covers_through_sequence`, of the
parent's entries while `covers_through_parent` is true), the number of parts
those entries held when it was made (`covered_parts`) and the request's times
and usage.

| `state` | Meaning | Next |
| --- | --- | --- |
| `stored` | waits to be swapped in; a Thread holds at most one (a partial unique index) | `swapped`, `voided` |
| `swapped` | `CommitCompaction` wrote its `compaction` entry; `checkpoint_message_sequence` names the entry, `previous_background_summary_failures` the Thread's failures before the swap and `swapped_run_id` the Thread's run that swapped it in, which may follow the run that stored it | none |
| `voided` | given up for its `void_reason`: `entry_changed`, `swap_failed` or `kept_part_too_large` | none |

### session_tool_calls

The durable route of every Tool Call until its terminal Tool Result commits. It
is a cold-resume and stale-reply route, not a context message: `LoadContext`
installs unresolved rows as Thread-local ToolJob state, and a restored decision
is applied, never evaluated again under the current policy.

| Status | Meaning | Entered on | Next |
| --- | --- | --- | --- |
| `pending` | approval open, undecided; for a script's custom tool call, the client's answer awaited | `agent.tool_use` with `ask`, or `agent.custom_tool_use` | `resolving`, `cancelled` |
| `resolving` | execution allowed or denied, the Tool Result awaited; for a custom tool call (no decision), the client's answer accepted and not yet committed | `agent.tool_use` with `allow` or `deny`, a `user.tool_confirmation`, or a `user.custom_tool_result` | `resolved`, `cancelled` |
| `resolved` | terminal Tool Result committed; sets `result_event_id` | the result's settlement | none |
| `cancelled` | a closeout ended the call before an outcome of its own; `result_event_id` names the closeout's result where it has one | interrupt or request closeout, or the closeout of the call's script | none |

### session_scripts

One row per script, the run of one `execute` call, under the execution ID the
Runtime gave that call (`internal/runtimecontrol`, `script.go`).

| Columns | Meaning |
| --- | --- |
| `execution_id`, `session_thread_id`, `execute_tool_use_event_id` | the script, its thread and the `execute` Tool Use it runs for; one script per `execute` (`session_scripts_execute_key`), whose `session_tool_calls` row it goes with (`ON DELETE CASCADE`) |
| `cell_id` | the cell the first result that left the script running named; null until then |
| `status` | `running`, then `ended` (closed for its own end, an interrupt or a turn end) or `lost` (closed for a loss) |
| `call_event_ids` | the Tool Uses of the script's calls, in the order they were declared |
| `notice` | the text the model is owed about a script that stopped after its `execute` was answered running; set only on a closed row, cleared when the thread appends it |

`idx_session_scripts_running` covers the rows that run or hold a notice, the
rows that the closeouts and the readers of notices look for.

### session_runtime_operations

One receipt per Agent Controller operation, source and idempotency key, so a repeated
call returns its first answer. No other reader decides from it.

### session_runtime_inbox

One accepted input for one thread. Besides its status, `run_id`,
`accept_order` and content, the row of a sub-agent's interrupt or close is the
command's control row: `control_operation_id`, `control_action` (`interrupt` or
`close`), the target's `control_disposition` and the asking call in
`control_source_tool_use_event_id`; the four are set together, on an
`interrupt_control` row and on a `resume_control` row only. A `resume_control`
row is what a `resume_agent` call did to its child (`control_action` is
`resume`); it is `committed` when it is written, takes no delivery and is no
interrupt for the thread's order of settled interrupts. A task notification that Agent Controller refused is
`dead_lettered` with the refusal's code in `rejection_reason_code`, which is how
Agent Controller's replay tells a refusal from spent deliveries.

### Other Session tables

- `session_background_tasks`: a background command on a computer whose running
  result the model already saw and which may finish after the Runtime's hot
  state is gone, with the computer, connection and `tool.execute` message that
  run it.
- `session_event_idempotency_keys`: one receipt per Idempotency-Key, holding the
  key's digest, the canonical request hash and the admitted events a replay
  returns; never the raw key, an authentication header, a token, a provider
  credential or a request body.
- `session_runtime_bindings`: the current routing identity of a Runtime
  target. `binding_generation` comes from a database sequence; the Runtime
  owns no durable idle or expiry state.
- `session_machine_messages`: one change to one of the Session's computers,
  delivered as the `machine_message` input of the same `runtime_input_id`;
  `payload_json` holds the change and the computer's Runtime row at that moment.
- `session_drive_sync_reports`: each drive sync report a CLI connection sent,
  once per connection and `message_id`, delivered as the `drive_sync` input of
  the same `runtime_input_id`. `session_thread_id` is the Thread it was stored
  for; moving the input to the main Thread later changes only the input.
- `session_attachments`: one image or document a client posted or a tool
  returned, stored once per Workspace and content hash in the blob store
  (`internal/imagestore`). Its lifetime counts from `created_at`, the storing
  transaction's database clock. `pdf_page_count` is the pages of a PDF as its
  admission counted them: a count of zero or more on every `application/pdf`
  row and NULL on every other, which the table checks.
- `session_attachment_uploads`: an upload whose bytes are in the blob store and
  whose caller has not committed its `session_attachments` row. `check_after` is
  one hour after the upload's database clock; collection releases the bytes of
  an entry still present then.
- `session_attachment_objects`: the stored objects of attachment contents, at
  most one live per Workspace and content (`internal/imagestore` gives the
  states).

Nothing is removed by age alone except where a contract gives the age: event
idempotency receipts and stream changes past the retention cutoff (`upkeep`),
attachments past their lifetime, drive versions past theirs and staged files
(`internal/stagedfile`). `computer_idempotency_records` live as long as their
resource, and ended `instance_connections` and `runtime_processes` rows are
referenced by other rows; none of the three has an expiry a retry or a
reference could not cross, so no pass prunes them.

### workspaces and api_keys

`workspaces` lists every isolation scope; no public API changes it, and its rows
come from `tetral-server workspace create`, never from schema initialization. `api_keys` stores
a deterministic digest of each key, a non-secret prefix and metadata, never the
key. `key_kind` has one value, `standard`.
`last_used_at` is Auth's asynchronous, approximate usage sample; a trigger
(`postgresql_auth_schema.go`) advances `usage_generation` on every digest or
revocation change, so a delayed sample of earlier key material cannot update a
later instance of the key.
