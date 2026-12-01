# internal/storage

The Engine control plane's PostgreSQL durable schema: the version-one DDL
(`postgresql_schema.go` and its sibling schema files), schema initialization
and verification, connection opening, and the Workspace-scoped transaction and
advisory-lock helpers that other packages build their stores on. This file
states what the DDL cannot: what the columns mean, who writes and reads each
row family, and the rules the isolation, transaction and lock helpers enforce.

Durable rows are the source of truth. A Runtime's hot state is residency and
execution state only; Bridge loads it again from the rows, so losing it loses no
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
| `postgresql_cleanup_schema.go` | the Cleanup scheduling cursor and due index; the due-Session, drive page, due-blob Workspace, expired connection and due request discovery policies and functions |
| `postgresql_retention_schema.go` | feed retention metadata, age and head indexes, owner-checked retention policies and functions |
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

## Cleanup and retention rows

- The Cleanup cursor is one global row (no Workspace data, no policy): the
  elected scheduler's owner generation and its position in the current cycle.
  Either every progress field is NULL, or a cycle cutoff exists with no
  position yet, or the cutoff has a complete `(cleanup_after, session_id)`
  position. Initialization inserts the row; a missing row is an invariant
  failure.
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
  constraint. `jobRunnerKindSQLList` is the five-kind Job Runner allowlist that
  terminal retention repeats in its indexes, selection and DELETE.
- Receipt and change pruning lock their candidate page in age and key order,
  skipping rows another transaction holds, and repeat the age condition on the
  locked row. Only rows a statement actually deleted advance a feed watermark,
  and only for a scope whose reader would have returned them; watermarks are
  upserted in key order, never move back, and commit with the deletion.
- Runner terminal retention expires acknowledged and cancelled rows 24 hours
  and dead-lettered rows 168 hours after their terminal time (hours, so the
  session time zone cannot change it). A NULL terminal time is never replaced
  by another column: such rows stay and are counted up to 256.

Besides tables, indexes and row-level security, the baseline holds the
`sessions` agent-version trigger, the Auth key-lineage, key usage-generation and
terminal-grant triggers, and `SECURITY DEFINER` functions with a fixed
`search_path`, each setting its purpose flag at its start and clearing it before
every return: the
Runtime process bindings read, the Auth credential lookup, authority lock and
token prune functions, the Auth connection key lookup, the Computer Hub
instruction and request pressure functions, the Cleanup discovery functions,
and the Cleanup receipt, change and Queue Job Runner terminal retention
functions ([database/README.md](../../database/README.md) states their
contracts). It also inserts the Cleanup scheduling cursor's one row. It runs on
self-managed PostgreSQL and on managed providers, with an ordinary account that
owns the database.

## Schema readiness (`postgresql_migrator.go`)

There is one version, the version-one baseline, and no upgrade path.
`MigrateSchema` initializes an empty namespace, committing the whole baseline
with its history entry in one transaction, or verifies the exact current
identity and applies no DDL; it rejects every other state. Only
`tetral-server init` (`internal/launcher`) calls it. Serving processes call `VerifySchema` and
repair nothing. Every migrator holds `PostgreSQLSchemaAdvisoryLockID` while it
inspects and applies history, so one connection migrates at a time.

| State | Meaning | `MigrateSchema` | `VerifySchema` |
| --- | --- | --- | --- |
| absent | no history table and no namespace objects | initializes to current | `SchemaErrorMissing` |
| current | history equals the version-one baseline | verifies only | accepts |
| occupied, no history | namespace objects without a history table | `SchemaErrorUnexpectedState` | `SchemaErrorMissing` |
| behind | history is a proper prefix of the registry | `SchemaErrorBehind` | `SchemaErrorBehind` |
| ahead, gap or duplicate | history newer, not contiguous or repeated | rejected | rejected |
| checksum drift | an applied checksum differs from its pinned identity | `SchemaErrorChecksumDrift` | `SchemaErrorChecksumDrift` |
| RLS drift | isolation policies differ from the contract | `SchemaErrorRLSDrift` | `SchemaErrorRLSDrift` |

The pinned identity is in `internal/schemaidentity`; a DDL change changes it.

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
- The purpose-flag policies (`auth_lookup`, the Cleanup discovery and retention
  policies, the pressure policies, `runtime_retirement`) admit rows only while
  one of the `SECURITY DEFINER` functions runs, since each function clears its
  flag before it returns. All processes share the owning account, so a program
  that set a flag itself would pass; no code does.
- The transient attachment sweep reclaims rows of every Workspace, so its policy
  has no Workspace predicate, holds only inside the sweep transaction, and
  admits only `SELECT` and `UPDATE`. The attachment collection reads expired
  rows and upload entries of every Workspace and deletes each in its own
  Workspace transaction, so its cross-Workspace policies admit only `SELECT`.
- The Job Runner discovery indexes cover pending rows of the five Job Runner
  kinds and lead with the stored `negative_priority` column, not the expression
  `-priority`: unary minus is not leakproof, so under row-level security a range
  bound on the expression runs as a filter after the policy instead of an index
  condition.

## Locks

`AcquireSessionRuntimeMutationLock` joins a transaction to the Session
arbitration boundary shared by Queue lease admission and every Session
infrastructure mutation. It is per Session, so two Sessions of one Workspace
change concurrently. A caller takes it before it locks any existing Queue,
Inbox, Thread or operation row, and locks Queue rows before Inbox rows.

## Errors

`PostgreSQLSchemaError` names the failed step and never carries driver text,
SQL or connection details; it keeps the driver's error unexported for the
migration failure record.

## Row-family ownership

The DDL defines columns and constraints, not which service writes or reads a
row; that is a rule of the code, listed here.

| Row family | Writers | Readers |
| --- | --- | --- |
| `sessions` | api Session admission (row and pinned config); Bridge writes the `usage_json` projection | Bridge LoadContext, Gateway provider lookup, Event Stream |
| `session_threads` | Bridge and Job Runner through `internal/runtimecontrol` (status, run, retry and stop-reason columns); Bridge child creation; api creation and archive admission | Runtime LoadContext, Event Stream, public Threads API, `internal/childcontrol` |
| `session_events` | api public input admission; Bridge and Job Runner runtime events; computer-hub preparation errors and close diagnostics | api list reads, Event Stream |
| `session_event_stream_changes` | `internal/sessioneventwrite` in the event writer's transaction: revision 1 with each event insert, and the processed revision (Bridge commit, Job Runner delivery); Cleanup deletes rows older than 24 h through its retention function | Event Stream cursor and SSE; Cleanup retention |
| `session_event_feed_retention` | Cleanup change retention, in the deleting transaction, through its function only | Event Stream feed head, gap check and shared idle signal |
| `session_event_idempotency_keys` | api event admission with a supplied key; Cleanup deletes receipts older than 24 h through its function | api replay and conflict lookup |
| `session_messages` | Runtime declarations stored by Bridge; Assistant header counters advanced by Bridge and Job Runner appends | Bridge LoadContext and prefix readers, Runtime cold repair |
| `session_message_parts` | the `internal/runtimecontrol` append primitive (Bridge declaration and settlement, Job Runner settlement and retirement repair); insert-only | Bridge LoadContext and prefix readers; retirement repair reads identities only |
| `session_model_requests` | Bridge request start and end; Job Runner closeout, both through `internal/runtimecontrol` | Bridge LoadContext and child forks, Event Stream final messages, api Session usage |
| `session_tool_calls` | Bridge declaration, settlement and interrupt; Job Runner settlement through `internal/runtimecontrol`; api approval decision (`pending` to `resolving`) | Bridge LoadContext, api approval lookup, `internal/childcontrol` |
| `session_bridge_operations` | Bridge and Job Runner, one receipt per operation and idempotency key | Bridge replay of the same operation |
| `session_runtime_status` | status: `runtimecontrol.RefreshSessionStatusTx` (Bridge, Job Runner), Session creation, Session termination; binding and cleanup columns: Bridge, Job Runner (delivery, retirement repair, Session cleanup), the Cleanup scheduler | Cleanup scheduler, Job Runner, repair, api idle check |
| `cleanup_schedule_cursor` | Cleanup scheduler (generation acquisition, fenced cycle start, checkpoint, reset); initialization inserts the row | Cleanup scheduler |
| `session_runtime_bindings` | Job Runner (placement, delivery, retirement repair, Session cleanup); Bridge and Job Runner termination closeout and Bridge handoff release through `internal/runtimecontrol` | Job Runner delivery, reconcile and repair; Bridge receipt fences |
| `runtime_process_pods`, `runtime_processes` | Bridge process registration, report and promotion | Bridge receipt fences; Job Runner placement and delivery fences |
| `runtime_process_liveness` | Bridge registration (a `NULL` row) and every successful report | Job Runner final loss classification, through its lock-only function |
| `session_runtime_handoffs`, `session_runtime_handoff_threads` | Bridge handoff release | Bridge replay; Bridge and Job Runner recovery source checks |
| `session_runtime_inbox` | api input admission; Bridge settlement and child control admission; Job Runner delivery and repair; task notifications | Bridge lifecycle and child control, retirement custody, `internal/childcontrol`, api thread archive, Job Runner Session cleanup |
| `session_background_tasks` | computer-hub (a machine call's running and terminal reports); Bridge conversation commit | Runtime task notifications, Cleanup |
| `session_runtime_tool_results` | Bridge accept and consume; computer-hub reports through `internal/runtimecontrol` | Runtime result wait, Bridge replay, MCP life cycle |
| `session_transient_attachments` | Bridge stage, activate, consume and collection | Gateway `ResolveTransientAttachment`, Bridge LoadContext |
| `session_attachments` | `internal/imagestore` `Store` in its callers' transactions; Bridge collection past the lifetime (`CollectExpired`); Job Runner Session deletion (`DeleteSession`) | Bridge `ResolveAttachment` through `imagestore.Resolve` |
| `session_attachment_uploads` | `internal/imagestore` `Upload` and `Store`; Bridge collection past `check_after` | Bridge collection, Job Runner Session deletion |
| `session_provider_auth` | api inserts each binding once at the Session's creation; it goes with its Session's delete | Gateway provider credential resolution |
| `queue_jobs` | owning services admit in their transaction; the Queue Service transitions; Queue maintenance deletes old terminal Job Runner rows through its retention function | Job Runner, Cleanup scheduler |
| `queue_partition_counters` | Queue admission and bounded Queue maintenance | Queue admission and maintenance |
| `platform_provider_keys` | the operator ops CLI | Gateway platform key pool (read-only, cached) |
| `auth_federation_rules`, `auth_identities`, `auth_workspace_grants` | `tetral-auth-policy` over the administrative connection (import, removal, grant revocation) | Auth exchange rule and identity reads; grant lookup and authority lock functions |
| `auth_access_tokens` | Auth exchange issuance; pruning through the prune function; `tetral-auth-policy` revocation | Auth admission (lookup function), derived-key issuance |
| `instances`, `instance_credentials`, `instance_idempotency_records` | computer-hub through `internal/instance` | computer-hub; Auth admission (connection key lookup function) |
| `instance_connections`, `connection_upstream_messages`, `connection_protocol_errors`, `connection_instructions` | computer-hub through `internal/instance` and `internal/hubflow`; api and Bridge update the issue sequence and insert preparations and tool instructions | computer-hub (the instruction pressure function across Workspaces) |
| `instance_mcp_tool_lists` | computer-hub through `internal/instance` (`ReportMCPToolList`; `Deregister` deletes the instance's rows) | Bridge (the local tools of a Session's computers); computer-hub |
| `computers`, `computer_idempotency_records` | api through `internal/computer` (creation, add; idempotency is api only); computer-hub transitions execution and binding state and last error | api Session and computer reads, instance `computer_count`; computer-hub |
| `session_machine_messages` | api through `internal/computer` (`WriteMachineMessageTx`); insert-only | Job Runner delivery of `machine_message` inputs |
| `computer_requests` | computer-hub through `internal/computer` and `internal/hubflow` (claims, fulfilment, release, fail); Bridge creates one at tool call admission | computer-hub request routes (the request pressure function) |
| `computer_bindings` | api, Bridge and computer-hub through `internal/computer` | computer-hub reports, instance `binding_count` |
| `session_tool_dispatches` | Bridge (admission, controls, turn-end cancel) and computer-hub (fulfilment, reports) through `internal/runtimecontrol` | Bridge and computer-hub through `internal/runtimecontrol` |
| `session_tool_reports` | computer-hub through `internal/runtimecontrol` (`StoreToolReportTx`); insert-only, under the CLI's `message_id` | computer-hub (a Session's first `sandbox_unavailable` rejection on a connection) |
| `session_drive_sync_reports` | computer-hub through `internal/runtimecontrol` (`StoreDriveSyncReportTx`); insert-only, under the CLI's `message_id` | Job Runner delivery of `drive_sync` inputs |
| `computer_lost_changes` | computer-hub through `internal/computer` (`RecordLostChanges`); insert-only | computer-hub |
| `session_drive_bindings` | api through `internal/session`; a deleted drive's row takes its deleted Sessions' bindings with it (`ON DELETE CASCADE`) | api Session reads and drive deletion; api, computer-hub and Bridge preparations |
| `drive_binding_sets` | api, computer-hub and Bridge through `internal/drive` (`RecordBindingDrives`, `ApplyBindingDrivesReport`) | api, computer-hub and Bridge (a preparation's drives, drive transfer access) |

A change to a table's DDL, its writers or readers changes this table.

## Tables

### sessions

`sessions.status` is projected, not one stored axis:

| Value | Meaning | Source |
| --- | --- | --- |
| `running`, `idle` | live residency status | `session_runtime_status.status`, at read time |
| `rescheduling` | a request turn's retry is pending | written here by Bridge; wins over the projection |
| `terminated` | terminal runtime closeout | written here by Bridge; wins over the projection |

`lifecycle_state` (`admitted`, `active`, `archiving`, `archived`, `deleted`) is a
separate admission, archive and tombstone axis. Only an `active` Session starts
archiving and is claimed by cleanup.

### session_threads

The runnable conversation lane. `internal/runtimecontrol` writes every status,
called by Bridge and Job Runner:

| Stored status | Written by | Public status or event |
| --- | --- | --- |
| `running` | Thread status write | `running` / `thread_status_running` |
| `idle` | idle or finalization | `idle` / `thread_status_idle` |
| `closed_for_runtime` | `CloseChildControl` (`close_agent`) | `idle`; `resume_agent` resumes it |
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
| `provider_attempts`, `compaction_attempts`, `retry_at` | the retry counters; `retry_at` is set only while `rescheduling` |
| `stop_reason`, `stop_reason_event_ids` | the last idle's stop reason; `requires_action` names the Tool Use events it waits on |
| `parent_thread_id`, `task_name`, `source_tool_use_event_id` | a child's lineage: its parent, its task name and the Tool Use that spawned it |

### session_events

- `payload_json` holds only keys its served event carries; Bridge refuses an
  event whose payload holds another key.
- `processed_at` of a client's input event is Engine's completion time for
  that input. It is set once, never at admission, by whichever ends the input
  first: the commit of its row, or of an interrupt that cancels it (Bridge's
  commit, or Job Runner's when it commits an interrupt); Job Runner's
  settlement of an exhausted delivery whose row no run took; or Job Runner's
  delivery of an interrupt, for the queued messages that the interrupt's fence
  cancels (`queue.CancelInterruptFencedMessagesTx`); or Job Runner's end of a
  message row whose command cannot fit one delivery. It does not show that a
  Runtime acknowledged the input: the mailbox row's status records the Runtime's
  acceptance.
- `delivery_status` is `undelivered` on the `user.message` whose row Job Runner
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
| `runtime_notification` | a model-visible runtime notice, such as a background command's completion; neither a public `user.message` nor a second tool result. A notice that a thread appends carries its `notice_key`, unique for one thread; only this kind holds one |
| `compaction` | the active context-window boundary; `LoadContext` starts at the latest one and loads later rows by sequence |

Usage, status, request and transport metadata, billing data and attachment bytes
never enter it. A message row is a header: `next_part_index` is its part count
and next zero-based index, and an Assistant message of a model request also
counts its admitted reasoning parts and bytes, whose caps repeat Bridge's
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
grows by one with each replacement and each appended notice. Bridge writes it;
the cold load returns it.

### session_model_requests

One row per model request, from its start to its end: its kind
(`agent_provider_request`, `compaction_summary`, `approval_reviewer`), the
message sequence its context runs through, its run, its state (`open`,
`completed`, `failed` with an `error_kind`, `interrupted`) and its usage
columns. The Session's usage is summed from these rows.

### session_tool_calls

The durable route of every Tool Call until its terminal Tool Result commits. It
is a cold-resume and stale-reply route, not a context message: `LoadContext`
installs unresolved rows as Thread-local ToolJob state, and a restored decision
is applied, never evaluated again under the current policy.

| Status | Meaning | Entered on | Next |
| --- | --- | --- | --- |
| `pending` | approval open, undecided | `agent.tool_use` with `ask` | `resolving`, `cancelled` |
| `resolving` | execution allowed or denied, the Tool Result awaited | `agent.tool_use` with `allow` or `deny`, or a `user.tool_confirmation` | `resolved`, `cancelled` |
| `resolved` | terminal Tool Result committed; sets `result_event_id` | the result's settlement | none |
| `cancelled` | a closeout ended the call before an outcome of its own; `result_event_id` names the closeout's result where it has one | interrupt or request closeout | none |

### session_bridge_operations

One receipt per Bridge operation, source and idempotency key, so a repeated
call returns its first answer. No other reader decides from it.

### session_runtime_inbox

One accepted input for one thread. Besides its status, `run_id`,
`accept_order` and content, the row of a sub-agent's interrupt or close is the
command's control row: `control_operation_id`, `control_action` (`interrupt` or
`close`), the target's `control_disposition` and the asking call in
`control_source_tool_use_event_id`; the four are set together, on an
`interrupt_control` row only. A task notification that Bridge refused is
`dead_lettered` with the refusal's code in `rejection_reason_code`, which is how
Job Runner's replay tells a refusal from spent deliveries.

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
  transaction's database clock.
- `session_attachment_uploads`: an upload whose bytes are in the blob store and
  whose caller has not committed its `session_attachments` row. `check_after` is
  one hour after the upload's database clock; collection releases the bytes of
  an entry still present then.

### workspaces and api_keys

`workspaces` lists every isolation scope; no public API changes it, and its rows
come from deployment data, never from schema initialization. `api_keys` stores
a deterministic digest of each key, a non-secret prefix and metadata, never the
key. `key_kind` separates the one bootstrap row per Workspace, refreshed at
startup from `ENGINE_API_KEY`, from the keys created by `POST /v1/api_keys`.
`last_used_at` is Auth's asynchronous, approximate usage sample; a trigger
(`postgresql_auth_schema.go`) advances `usage_generation` on every digest or
revocation change, so a delayed sample of earlier key material cannot update a
later instance of the key.
