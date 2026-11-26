# internal/storage

What the version-one DDL (`postgresql_schema.go` and its sibling schema files)
cannot state: what the columns mean, and the rules that the isolation,
transaction and lock helpers enforce.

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
- The `auth_lookup` policies admit only a fixed `SECURITY DEFINER` function that
  runs as the table owner; a serving role that sets the same setting gains no
  read or write.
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

## Tables

### sessions

`sessions.status` is projected, not one stored axis:

| Value | Meaning | Source |
| --- | --- | --- |
| `running`, `idle` | live residency status | `session_runtime_status.status`, at read time |
| `rescheduling` | a request turn's retry is pending | written here by Bridge; wins over the projection |
| `terminated` | terminal runtime closeout | written here by Bridge; wins over the projection |

`lifecycle_state` (`admitted`, `active`, `archiving`, `archived`, `deleted`) is a
separate admission, archive and tombstone axis. Only an `active` Session admits a
resource update, starts archiving and is claimed by cleanup.

### session_threads

The runnable conversation lane. Bridge writes every status:

| Stored status | Written by | Public status or event |
| --- | --- | --- |
| `running` | child Thread status write | `running` / `thread_status_running` |
| `idle` | child idle or finalization | `idle` / `thread_status_idle` |
| `requires_action` | pending external wait | `idle` with the requires-action stop reason |
| `closed_for_runtime` | `CloseChildControl` (`close_agent`) | `idle`; `resume_agent` resumes it |
| `rescheduling` | child retry settlement | `rescheduling` / `thread_status_rescheduled` |
| `terminated` | terminal closeout for a cause other than the Thread's own failure | `terminated` / `thread_status_terminated` |
| `failed` | terminal closeout for the Thread's own unrecoverable failure | `terminated` / `thread_status_terminated` |

A closeout writes exactly one of `failed` and `terminated`; the public SDK has no
failed Thread. `archived_at` is the public archive lifecycle: `close_agent`
never sets it and never emits `thread_status_terminated`. Public APIs never
return `visibility = 'internal'` rows (such as `approval_reviewer` Threads) and
never expose `main_thread_id` or `role = 'main'`.

### session_events

- `processed_at` is set when Runtime has processed the input, by Bridge's
  delivery and commit path, never at admission; `idx_session_events_pending_client`
  indexes the admitted inputs not yet processed.
- `insert_stream_position` is the immutable Session-wide insert order: the
  position of the event's first change in `session_event_stream_changes`. The
  writer reserves that identity value under the Session's serialization, stores
  it in both position columns with the event's one insert and inserts the change
  at the same value; a later revision moves only `latest_stream_position`. Thread
  lists page by `sequence` instead.
- `model_tool_call_id` and `tool_use_event_id` relate Tool Uses and results: a
  Tool Use or MCP Tool Use carries its model call ID; a Tool Result or MCP Tool
  Result carries the event ID of the Tool Use it answers; only the synthetic
  invalid-tool repair result carries a call ID without a Tool Use.
  `idx_session_events_model_tool_call_unique` is the only Thread-scoped call ID
  check, and `idx_session_events_tool_result_unique` admits one result of either
  kind per Tool Use.
- The four `agent_mail_*` columns are the envelope identity of
  `agent.thread_message_sent` and `agent.thread_message_received` rows; a
  received row's target is its own Thread.
- A PostgreSQL JSON field read fails on every key of a document that contains an
  escaped U+0000, and mail and tool payloads carry model text verbatim. So
  `session_events_tool_relation_shape` and `session_events_agent_mail_shape`
  check scalar columns only, no index or reader casts a mail payload to JSON,
  and only Tool Use rows must stay storable as JSONB, because readers cast their
  payload and projection.

### session_messages and session_message_parts

The context-window projection that `LoadContext` replays on a cold start.

| `kind` | Projects |
| --- | --- |
| `user` | an accepted user input |
| `assistant` | assistant output and tool state; `agent.tool_use` and `agent.tool_result` append parts to the model request's Assistant message |
| `runtime_notification` | a model-visible runtime notice, such as a background command's completion; neither a public `user.message` nor a second tool result |
| `compaction` | the active context-window boundary; `LoadContext` starts at the latest one and loads later rows by sequence |

Usage, status, request and transport metadata, billing data and attachment bytes
never enter it. An embedded message (`user`, `runtime_notification`,
`compaction`, and an Assistant message without a model request) holds its whole
`{"parts":[...]}` document in `data_json`. The Assistant message of a model
request is a parts-mode header: `data_json` is `NULL`, and the header holds
`next_part_index` (the part count and the next zero-based index) and the
request's admitted reasoning count and bytes, whose caps repeat Bridge's
per-request budget. An append locks the header, inserts the new parts at the
next indexes and advances the counters once.

A `session_message_parts` row is one part at its zero-based index, exactly as
its writer admitted it; readers assemble parts in index order and never
serialize them again. `part_kind` and `model_tool_call_id` are copies taken from
the same validated part, so the identity check reads no JSON. Tool events, not
parts, settle tools. The foreign key binds a part to its message's scope and to
parts mode.

### session_thread_context_prefixes

A child Thread's parent transcript, stored as context and not as a child
message, outside the child's message sequence until a successful compaction
consumes it.

### session_pending_tool_uses

The durable route of every public Tool Call until its terminal Tool Result
commits, closing the gap between the Tool Use declaration and executor
admission. It is a cold-resume and stale-reply route, not a context message:
`LoadContext` installs unresolved rows as Thread-local ToolJob state, and a
restored decision is applied, never evaluated again under the current policy.

| Status | Meaning | Entered on | Next |
| --- | --- | --- | --- |
| `pending` | approval open, undecided | `agent.tool_use` with `ask` | `resolving`, `cancelled` |
| `resolving` | execution allowed or denied, the Tool Result awaited | `agent.tool_use` with `allow` or `deny`, or a `user.tool_confirmation` | `resolved`, `cancelled` |
| `resolved` | terminal `agent.tool_result` committed; sets `result_event_id` | `markPendingToolResultResolved` | none |
| `cancelled` | route closed without a Tool Result | interrupt or request closeout | none |

### Other Session tables

- `session_background_tasks`: a background command on a computer whose running
  result the model already saw and which may finish after the Runtime Pod's hot
  state is gone, with the computer, connection and `tool.execute` message that
  run it.
- `session_event_idempotency_keys`: one receipt per Idempotency-Key, holding the
  key's digest, the canonical request hash and the admitted events a replay
  returns; never the raw key, an authentication header, a token, a provider
  credential or a request body.
- `session_runtime_bindings`: the current routing identity of a Runtime Pod
  target. `binding_generation` comes from a database sequence; the Runtime Pod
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
