# internal/eventstream

The read side of the Session event ledger: the public event lists and the
Server-Sent Events change feed. It never writes an event, delivers an input,
executes a tool or calls a Runtime. Every writer of the rows it reads is
`internal/sessioneventwrite`, called by the event append paths of
`internal/sessionevent`, `internal/session`, `internal/runtimecontrol`,
`services/agent-controller/runtimeapi` and `services/agent-controller/delivery`.

## Entry points

`PostgreSQLReader` (`postgresql_reader.go`) serves:

| Read | Purpose |
| --- | --- |
| `ListSessionEvents`, `ListThreadEvents` | paged lists over `session_events` |
| `ListSessionEventChanges`, `ListThreadEventChanges` | the change feed behind SSE |
| `CurrentStreamPosition`, `CurrentThreadStreamPosition` | the exact feed head, retained or pruned |
| `ReadPreviewRequest` (`request_final_messages.go`) | the scoped Start and Thread admission descriptor of a private preview frame |
| `ListRequestFinalMessages` (`request_final_messages.go`) | the End expansion, one complete `agent.message` per page |
| `ReadSessionSignals` (`session_signals.go`) | the per-Session idle signal of Event Stream's shared idle checks |

`list.go` holds the HTTP list handler and its query options; `pagination.go`
holds the signed `session_events` page token.

## Ledger keys

| Key | States | Writer | Reader here | Transitions |
| --- | --- | --- | --- | --- |
| `session_event_stream_changes.stream_position` | absent → N (identity) | append path | change feed, feed head | append-only, strictly increasing per Session in commit order under the Session fence; never rewritten; `upkeep` deletes rows older than 24 h |
| `session_event_feed_retention.pruned_through` | absent → N, increasing | `upkeep`'s retention | feed head, gap check | the highest deleted eligible position of one feed (`session` or `thread:<id>`); never decreases |
| `session_events.insert_stream_position` | N at the event's insert | append path | Session list order and cursor | the position of the event's first change; immutable |
| `session_events.sequence` | assigned per Thread | append path | Thread list order and cursor | unique and stable per Thread |

## Design rules

- The change feed moves on `session_event_stream_changes` and joins each event
  body from `session_events`. The lists read `session_events` only and never
  page over the change log. The Session list orders by
  `insert_stream_position` (ties by `event_id`), one order across Threads; the
  Thread list orders by `sequence`.
- The feed head is the greatest of the newest retained eligible change and the
  feed's `pruned_through`, in one statement, so a fully pruned feed keeps its
  head.
- A change-feed batch, its lifecycle gate and the retention watermark are read
  in one short repeatable-read snapshot, so a prune that commits meanwhile can
  neither hide rows of the batch nor fake a gap. The transaction ends before the
  caller writes to its socket.
- History is lost only when `pruned_through` is past the caller's cursor: the
  read returns `ErrRetainedHistoryGap` and the stream closes through its reader
  failure path. Equality is no gap; sequence gaps, the oldest retained row and
  connection age are never evidence of loss.
- Every read runs in a read-only workspace transaction.
- Every public read returns only `visibility = 'public'` rows. Only the Session
  reads apply `session_visible = TRUE`; the Thread reads do not, so a public
  event hidden from the Session view (for example a sub-thread `agent.tool_use`
  that was allowed or denied) is still listed and counted by its Thread view.
- A Session read marks an event of a thread other than the main thread with
  that thread (`Event.SubAgentThreadOnSessionFeed`); a Thread read marks none.
  `eventwire.MarshalSessionStreamEvent` serves the mark as `session_thread_id`
  on an `agent.tool_use`, an `agent.mcp_tool_use`, a
  `user.tool_confirmation`, an `agent.custom_tool_use` and a
  `user.custom_tool_result`, the events of a call that waits for the client.
- Non-public and `approval_reviewer` Threads are excluded per row by the Session
  reads, through the `session_threads` join, and once per read by the Thread
  reads, where such a Thread reads as not found (`ensureReadableThreadTx`).
- A deleted Session reads as not found for the head, the lists, preview
  admission and every Thread read. An open Session feed stays readable until the
  insert position of the Session's permanent `session.deleted` event is behind
  its cursor (`ensureReadableSessionFeedTx`), and an End expansion uses the same
  gate at the End's own position, so an End ordered before the deletion still
  publishes. The gate reads the event's immutable insert position, never its
  expiring change row.
- A `StreamChange`'s model-request fields (`ModelRequestID`, the Start's
  position, event ID and kind, `ThreadRole`) correlate an End group and close a
  preview; they never reach the public projection.
- A change-feed `agent.message` of a model request carries no payload
  (`DeferredMessage`); its body is read only through `ListRequestFinalMessages`
  after the scoped End and Start lookup. That lookup reads the kind from the
  request's `session_model_requests` row: only an `agent_provider_request`
  serves its final messages, and an `approval_reviewer` or
  `compaction_summary` request serves none. `services/entry/eventstream`'s
  `preview_writer.go` consumes that contract, and its `idle_checks.go` reads
  `ReadSessionSignals`.
