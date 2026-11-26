# internal/eventstream

Package eventstream serves the read-only public event list and Server-Sent
Events change feed over the session event ledger. It never writes events,
consumes queue jobs, executes tools, or calls Runtime Pod.

OWNS:

Read RPCs over the ledger:
```text
  ListSessionEvents / ListThreadEvents                 paged list APIs over session_events
  ListSessionEventChanges / ListThreadEventChanges     SSE change feed
  CurrentStreamPosition / CurrentThreadStreamPosition  exact SSE feed head (retained or pruned)
  ReadPreviewRequest                                   exact scoped Start/thread admission descriptor for a private preview frame
  ListRequestFinalMessages                             database-proven End expansion, one complete agent.message per page
  ReadSessionSignals                                   coarse per-Session idle signal for Event Stream's shared idle checks
```
Bounds: MaxStreamBatchSize (100) caps rows per change-feed fetch;
MaxSessionSignalBatch (128) caps Sessions per signal statement;
defaultListLimit (20) and maxListLimit (100) bound the list page size;
a request-final page holds exactly one message (limit 1).
Signed session_events page token (resource "session_events", version 3), in pagination.go.
Reads, never writes, five tables:
```text
  session_event_stream_changes  SSE cursor movement (stream_position)
  session_event_feed_retention  per-feed pruned_through watermark (head, gap check and Session signal)
  session_events                event body (type, payload_json, processed_at) and list paging keys
  session_threads               thread visibility/role gate joined into every public read
  sessions                      lifecycle_state readability guard (deletion rules under INVARIANTS)

```
STATE MACHINE (durable ledger keys this reader pages on; every writer named
here lives OUTSIDE this package — internal/sessioneventwrite, called by the
event append paths in internal/sessionevent, internal/session,
internal/runtimecontrol, services/bridge and services/job-runner):

```text
key                                          | states                     | writer (external) | reader (this pkg)                            | transitions
session_event_stream_changes.stream_position | absent -> N (IDENTITY)     | append path       | change feed + Current*StreamPosition (head)  | append-only, strictly increasing per (workspace,session) in commit order under the Session fence; rows are never rewritten; Cleanup deletes rows older than 24 h
session_event_feed_retention.pruned_through  | absent -> N, increasing    | Cleanup retention | feed head + change-feed gap check            | highest deleted eligible position of one feed ('session' or 'thread:<id>'); never decreases
session_events.insert_stream_position        | N at the event INSERT      | append path       | ListSessionEvents ordering + session cursor  | the revision-1 change position, written with the event and immutable thereafter
session_events.sequence                      | assigned (thread-local) | append path       | ListThreadEvents ordering + thread cursor    | unique and stable per (workspace,session,thread); the thread-scoped paging key

```
INVARIANTS:

- SSE cursor movement is read from session_event_stream_changes
  (stream_position); the event body on each change is JOINed in from
  session_events. The SSE head is GREATEST(newest retained eligible change,
  the feed's pruned_through) in one statement, so a fully pruned feed keeps
  its head. The list APIs read session_events only and never page over the
  change log.
- A change-feed batch, its lifecycle gate and its retention watermark share
  one short repeatable-read snapshot. When pruned_through exceeds the actual
  cursor, eligible history the viewer never read is gone: the read returns
  ErrRetainedHistoryGap and the stream closes through its reader-failure
  path. Equality is not a gap; sequence gaps, the oldest retained row and
  connection age are never evidence of loss.
- The session list orders and pages by the immutable insert_stream_position
  (event_id tie-break), giving a stable session-global order across threads; the
  thread list orders and pages by the thread-local sequence.
- Every read runs inside a workspace read-only transaction; the reader issues no
  writes and touches no queue, tool, or Runtime Pod surface.
- Every public read excludes internal-visibility rows (visibility = 'public').
  The session-hidden gate (session_visible = TRUE) is applied only by the
  session-scoped reads — ListSessionEvents, CurrentStreamPosition,
  ListSessionEventChanges; the thread-scoped reads (ListThreadEvents,
  CurrentThreadStreamPosition, ListThreadEventChanges) intentionally omit it.
  session_visible is independent of visibility, so a public but session-hidden
  event (e.g. a non-whitelisted sub-thread agent.tool_use) is filtered from the
  session views yet is still returned and counted by the thread views once the
  thread passes the readability guard.
- Non-public and approval_reviewer threads are excluded two ways: the session
  reads drop such events per row through the session_threads join, while the
  thread reads gate the whole read once — a missing, non-public, or
  approval_reviewer thread reads as not-found (ensureReadableThreadTx).
- A deleted session reads as not-found for opening reads (Current*StreamPosition),
  lists, preview admission and every thread-scoped read. An already-open
  Session feed is the exception: ensureReadableSessionFeedTx keeps it
  readable until the insert position of its permanent session.deleted event
  is behind the cursor, and the Session End-group expansion uses the same
  gate keyed by the End's own position, so an End ordered before the
  deletion still publishes. The gate never reads the expiring change row.
- Change-feed agent.message rows linked to a model request select no payload
  (NULL payload_json, DeferredMessage). Their bodies are read only through
  ListRequestFinalMessages after the exact scoped End/Start lookup.

UPDATE-WITH:

- internal/eventstream/postgresql_reader.go — the read queries themselves.
- internal/eventstream/request_final_messages.go — preview admission and
  End-group reads.
- services/event-stream/preview_writer.go — the SSE writer that consumes the
  deferred-message and End-group contract.
- services/event-stream/idle_checks.go — the shared idle checks that read
  ReadSessionSignals and wake viewers on a changed signal.
- internal/eventstream/pagination.go — page-token position/sequence keys.
- internal/eventstream/list.go — list limit bounds and query options.
- internal/storage/postgresql_schema.go — stream_position IDENTITY,
  insert_stream_position default, and thread sequence uniqueness.
- internal/sessioneventwrite/sessioneventwrite.go — the one writer that
  reserves stream_position and writes insert_stream_position with the event.

## Design notes

### `postgresql_reader.go`

#### `sessionFeedHeadQuery`

sessionFeedHeadQuery is the exact Session feed head in one statement:
GREATEST(newest retained eligible change, the feed's pruned_through, 0). The
retained seek walks the Session head index newest first and joins the
permanent event and Thread headers for exact eligibility.

#### `ErrRetainedHistoryGap`

ErrRetainedHistoryGap reports that change retention has pruned an eligible
position after the caller's cursor, so the feed can no longer be delivered
completely from that cursor. It is an internal read failure: the stream
closes through its ordinary reader-failure path.

#### `err`

One short repeatable-read snapshot covers the lifecycle gate, the
retention watermark and the batch, so a prune committing after the
snapshot cannot hide rows of this batch or fake a gap. The transaction ends
before the caller writes to its socket.

#### `var`

Retention has lost an unread eligible position only when its watermark
passed the actual cursor. Equality is safe, and sequence gaps or the
oldest retained row prove nothing.

#### `ensureReadableSessionFeedTx`

ensureReadableSessionFeedTx keeps an established Session feed, or an End
group selected at position after, readable while the Session's permanent
public session.deleted event lies beyond that position. It keys on the
event's immutable insert position, never on its expiring change row; a
deleted Session without that event is unreadable.
