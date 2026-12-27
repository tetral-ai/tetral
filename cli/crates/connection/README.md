# connection

Every request to Engine belongs here, with two owners, each one task per App
Server:

- the **Connection owner**, which owns the connection to Engine, from
  authentication and the event stream to the classification and routing of
  Session instructions, and also the count of Session records, the
  **probe slots**, the right to run one directory probe, and the task
  pressure point `tetral_tasks`;
- the **Report outbox**, which owns every report that answers or follows an
  instruction, from admission until its matching ACK, refusal or connection end.

## Design rules

- Admitted instruction trace context follows Session close requests and their
  reports. A repeated
  close uses its own instruction trace even when answering from a saved result.
  Missing or invalid trace context remains absent.

- The peer crates reach Engine only through the interfaces whose
  implementations belong here, as the peer rule of `cli/README.md` states.
- Its owners follow the owner rules of `cli/README.md`. The Connection owner
  runs every request and every stream read in a task of its own, tagged
  with a number unique in the process, and applies a result only while its
  tag is current, so work of an ended attempt or connection never changes a
  later one (`owner`).
- No deadline is waited for with one timer: the owner reads the seam clock
  whenever it wakes and, while anything waits for a time, wakes at least once
  per recheck interval, so a deadline that passed while the machine slept is
  acted on within that interval of waking (`owner`).
- A connection is new or resumed only by a valid `connected`: one that
  passes the schema, whose `resumed` is `true` only for a resume of the same
  connection (`attempt::AttemptKind::connected`).
- Ready and each heartbeat keep their `message_id`, sequence and first send
  time through every retry, and their ACK grants a deadline from that first
  send (`ready::grant`). Both pass their own decoder before their first send
  (`ready::checked`).
- From the moment ready is built until its matching ACK, Session
  instructions wait in arrival order, at most `staging::STAGING_MAX`
  (`staging`).
- A stream is bounded before it is parsed: a line longer than the event
  limit plus `data: ` or an event whose data is over the limit closes it
  (`stream`).
- Each event after a stream's first valid `connected` is handled in one
  order: its envelope's schema, then for a Session instruction its
  identities (`classify`), the replay ledger, the payload's schema of a
  `session.close` or `session.drives`, and routing, where a
  `session.prepare` is admitted (below); the owners of the other Session
  instructions decide their payloads' schema failures (`owner`). A
  connection message whose `connection_id` is not the stream's is recorded
  as `protocol.foreign_connection` and ignored.
- An instruction's content fingerprint is the SHA-256 of its envelope with
  object members sorted by name and no whitespace, so member order and
  whitespace are no change (`protocol::fingerprint`). The same `message_id`
  and fingerprint starts nothing; another fingerprint is a `message_conflict`.
- A protocol error is `message_conflict` or `invalid_message` with a fixed
  text for its class, carries `request_message_id` only when the envelope's
  `message_id` reads as an ID, never the invalid content or a guessed
  identity, and goes through the Report outbox (`protocol_error`).
- The transport follows no redirect and never records a request's headers or
  body (`http`). Reports go over connections of their own, through the proxy
  that the CLI's other requests take (`http::Uploads`). An upload's progress
  is the bytes written to its TCP socket less those the socket still holds
  unacknowledged, as the kernel counts them, so that a body waiting in the
  send buffer is not taken for one that has left (`http::Progress`).
- Every report is encoded and sender-checked before entering the mailbox.
  The App Server retains at most 256 MiB of complete encoded report bodies,
  including 8 MiB reserved for compact tool errors and non-tool control replies.
  Ordinary tool results, including result-bearing `tool.stdin` and `tool.cancel`
  replies, cannot consume that reserve. An admission failure returns
  to execution, which releases the unpublished result and reports
  `resource_exhausted`; a running command is stopped and reaped first.
  Reserve-eligible replies try ordinary capacity and then reserve without changing
  their content.
  If even reserve cannot retain a reply, the logical connection ends and pending
  reports are dropped; unconfirmed results may be unknown (`outbox`, `report_memory`).
- Pending delivery and HTTP frames share one immutable body. Every retry preserves
  identity and bytes. The last body reference releases its charge, including
  transport references surviving cancellation. A new logical connection shares
  the same budget. This is a retained-body limit, not a process RSS limit.
  Reports have no disk copy and are not recovered after process restart.
- A matching ACK, deterministic refusal, explicit cancellation or logical
  connection end releases the corresponding report owner. Only ACK confirms
  delivery or advances Session and ledger success state. Explicit cancellation
  retains its existing no-callback guarantee. Temporary stream loss retains
  reports on their original logical connection; connection end cancels uploads.
  An attempt ends at its size-scaled total or after 10 seconds without TCP
  acknowledgment progress, including connection establishment and waiting for
  the response (`report_deadline`, `http`).
- A credential renewal fetches the credential that `credential.renew`
  names once the connection is `online`, writes `credentials/credentials.json`
  atomically and only then resumes the stream with it; a fetch Engine
  refuses or answers without a valid credential, and a write that fails,
  keep the current credential. With memory-only credentials
  (`Config::memory_credentials`, Linux container mode) nothing is written:
  the new credential replaces the current one in memory and the stream
  resumes as after a write. From the first resume attempt with the new
  credential until `connected` or the connection's end, neither owner
  starts a request, and a `401 credential_revoked` answer to a request sent
  with a credential being or already replaced is no refusal: the request
  is sent again with the new key under its `message_id` (`credential`,
  `owner`, `outbox`). Pending report and heartbeat retries do
  not schedule timer wakes during switching. Connection and resume deadlines
  remain active; completing the switch restores retry work. A downstream
  renewal message ID is handled once per logical connection, including a
  rejected fetch; a new notice ID may fetch the same credential again.
  Adoption records `credential.renewed` once with instance, connection and
  credential identities; the record contains no key.
- A `session.prepare` is admitted before it reaches its Session binding
  owner: a payload that fails its schema gets `invalid_input`, and a Session
  without a record while `sessions::RECORDS_MAX` exist or a new operation
  the ledger could not record gets `resource_exhausted`, each in a `failed`
  report with no record and no owner created; it is a new operation when
  its binding was not yet routed on the connection (`owner`). A
  `session.prepare` creates its Session's owner when it has none
  (`sessions`).
- At most `probe_slots::PROBES_MAX` probes hold a slot; a request that finds
  none free waits in arrival order and is answered `Exhausted` after
  `probe_slots::PROBE_WAIT`, and every waiting request is `Cancelled` at the
  connection's end and at the stop. A slot comes back only when its owner
  returns it after reaping its probe, and the stop is answered only once no
  probe holds one and every Session binding owner has reported its tasks'
  processes confirmed gone, so that the shutdown waits for them up to its
  deadline (`probe_slots`, `owner`). The stop has the owners end their tasks
  before it ends the connection, so that the tasks get the termination
  procedure's grace, and ends a held connection with `POST
  /v1/client/disconnect`, so that Engine ends it at once and the next App
  Server connects without waiting out its lease; the stop is answered once
  that request has its answer or failed, which takes at most the request's
  deadline (`owner`).
- The task pressure point combines supervised-task pressure through
  `ConnectionPort` with MCP activity events forwarded by the App Server to
  the Connection owner. The supervised-task inputs remain: a `tool.execute` staged, one that leaves its
  staging queue without starting, a task's start, from the queue with its
  wait or at its admission, its end, and each `tool.execute` they reject
  `resource_exhausted`; the Connection owner counts that rejection itself
  for a Session without an owner, whose factory rejects such an
  instruction at its first step. Its series are set at each change and at
  each check of the owner's times (`task_pressure`, `owner`). For a local MCP
  call the manager's existing `ActivitySink` hooks report when it takes the
  Session-admitted call and when that call first ends locally, including
  rejection or connection-end discard. The App Server forwards these events
  to the Connection owner regardless of whether idle exit is enabled. These
  events update only the active MCP count, not the staged `tool.execute`
  queue, its wait histogram or rejection episodes. The Connection owner
  remains the only writer of the combined active gauge.
- A stream reads one event of up to `stream::EVENT_MAX_BYTES` until the CLI
  starts submitting a ready that advertises `tool_execution`, and of up to
  `stream::TOOL_EVENT_MAX_BYTES` from then on, a resumed stream of that
  connection from its start; a larger event closes the stream unread
  (`stream::EventLimit`, `owner`).
- A tool instruction goes to its Session's owner, which decodes and admits
  it, or, for a Session without one, to the factory, which rejects it; it
  creates no owner and no record (`sessions`).
- The replay ledger records a new operation only while its reserve stays
  free after recording it; the rest may use the reserve; it never removes an
  entry to make room, and an entry goes only once its instruction's final
  report is acknowledged and no stream can deliver the instruction again
  (`ledger`). The test seam `connection.final_acked` counts after the
  Connection owner applies each instruction's final ACK to that ledger.
  `outbox.answered` only establishes that the Report outbox applied an
  answer and queued any final ACK events; the Connection owner may still
  have to consume them.

## State

The Connection owner owns the connection's phase (`owner::Phase`: waiting
for an attempt, connecting, a held connection in `registering`, `online` or
`resuming`, `blocked` and `stopped`), the reconnect backoff, the last
connection held, which a new connection names as its predecessor, the staged
instructions, the held connection's replay ledger and the bindings it routed
a `session.prepare` for and its renewal with the
`credential.renew` notices it has not yet handled, the credential in use and one written that no
connection has taken yet, the handle of each Session binding owner and whether
it holds a record, the probe slots, the task pressure point, and the status
fields `connection_state`, `connection_id`, `credential_id`, `expires_at`
and `last_error`.

The Report outbox owns the current connection's identity, the key its
attempts carry and whether a credential switch holds them back, and pending reports,
each with its `r<n>` identity, shared immutable body, backoff and running attempt.
Its shared admission handle allocates identities and charges encoded bodies before
mailbox submission; the body owner releases the budget on its last reference.

## Entry points

- `Connection::spawn(Config)` starts the Connection owner and its Report
  outbox, with the `protocol::ports::SessionFactory` that creates each
  Session binding owner; `status()` gives its `ConnectionStatus`,
  while `status_snapshot()` reads the last published owner status without waiting,
  `sessions()` the entries of `GET /v1/sessions`, and `stop()` stops it,
  after which it stays `stopped`. The owner publishes that snapshot before
  answering stop, so final shutdown output cannot observe an earlier state
  after stop has completed. It routes each Session instruction as an
  `Instruction`: the instruction as read, whether the ledger recorded it and
  as a new operation, and the span its work runs in; a `session.prepare`, a
  `session.close` and a tool instruction (`protocol::ports::ToolCall`:
  `tool.execute`, `tool.stdin`, `tool.cancel` and `mcp.call`) go to their
  Session's owner; a `session.close` for a Session without one creates
  an owner without a record for that late close, which ends once its
  report is acknowledged or dropped.
- `Times` holds the owner's durations and limits, each a constant but for
  tests.
- `Outbox::spawn(OutboxConfig)` starts the Report outbox, which implements
  `protocol::ports::ReportSink`; the Connection owner tells it each
  connection's start and end, and it answers with `OutboxEvent`s.
  `OutboxTimes` holds its durations, each a constant but for tests, and its
  `state::clock::Clock` is the CLI's clock but for tests.
- `Connection::add_drive_sync` and `remove_drive_sync` keep each Session's
  Drive sync owner, which the Connection owner tells of every `connected`,
  resumed or not; `drive_mounted` and `drive_detached` keep the drive syncs
  that have each drive mounted, to which each `drive.changed` goes, without
  an ACK. A notice for a drive no drive sync has mounted is dropped.
  `Connection::drive_syncs` gives them all, for the upload before an idle
  exit. The Connection owner tells `Config::activity` of each `tool.execute`,
  `tool.stdin`, `tool.cancel` and `mcp.call` it reads, duplicates included.
- `Connection::drive_transfer()` gives the drive transfer client
  (`drive_transfer::HttpDriveTransfer`), which takes the held connection
  and its key from the Connection owner (`DriveLink`) and tells it a
  refusal under the connection's rules as `OutboxEvent::Refused`.

## The records of a lost connection

A connection that Engine had granted and that ends for any reason but a stop of
the App Server is told by these records. Renewals and a stream that is resumed
on its connection add none, and neither does a retry that is acknowledged in
time.

| Record | When | What it tells |
|---|---|---|
| `connection.lost` | the owner gives the connection up | why (`connection.end`), what its stream was doing (`connection.stream`), the last grant and the latest heartbeat after it |
| `connection.late_answer` | Engine's answer to a heartbeat of that connection is read afterwards | the heartbeat and `heartbeat.last_answer` |
| `connection.reconnect_started` | attempts 1, 2, 4, 8 and so on of the way back begin | `reconnect.scheduled_ms`, the wait the backoff or Engine set, and `reconnect.elapsed_ms`, the wait that passed |
| `connection.recovered` | the next connection's ready is acknowledged | the new `connection.id`, the ready's `message.id`, `connection.lost_id`, the attempts and the time since the loss |
| `connection.recovery_renewed` | the first heartbeat of that connection is acknowledged | its `heartbeat.seq` and `message.id`, which Entry stores as the connection's latest heartbeat |

How to read `connection.lost`:

- `connection.end` is `lease_expired` for the CLI's own deadline, `disconnect`
  for an event of Engine that ended the connection, `replaced` when Engine
  answered a resume with a new connection, `refused`, `stale_connection` or
  `connection_conflict` for the refusal of a request, and `staging_full` or
  `report_memory` for a limit of the CLI.
- The last grant is `message.id` with `lease.seq`, 0 for the ready.
  `lease.since_send_ms` counts from the first send of that message, from which
  the grant runs, whatever retry was acknowledged, and
  `lease.since_confirmed_ms` from the ACK's reading. `lease.overdue_ms` is how
  long after the CLI's own deadline the owner noticed it, and is absent when the
  connection ended before its deadline. A large value says that the owner came to
  the deadline late, not why: the machine was suspended, the process did not run,
  or the owner alone was held up in a process that ran.
- `heartbeat.challenges` counts the heartbeats of Engine after that grant. With
  0 there is no other `heartbeat.` field: none reached the owner.
- `heartbeat.sends` and `heartbeat.answers` count the tries to acknowledge the
  latest of them and how many ended. `heartbeat.last_answer` is how the last one
  ended: `refused` with the code in `heartbeat.refusal`, `invalid` (no ACK of
  this message), `acknowledged_expired` (an ACK whose grant had already passed),
  `server_error`, `redirect`, `unreadable`, `network` or `timeout`.
- More sends than answers, `network` and `timeout` leave open whether Engine
  received the heartbeat. The CLI cannot know; Entry's stored lease does. A
  `connection.late_answer` settles it when an answer came after all. That there
  is none says nothing: a process that did not run for longer than a try may
  take gives the try up on waking, with an answer unread in its socket.

The durations are read on the CLI's monotonic clock, which on Linux goes on
while the machine is suspended. A failure that lasts adds one record for each
doubling of its attempts. No record holds a credential, a header, a URL or
anything of an instruction.

## Where things are

| File | Holds |
|---|---|
| `src/owner.rs` | The Connection owner: its phases, timers, the answers to the events request, ready and heartbeats, `disconnect`, the order of an event's handling and the ledger's admission (`admit`), staging and routing, the admission of a `session.prepare` and its `failed` report, the registry of drive syncs and the forwarding of `drive.changed`, the record `protocol.foreign_connection`, and the test seam counters `connection.attempt`, `connection.checked`, `connection.granted`, `connection.answered`, `connection.final_acked` and `route.session` |
| `src/credential.rs` | A renewal's steps (`Renewal`): the fetch's body, the check of its answer, the replacement of `credentials/credentials.json`, and the records `credential.renewal_rejected` and `credential.renewal_not_saved`; the barrier `renewal.persisted` after the write is the owner's (`owner`) |
| `src/drive_transfer.rs` | The drive transfer client: requests, `total`, the no-progress deadline `STALL`, answer bounds, validation against the request, the class of each answer and its retry, content rebind results for capacity owners, list/commit rebind waits, a credential switch, and the record `drive_transfer.answer_rejected` |
| `src/sessions.rs` | The Session binding owners as the Connection owner reaches them (`Owners`), `RECORDS_MAX`, and its side of `protocol::ports::ConnectionPort` |
| `src/probe_slots.rs` | The probe slots, their waiting requests, `PROBES_MAX` and `PROBE_WAIT`, and the pressure point `tetral_probes`: its series and its rejection episodes |
| `src/task_pressure.rs` | The pressure point `tetral_tasks`: the started supervised tasks and unfinished admitted MCP calls, the staged `tool.execute` instructions and their waits, the `resource_exhausted` rejections, its series and its rejection episodes |
| `src/classify.rs` | The reading of an event's envelope and identities, and the content fingerprint |
| `src/protocol_error.rs` | The classes of protocol errors, their codes and texts, and their reports |
| `src/attempt.rs` | One attempt's query by its kind, the validity of `connected`, and the task that reads its stream; `ATTEMPT_TOTAL` |
| `src/ready.rs` | Ready with its startup phases and the kept `lost_changes` entries, the sender check, and the grant of an ACK |
| `src/lost_changes.rs` | `lost-changes.json` (`KeptLostChanges`): appending on `KeepLostChanges`, an entry of a `request_message_id` and drive already kept counting once, and answering whether the file was saved; adopting at the owner's start, before its first ready, every Session's abandonment marks that still hold the duty to report, then clearing that duty in their sync states once the file is saved; removing on a report's `FinalAcked` and on a ready's ACK, which each open drive sync hears; and the records `lost_changes.not_saved`, after which the list in memory still counts, and `lost_changes.unreadable`, a file unreadable at start, after which the list starts empty |
| `src/heartbeat.rs` | Which heartbeat events start a send and which ACKs may set the deadline |
| `src/lease.rs` | What is kept of a connection's last grant and of the heartbeats after it (`Lease`), of the way back from a loss (`Losses`), and the records `connection.lost`, `connection.late_answer`, `connection.reconnect_started`, `connection.recovered` and `connection.recovery_renewed` |
| `src/staging.rs` | The staging queue and `STAGING_MAX` |
| `src/ledger.rs` | The replay ledger, its limits and reserve, and when an entry goes |
| `src/backoff.rs` | The backoff of reconnects and of each message's retries |
| `src/http.rs` | `Transport`, a drive transfer attempt bounded by its progress (`Transport::drive`, `DriveBody`), the sorting of answers (`Answer`, `Failure`), `REQUEST_TOTAL`, a report's attempt bounded by its progress (`ReportRequest`, `Progress`), the client of report uploads (`Uploads`) with its counted connections (`Counted`, `Socket`), the one TLS configuration of the three clients, which verifies a server with the platform's verifier over the system's CA certificates and, where the system gives none, trusts no server at all, so that only an `http` address is reachable, the check that the system can verify an `https` address (`server_trust`), and the test seam counters `outbox.upload_checked` and `outbox.sent` |
| `src/outbox.rs` | The Report outbox: identities `r<n>`, admission, sending, retries, ACKs and refusals, connection ends, a credential switch and its key, the record `report.dropped`, and the test seam counters `outbox.answered` and `outbox.key_awaited` |
| `src/report_memory.rs` | Shared report body ownership and ordinary/reserved byte accounting |
| `src/report_deadline.rs` | A report attempt's total and `STALL_LIMIT` |
| `src/stream.rs` | The bounded reading of an event stream (`Events`), its shared limit (`EventLimit`), `EVENT_MAX_BYTES` and `TOOL_EVENT_MAX_BYTES` |
| `src/status.rs` | `ConnectionStatus`, the record `connection.state_changed` and the metrics `tetral_connection_state` and `tetral_reconnects_total` |
