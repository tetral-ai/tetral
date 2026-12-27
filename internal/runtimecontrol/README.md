# runtimecontrol

This package owns reusable durable Runtime control rules: Session arbitration,
binding and mutation fences, request and Tool closeout, context projections,
interrupt custody, input receipts and completion mail. Agent Controller's
`runtimeapi` calls these rules from the transactions of the Runtime's calls;
its `delivery` and `upkeep` call them from decisions, the storing of answers,
repair and release; the public entry calls them when it admits an input or a
change.
Ownership of a Session's running and idle status is under Session status below.

Every Session-scoped database helper receives the caller's transaction, so a
row's birth, a decision, a receipt and a context mutation keep the atomicity
of the transaction that owns them. Process configuration and connection
lifetimes remain with the processes. The package never calls a service's own
code or opens an independent transaction to hide a partial commit.

The process registry is the one exception. `RegisterProcess` and
`ReportProcess` take a client and own their short registry transactions;
promotion must never run under, or be composed into, a Session transaction.
Registration creates the incarnation's row, with its address and capacity, and
its `runtime_process_liveness` row (no report yet) together. `Process` carries
lifecycle facts only; report time lives in the liveness row. `ReportProcess`
locks the identity row and reads the database clock; when the incarnation is
current and its last report is older than the freshness limit at that time, it
then locks every bound Session's arbitration, and only then the incarnation
row and its liveness row. It decides with that one clock reading: an overdue
current incarnation is retired (`RetireProcessTx`) and the report is refused
stale with that retirement committed (`dbconnect.CommitThenRefuse`); otherwise
it records the report,
promotes a candidate whose registration order is above the identity's last
promoted order and retires the previous current one, committing all of it
together. A late report therefore never renews an incarnation. A missing
liveness row is an invariant error on registration retry and on report; no
row is created to repair it. Database registration order, never a caller's
clock, arbitrates incarnations: a shutdown candidate is abandoned and never
takes custody, a draining incarnation never returns to accepting, and a
superseded registration order never promotes.

`ProcessStandingTx` is the one decision of whether an incarnation may still
act: under the incarnation row's lock, by the database clock, it answers in
time, not writing (retired, not current or starting), or overdue. The
freshness limit it and the report, the renewal and the observer compare with
is `Authority.Freshness`, an `incharge.Limit`: its value is read only with
`Limit.Tx`, inside the deciding transaction, after the check that this
controller is still the one in charge. It retires
nothing, because its caller may already hold a Session: retiring there would
take the other bound Sessions after the incarnation row, and two writes on two
Sessions of one overdue incarnation deadlock.
The caller refuses with `RetireThenRefuse`: its transaction rolls back,
`RetireOverdueProcess` retires the incarnation in a transaction of its own,
and the refusal returns only after that commits, so whoever sees the refusal
sees the retirement and the whole hand-back. If that retirement fails, the
refusal still returns, with no effect of the refused work, and the
incarnation is left to Agent Controller's observer. `RequireCurrentProcessTx` refuses
anything but in time. `RetireProcessTx` hands back, in the retiring
transaction, every Session bound to the incarnation, read across Workspaces
through `public.tetral_runtime_process_bindings`; `OverdueProcesses` and
`RetireOverdueProcess` serve Agent Controller's observer.

The lock graph is:

- Session mutation, placement, release and repair: Session, binding, process
  row `FOR SHARE` through `LockProcessTx`, then a read of the liveness row, so
  a promotion or a report waits for those writers instead of interleaving with
  them.
- Report: identity row; when it will retire, every bound Session's
  arbitration in (`workspace_id`, `session_id`) order; then the incarnation
  row and liveness row `FOR UPDATE`.
- Retirement by the observer, by a promotion and by `RetireThenRefuse`:
  identity row, every bound Session's arbitration in (`workspace_id`,
  `session_id`) order, then the incarnation row.

Machine-bound tool calls (`tool_dispatch.go`, `tool_settlement.go`) keep two
records per call: the `session_runtime_tool_results` row (`machine_tool` or
`machine_control`) that holds the call's one settlement, and a
`session_tool_dispatches` record per downstream instruction. Admission
validates the input and policy with the protocol decoders but stores and
issues their canonical bytes, so unknown input members, exact integers and
string content reach the CLI unchanged and no encoding grows past the
measured size; metadata is measured with the longest identities it can carry.
Admission and each transition lock the computer row before rows and records,
which serialises them with computer removal and with each other; the writers
and their callers are listed under Machine-bound tool calls below. A tool report from the CLI is stored once under its message identity and
applied by `StoreToolReportTx` (`tool_reports.go`): it settles a pending call
at most once, a `running` report also starts the task's background task, and
a `terminal` one moves its record to `reported` and ends a running background
task with one `task_notification` for the calling thread. `TaskNotificationInboxTx`
writes that row in one of three states: `cancelled` for a thread that is
terminated or failed and for an archived or deleted Session, since no run will
read it; `parked` when a close of that thread or an ancestor is in progress or
done (under the Session's Runtime binding, or with no custody once that binding
is gone, until a resume queues it); and otherwise `queued`. A command that ends
before the call that started it has its result holds no session number; its
`queued` notification is not owed for delivery (`deliverystore.ReadOwedWorkTx`),
and the write of the call's result, which carries the command's end, cancels
it. When a
connection ends (`hubflow.EndConnection`),
`EndConnectionCallsTx` settles each call issued on it without a final report
as "computer offline, result unknown", ends the calls waiting for its
preparation, and ends each of its running background tasks as
`unknown_outcome` with the same one notification. A runtime termination's
terminal result for a tool use, written by Agent Controller or, when an interrupt, a
recovery or an agent message cannot be delivered, by Agent Controller under its
own role, closes its machine-bound call in the same
transaction (`CloseOutCallTx`, for the terminating thread and,
when the main thread terminates, each sibling): a pending call is cancelled as
a turn end cancels it, a running report the Runtime never committed gets its
task's one `tool.cancel`, a call that already settled gets the result its
record states, and the call is consumed by that result, so a later
preparation or report neither sends the command nor delivers it again. A
background command whose result the Runtime committed is not an orphan of the
termination and keeps running. Settling a call issues its
refs-only wake notice in the settling transaction through
[`resultnotify`](resultnotify), a leaf package that imports only the database
client, so every settling writer can import it.

Every tool result is written by `WriteToolResultTx` (`tool_result.go`) as one
stored part: `{type:"tool_result", modelToolCallId, output}` with `isError: true`
on an error. Its `output` is one text or a list of text and media parts, and the
bound of 512 KiB counts the text alone. A result a Runtime states is checked for
its shape and for internal text, and is never refused for its size:
`SettleToolResult` fits it to the bound as it will be stored
(`FitStatedResultText`). A text that is the output of the tool or of the
script is marked as such (`ResultItem.Stated`), and only such a text is ever
cut: a media part and a text Agent Controller writes, the `[image not found]`
that stands in place of a picture reference, the drive sync block and the
call list of a script, are kept whole and in their place, and so is the first
text of a script's result, which is its status, its wall time and the line
that opens its output and no output of the script
(`DeclaredScriptResult`). When the text of the whole result is over the
bound, the output is cut as one text, the first and last halves of what fits
kept around one `…<n> tokens truncated…` at a character boundary, and a
result within the bound is stored as stated. The Runtime's count of the images
it left out of a script's result is measured with the output, and it stays
whole as the end of the last half. A script's result that the
Runtime already cut to the call's budget comes with that cut as facts
(`ScriptOutputCut`: the text that holds the mark, the mark's offset in it,
the bytes it stands for and the length of the warning line that opens the
first text of the output); `SettleToolResult` refuses a cut whose mark or
whose warning is not where it is stated to be (`StatedCut.Marks`). The
warning is no output of the script either: the second cut keeps it whole and
counts none of its bytes, is made around the mark in the output alone, and
the one mark that stays counts every byte left out of the script's output by
both cuts, as a 64-bit number that stops at its largest value, so `<n>` is the bytes of the output missing between the kept head
and the kept tail divided by 4, rounded up. What fits is the bound less the
texts that are kept whole, the warning and the mark; a warning that does not
fit whole beside those texts and the mark is left out, and the mark alone
tells of the cut. The first cut may have kept nothing of the output before
its mark, after it, or at all, when the call's budget is smaller than a
character at that end: the mark then stands after whatever head is kept, in
the last text of the output when no text reaches past that head, and a
result with no byte of the output left is stored as its mark, so what the
first cut left out is told whenever the mark fits beside the texts kept
whole. The value a
script's own call returns to the script (`script.data`) is not cut. The result of a call whose
route is `script` (`execute`, `wait`) is a script's result with or without a
script state (`DeclaredScriptResult`): its text is the script's own and is
held to no check for internal text, and a picture reference that is no
identifier, or that holds a zero byte, which no stored text can hold, is
written as the text `[image not found]`, like one that names no stored
picture. A client's denial is bounded
where the API accepts it (`DenyMessageWithinBound`, 512 KiB of
`{"error": {"type": "tool_denied", "message": …}}` in stored JSON); the write of
a call whose row holds the client's decision `deny` writes the stored
`deny_message` as the result's text exactly, with no other check, so a denial
the API accepted is always written once. A machine call's result is rendered
from its settlement record by `RenderMachineResult` (`machine_result.go`) and
written by `SettleMachineCallResultTx`; the answer of every result write is the
stored part. The 64 KiB limit of a `drive_sync` outcome is a rule of the
message a machine sends: computer-hub applies it to the bytes the machine
wrote, and the readers of a stored copy (`RenderMachineResult`,
`DriveSyncNoticeTextTx`) read it with `protocol.DecodeDriveSyncOutcome`, which
checks the outcome's relations and no size, since a stored copy may spell the
same outcome in more bytes.

Tool closeout writes the scalar Tool relation of `session_events`: the
termination and shared terminal result writers set `tool_use_event_id` to the
Tool Use they answer and emit the public `tool_use_id` (or `mcp_tool_use_id`)
for the same event. It reads calls from `session_tool_calls`: orphan discovery
(`UnfinishedCallsTx`), result existence (a call's `result_event_id`) and the
checkpoint fence (`checkpointThreadsTx`) read a call's row within the Thread,
and a Tool Use's call ID is the row's `model_tool_call_id`. `ToolRelationInsertError`
maps a unique violation of a Tool event INSERT by constraint name: a reused
call ID is `AlreadyExists`, a global event ID collision is a non-disclosing
`AlreadyExists`, and a second result for one Tool Use is an internal invariant
error that rolls the whole transaction back without retry.

Completion mail and delivery admission
(`AppendDeclaredCompletionMailForSourceTx`, `AdmitAgentMailDeliveryTx`) pass
the envelope identity into the mailbox row's `mail_delivery_id`,
`mail_source_thread_id` and `mail_cause` columns; a completion's lineage comes
from the child's `session_threads` row (`parent_thread_id`,
`source_tool_use_event_id`). Envelope lookup, received-event lookup and
agent-mail finalization filter on those columns and never cast a mail payload
to JSONB, because mail text may hold U+0000. A completion's mail that one
delivery cannot hold, by its 2 MiB of text or by the size of its command once
encoded, is cut to its longest beginning that fits both, at a character
boundary, and ends with
`[The rest of this message was left out: it was too long to deliver.]` after
an empty line (`completionMailWithinItsBounds`), so a child's own end is
never refused for the length of its answer. The mail of a spawn or a send
over either bound is refused as before.

Assistant context of a model request is a parts-mode message: a small header
in `session_messages` and immutable `session_message_parts` rows.
`LockAssistantMessageHeaderTx` locks the header without reading content, and
`AppendAssistantMessagePartsTx` is the one append primitive for Agent Controller
declarations, ordinary and terminal Tool settlement and Agent Controller retirement
repair. Its caller has already validated the new delta by its own rules and
supplies each reasoning part's admitted charge; the primitive derives each
row's kind and call identity from the same part, rejects a repeated Tool
identity in the delta, checks cumulative reasoning against the caller's budget
when one is given, allocates the next contiguous indexes, writes the header
once (creating it with its final counters, or advancing the locked counters)
and inserts every new part with one statement. It never reads, re-encodes or
updates an existing part, and it never commits. Both writers of parts,
`AppendAssistantMessagePartsTx` and `InsertHistoryEntryTx`, and
`InputContentJSON`, the form of every mailbox row's `content_json`, encode with
`StoredJSON`: the `JSON.stringify` form that `RuntimeJSONBytes` measures, with
no HTML escaping and the Go encoder's escapes of `<`, `>`, `&`, U+2028 and
U+2029 restored in raw items, so the stored bytes of a part are the bytes its
bound measured. `StoredMessageContentSQL` and
`StoredMessagePartsJoinSQL` are the read side: a selected parts-mode message's
rows are joined in index order only when they are exactly `0..next-1`, and
`StoredMessageContentJSON` turns any other shape into the durable-context
`FailedPrecondition`. `DecodeStoredRuntimeContextParts` validates the assembled
document and returns each part at its stored bytes, never re-encoded.
`MessagesCommandJSON` is the `messages_json` that Agent Controller sends for a
message row: the stored items turned into user message drafts.
`MessageCommandShape` measures the encoded `AcceptInputRequest` of a message
row from the lengths of its fields, and `MessageRowEnds` cuts the messages of
one client request with it: it starts a new row at every multiple of the given
item count from the first message, and inside each such window before a
message that would bring the row's command, measured by
`WidestUnboundMessageCommand` with the binding's fields and the runtime input
ID at the widest the Runtime accepts, above `RuntimeCommandDeliveryBytes`. A message
whose own command cannot fit stands alone. `CountRowEnds` is the cut by count
alone, and each of its boundaries is a boundary of `MessageRowEnds`.
Settlement and termination write feed events through
`internal/sessioneventwrite`.

Moved literal SQL and payload values are conserved from the accepted extraction
base; owner tests and PostgreSQL compositions supply the behavioral evidence.
Shared pure vector tests cover deterministic delivery identities.
`message_parts_test.go` runs the append primitive under the real Agent Controller and
Agent Controller roles and proves parts are insert-only, workspace-isolated and bound
to their message's scope and parts mode.

## Stored rows and their writers

Each transition of these tables has one writer here. Services call the writer
inside their own transaction and keep their own refusals; the writer reports
whether its fenced statement matched a row. `session_events` rows are written
by `internal/sessioneventwrite`.

| Table | Transition | Writer | Callers |
|---|---|---|---|
| `session_threads` | child created `idle` | `InsertChildThreadTx` | Agent Controller |
| `session_threads` | `idle`/`rescheduling` → `running` with a run, never on an archived thread or in an archived Session (`ErrThreadArchived`, a superseded scope) | `OpenThreadRunTx` | Agent Controller |
| `session_threads` | run → `idle` with a stop reason | `WriteThreadIdleTx`, `WriteThreadIdleRowTx` | Agent Controller |
| `session_threads` | `running` → `rescheduling`, attempt counted | `CountRetryAttemptTx` | Agent Controller |
| `session_threads` | `rescheduling` → `running` | `ResumeRescheduledThreadTx` | runtimecontrol |
| `session_threads` | turn error stored or cleared | `StoreTurnErrorTx`, `ClearTurnErrorTx` | Agent Controller |
| `session_threads` | a failed background summary counted; the count set to 0 by a swap | `CountBackgroundSummaryFailureTx`, `ResetBackgroundSummaryFailuresTx` | Agent Controller |
| `session_threads` | run marked interrupted | `InterruptThreadRunTx` | runtimecontrol |
| `session_threads` | child → `closed_for_runtime` | `CloseChildThreadTx` | Agent Controller |
| `session_threads` | `closed_for_runtime` → `idle` | `ReopenClosedChildThreadTx` | Agent Controller |
| `session_threads` | reviewer trunk demoted | `DemoteApprovalReviewerTrunkTx` | Agent Controller |
| `session_threads` | → `terminated` | termination writers in `termination.go` | runtimecontrol |
| `session_threads` | thread inserted | `InsertSessionThreadTx` | API (`internal/session`) |
| `session_threads` | unarchived → archived | `ArchiveThreadTx` | API (`internal/session`) |
| `session_messages`, `session_message_parts` | history entry inserted | `InsertHistoryEntryTx` | Agent Controller |
| `session_messages`, `session_message_parts` | assistant parts appended | `AppendAssistantMessagePartsTx` | Agent Controller |
| `session_model_requests` | request started | `StartModelRequestTx` | Agent Controller |
| `session_threads` | `background_summary_binding_id` set or cleared | `StartModelRequestTx`, `BackgroundSummaryEndedTx` | Agent Controller |
| `session_model_requests` | request ended | `EndModelRequestTx` | Agent Controller |
| `session_model_requests` | an ended background summary request written with both of its spans, at the times the Runtime measured | `RecordEndedModelRequestTx` | Agent Controller |
| `session_model_requests` | a background request's failure marked as counted, once | `MarkModelRequestFailureCountedTx` | Agent Controller |
| `session_tool_calls` | call inserted `pending` or `resolving` | `InsertToolCallTx` | Agent Controller |
| `session_tool_calls` | `pending` → `resolving` by a confirmation | `ResolvePendingToolConfirmationTx` | API (`internal/sessionevent`) |
| `session_tool_calls` | a custom tool call `pending` → `resolving` by the client's answer | `AcceptCustomToolResultTx` | API (`internal/sessionevent`) |
| `session_tool_calls` | a custom tool call `resolving` → `resolved` with the client's answer, at the commit of the answer or at its script's closeout | `ResolveCustomToolCallTx` | runtimecontrol (`CommitInputTx`, `closeCustomToolCallTx`) |
| `session_tool_calls` | a custom tool call `pending` → `cancelled`, with no result, at its script's closeout | `closeCustomToolCallTx` | runtimecontrol |
| `session_tool_calls` | `resolving`/`cancelled` → `resolved` | `ResolveSettledToolRouteTx` | Agent Controller |
| `session_tool_calls` | `pending`/`resolving` → `resolved`/`cancelled` with a result | `CloseOutCallTx` | Agent Controller |
| `session_runtime_inbox` | client input inserted `queued` | `InsertAcceptedClientInputTx` | API (`internal/sessionevent`) |
| `session_runtime_inbox` | review input inserted `accepted` | `InsertApprovalReviewInputTx` | Agent Controller |
| `session_runtime_inbox` | child control input inserted | `InsertChildControlInputTx` | Agent Controller |
| `session_runtime_inbox` | non-starting input inserted | `AppendNonStartingInputTx` | computer |
| `session_runtime_inbox` | mail custody inserted | `BirthAgentMailCustodyTx` | Agent Controller |
| `session_runtime_inbox` | task notification inserted | `TaskNotificationInboxTx` | runtimecontrol |
| `session_runtime_inbox` | input taken by a run | `OpenThreadRunTx` | Agent Controller |
| `session_runtime_inbox` | the inputs a summary request's start counted, taken by the thread's open run when that request ends the turn | `ClaimCountedInputsTx` | Agent Controller |
| `session_runtime_inbox` | `queued`/`delivering`/`accepted` → `committed`, named by the given run when the row names none | `CommitInputRowTx`, called by `CommitInputTx` with the thread's open run after the input's entries (a task notification's entry by `claimedTaskNotificationEntryTx`), by `CommitInterruptTx` with none, and by Agent Controller for a task notification whose entry is already written; for the rows that a run took, `CommitClaimedInputsTx` calls `CommitInputTx` at the commit of an interrupt or at the closing write of a failed turn | Agent Controller |
| `session_events`, `session_messages`, `session_background_tasks` | a task notification's `runtime_notification` event and entry, whose text is the rendered end of the command (`RenderCommandEnd`), and the task's `terminal_event_id` | `claimedTaskNotificationEntryTx` | Agent Controller |
| `session_runtime_inbox` | task notification that no run took → `parked` and back to `queued` | `ParkTaskNotificationInboxTx`, `RequeueParkedTaskNotificationTx` | Agent Controller |
| `session_runtime_inbox` | `accepted` → `cancelled` below an interrupt | `CancelInterruptedAcceptedInputsTx` | runtimecontrol |
| `session_runtime_inbox` | closed child's input → `cancelled` | `CancelClosedChildInputTx` | Agent Controller |
| `session_runtime_inbox` | review inputs → `cancelled` | `CancelAcceptedApprovalReviewInputsTx` | Agent Controller |
| `session_runtime_inbox` | review text stored | `StoreApprovalReviewContentTx` | Agent Controller |
| `session_runtime_inbox` | drive sync moved to the main thread | `MoveDriveSyncToMainThreadTx` | Agent Controller |
| `session_runtime_inbox` | `delivering`/`accepted` under a lost or released binding → `queued` with no binding, keeping `run_id`, clearing the refused mark and the call's identity | `handBackRuntimeInputsTx`, through `HandBackRuntimeInputsTx` (retirement, idle release) and `HandBackQuiescedRuntimeInputsTx` (a Runtime's release) | Agent Controller |
| `session_runtime_inbox` | `queued` → `delivering` under a binding; `delivering` under the same binding stays | `ClaimInputDeliveryTx` | Agent Controller |
| `session_runtime_inbox` | computer change `queued`/`delivering` → `accepted` with no binding when the Session has none | `AcceptUnboundComputerChangeTx` | Agent Controller |
| `session_runtime_inbox` | `delivering`/`accepted` → `accepted` under its binding; a `committed` row under it stays | `AcceptDeliveredInputTx` | Agent Controller |
| `session_runtime_inbox` | `delivering` → kind `rejection` with its reason | `RejectDeliveringInputTx` | Agent Controller |
| `session_runtime_inbox` | `queued`/`delivering`/`accepted` that no run took → `dead_lettered`, with a rejection reason when one is given: when the tries are used up; and for a task notification with an invalid stored result that no run took, delivered under the caller's binding (Agent Controller, reason `task_notification_result_invalid`) | `DeadLetterInputTx` | Agent Controller |
| `session_runtime_inbox` | `queued`/`delivering`/`accepted` → `cancelled` for an interrupt that is no longer its thread's barrier and has no closeout left to send | `CancelActiveInputTx` | Agent Controller (`delivery`) |
| `session_runtime_inbox` | `queued`/`delivering` → `queued` with no binding, the try given back, when the Runtime answers that an interrupt of the thread came first | `DeferInputDeliveryTx` | Agent Controller (`delivery`) |
| `session_runtime_inbox` | marked refused for good under the present binding | `MarkInputRefusedForGoodTx` | Agent Controller (`delivery`) |
| `session_runtime_inbox` | the `queued` and `delivering` messages below an interrupt → `cancelled`, their source events stamped processed, when the interrupt is decided | `CancelInterruptFencedMessagesTx` | Agent Controller (`delivery`) |
| `session_runtime_inbox` | `queued`/`delivering`/`accepted`/`parked` → `cancelled` at the Session's deletion or archive, and a thread's at that thread's archive; a recovery set on those threads is cleared | `VoidSessionInputsTx`, `VoidThreadInputsTx` | API (`internal/session`) |
| `session_runtime_inbox` | at a termination, the thread's (or, Session-wide, every thread's) `delivering`/`accepted` rows, its `queued`/`parked` task notifications and, when the termination includes them, its other `queued`/`parked` rows → `cancelled`, keeping `run_id` and writing no entry or event, so a task notification that a run took goes `accepted` → `cancelled` | `cancelRuntimeTerminationInputsTx`, in `SettleRuntimeTerminationTx` | Agent Controller |
| `session_runtime_tool_results` | tool admitted | `AdmitToolCallTx`, `AdmitToolControlTx` | Agent Controller |
| `session_runtime_tool_results` | tool settled; consumed, with its record cleared, by the result write | `SettleToolCallTx`, `WriteToolResultTx` | runtimecontrol |
| `session_runtime_tool_results` | MCP claim inserted (`in_flight`, `result_json` `{}`), renewed, stored, relinquished | `InsertMCPToolResultClaimTx`, `RenewMCPToolResultClaimTx`, `StoreMCPToolResultTx`, `RelinquishMCPToolResultClaimTx` | Agent Controller |
| `session_runtime_tool_results` | an MCP row → `consumed` by the call's result write, keeping a `stored` result and ending an `in_flight` claim with no result (`result_json` stays `{}`), so that a later commit or claim answers `stale`; `MCPToolResultHeld` tells a row with a result, which `ReadMCPToolResultTx` reads without a lock | `SealMCPToolResultTx`, in `SettleToolResult` and the script's closeout (`closeRemoteMCPCallTx`) | Agent Controller |
| `session_thread_context_prefixes` | prefix inserted and consumed | `InsertThreadContextPrefixTx`, `ConsumeThreadContextPrefixTx` | Agent Controller |
| `session_runtime_operations` | operation receipt inserted | `InsertOperationTx` | Agent Controller |
| `session_scripts` | inserted `running` with the declaration of an allowed `execute` | `InsertScriptTx` | Agent Controller |
| `session_scripts` | a call's Tool Use appended to `call_event_ids` with the call's declaration; `cell_id` set by the first result that leaves the script running | `AppendScriptCallTx`, `SetScriptCellTx` | Agent Controller |
| `session_scripts` | `running` → `ended` or `lost`, with its notice | `CloseScriptTx`, `CloseThreadScriptsTx`, `CloseLostThreadScriptsTx` | Agent Controller, runtimecontrol (see Scripts below) |
| `session_scripts` | notice taken | `TakeScriptNoticeTx` | Agent Controller |

A `committed` row is terminal: no writer above moves it. No writer above
parks or dead-letters a row that a run took (`run_id` set); such a row is its
run's, and it ends when its run commits it, when an interrupt's commit or a
failed turn's closing write commits it for the run, or when a termination
cancels it (`cancelRuntimeTerminationInputsTx`).

A row goes back to `queued` with no binding through one statement,
`requeueInputUnboundTx`; it leaves `run_id` as it is. Its callers keep their
own source statuses, fences and transactions, and state what happens to the
count of tries: `handBackRuntimeInputsTx` moves `delivering`/`accepted` rows
under the lost or released binding, and `DeferInputDeliveryTx` a
`queued`/`delivering` row of the given kind.

## Session status (`session_status.go`)

This package is the one writer of `session_runtime_status.status` and of the
Session's `session.status_running` and `session.status_idle`; the main thread's
own status events carry its thread and stay off the primary stream.
`TestSessionStatusHasOneWriter` in `integration/static` enforces it. A Session
is running while at least one of its threads, of any role, is running or
rescheduling, and idle when none is; a thread idle with `requires_action` counts
as idle. A terminated Session's status never changes.

| From | To | Writer |
| --- | --- | --- |
| none | `idle` or `running` | Session creation's first row (`CreateSession` in `internal/session`) |
| `idle` | `running` | `RefreshSessionStatusTx`, writing `session.status_running` |
| `running` | `idle` | `RefreshSessionStatusTx`, writing `session.status_idle` and arming `cleanup_after` |
| any | `idle` | `appendRuntimeTerminatedStatusTx` when the main thread terminates the Session |
| `idle` | `idle` | `WriteFurtherSessionIdleTx`, when an interrupt's commit ends a wait for the client: one further `session.status_idle`, so the latest idle names no call that no longer waits; the archive writes its own further idle (see "Archive") |

`RefreshSessionStatusTx` runs after its caller changed a thread's status, under
the Session's runtime mutation lock. Its callers are Agent Controller (`WriteEvent` of a
running event, `FinishIdle`, a request's reschedule in `WriteRequestEnd`, a
child's close), Agent Controller (the retirement settlement, a failed delivery, the
recovery that sets a thread running again, an MCP discovery input) and this
package (a child's termination). A change here also changes
`internal/session`'s idle check of the operations allowed only while the
Session is idle.

## Interrupt custody (`interrupt.go`)

An interrupt's custody is a barrier of its own thread. A writer across the
Session's threads joins the Session's lock before it reads the barriers of
every thread. An empty thread list means every thread of the Session. A
thread with more than one active interrupt has as its barrier the one first in
`accept_order`.

An interrupt bars the commit of other inputs of its thread while its mailbox
row is `queued`, `delivering` or `accepted`, and its barrier ends at its
commit.

The interrupt's commit cancels the thread's `accepted` messages, rejections
and tool confirmations that sit below the interrupt in `accept_order` and that
no run took (`CancelInterruptedAcceptedInputsTx`). The `queued` and
`delivering` ones are cancelled by `CancelInterruptFencedMessagesTx` when
`delivery` decides the interrupt, before any delivery or commit of it.

The writes of a run take the thread row with `LockThreadMutationRowTx`, which
reads no barrier: an event, a call's result, a request end, an idle, a
termination, and Agent Controller's child, reviewer and machine-call writes (a spawn, a
mail, a close, a resume, a reviewer's input and a machine call's admission) are
committed while an interrupt of the thread or of their target is accepted and
not committed, since the Runtime that holds the thread asks for that commit
itself. The start of a model request is the exception:
`RequireModelRequestStartAllowedTx` refuses it with `FailedPrecondition` while
an interrupt of the thread is sent to the Runtime (`delivering` or `accepted`)
and not committed, and a `queued` interrupt refuses no start.
`LockThreadMutationTx` reads the barrier, and the commit of inputs and
of a task notification's result answers it `barrier_stale`. An interrupt's
closeout passes the barrier inside one transaction by its context authority,
minted only for the interrupt the row names or at the last opportunity of its
tries.

After the interrupt's commit, the commit of another input of the thread and
the start of a model request are no longer refused. An input that the
interrupt's commit cancelled stays `cancelled`, and its commit is refused as
not deliverable. While an interrupt of a thread is owed, `delivery` sends no
later input of that thread, so an input after the interrupt in the mailbox is
delivered after the interrupt is settled and is committed once.

## Idle cleanup (`idle_cleanup.go`)

`EnsureIdleCleanupScheduledTx` restores a missing cleanup timer after terminal
input settlement without changing the Session's status. `delivery`'s storing
of an answer and `runtimeapi`'s interrupt input commit call it; it keeps
the current idle event and binding as the fence. When no status event was ever
published, it writes the first idle only after every cleanup guard holds, and
keeps the original `idle_since`. Delivered agent mail may stay `accepted` once
its `committed_at` records that a run consumed it; it does not hold the timer.
A `parked` row holds no timer: nothing delivers it while its thread stays
closed. The due time is the transaction's time plus the Session idle time,
which every writer of `cleanup_after` takes from its caller
(`SessionIdleCleanupFromEnv` in `session_idle.go` parses it for Agent
Controller). `RefreshSessionStatusTx` refuses a running-to-idle change without one:
the API's archive, which never makes a running Session idle, passes none.

## Unfinished work (`session_unfinished.go`)

`SessionHasUnfinishedWorkTx` is the one reading of whether anything of a Session
can still lead to a model request without a new message: a thread that runs, is
rescheduled, has a run or a recovery or waits for an action; an input `queued`,
`delivering` or `accepted` of a kind that starts a run; a command `running`,
since its end starts one; and a summary the Session's current Runtime asks for
in the background. Threads that ended, and closed sub-agents with those below
them, count for none of it. A change of credentials reads it. It is one
statement, so all of it is read from one snapshot, and the start of a run writes
the Session's row, which that change holds: of the two, one waits and sees the
other.

A background summary leaves no row until it has ended, so the Runtime says at
the start of each request of a turn that one starts beside it, that none is open,
or nothing while the one it told of runs on
(`WriteEventRequest.background_summary_open`), and
`session_threads.background_summary_binding_id` keeps the binding that said so.
It is cleared by the stored summary, by the record of its last failed try, by a
`VoidSummary` for `unfinished` when its thread leaves the Runtime's memory, and
by the thread's next load. A lost Runtime needs no clearing: its binding is no
longer the Session's.

## Archive (`archive.go`)

The API's archive refuses for nothing here: a Session that shows `idle` is
archived whatever it holds inside. It calls three functions in its
transaction. `VoidSessionInputsTx` (`input_delivery.go`) voids what has not
started: every mailbox row `queued`, `delivering`, `accepted` or `parked`
becomes `cancelled`, and each thread's recovery is cleared. A thread's archive
calls `VoidThreadInputsTx` for that thread and
`CloseOutArchivedThreadApprovalsTx` for its waiting approvals.
`SessionOwesInputTx` is the one reading of whether a Session owes an input:
a mailbox row `queued`, `delivering` or `accepted` of a kind that starts a run,
but for delivered agent mail whose `committed_at` records that a run consumed
it, or a thread with a recovery set (`session_threads.recovery_id`); the idle
release reads it.
`MakeSessionCleanupDueTx` sets `cleanup_after` to the archive time for a
Session with a binding and sets nothing for one without.
`CloseOutArchivedApprovalsTx` closes out, with the cause `archive`, each direct
call that a thread's `requires_action` names and that waits for the client's
approval or holds an answer no run has started on (`pending` or `resolving`,
`ask`, no result): an unanswered or allowed call gets the no-effect result, a
denied call the client's denial text. Before those calls, each script still
running in such a thread is closed out with the cause `lost`
(`CloseThreadScriptsTx`), as at a termination: its custom tool call that
waits for the client becomes `cancelled`, an answer accepted and not yet
consumed stays its one result, and its calls that wait for the client's
approval are closed with it. The archive is refused once the answer's
run has started, since the Session is then `running`. It writes each such
thread's idle anew and
then one further `session.status_idle`; a repeated archive closes nothing and
writes none. A call of another kind is not closed out. Both new idles name a
call only while its row is `pending` with no result, in the stored order, the
Session's the main thread's first and then each sub-agent thread's in creation
order; a thread idle with `requires_action` of which nothing still waits adds
nothing to it. With nothing left to name, the Session's idle carries the main
thread's stored stop reason, or `end_turn` when that is `requires_action`. The
stored rows of a thread whose continuation is due are left to the release.

## Release (`release.go`)

`WriteReleaseThreadStepsTx` is the thread's own step of a release, written in
the transaction that clears the binding. A thread idle with `requires_action`
whose named calls all ended can no longer go on once its Session leaves the
Runtime. With a stored turn error, it gets that `session.error` and its idle with
the stored stop reason (`closing_due`). Without one (`continuation_due`), it
gets the `session.error` `unknown_error` with the message `internal error`,
the cause `released_before_continuation` in the operator's record, and its
idle with `retries_exhausted`. A thread that still waits for the client keeps
waiting. The idle release calls it for an idle or archived Session, and the
retirement repair calls it for an archived one. The deletion's cleanup does not, since nothing follows
`session.deleted`.

`closeOutReviewerThreadsTx` (`loss_repair.go`) is the reviewer threads' step
of a release that Agent Controller decides alone, written in the same
transaction before the binding is cleared: for each `approval_reviewer` thread
of the Session it cancels the review input of that binding that is accepted
or delivering, ends each open request as `runtime_lost` and closes out each
call that has no result, as the loss repair does for one reviewer thread, so
a Session whose binding is gone holds nothing of a review that only its
Runtime could have settled. A thread with nothing left gets no write, so a
repeated release writes none. The idle release calls it for an idle or
archived Session, and the retirement repair calls it for an archived one,
whose threads it does not repair one by one. A Runtime's own release
(`ReleaseBindingTx`) does not: it is refused as
`RUNTIME_NOT_CHECKPOINTED` while any thread holds such work, and the Runtime
settles it first. A custom tool call that its script's closeout left
`cancelled` with no result is ended, not such work, and so is a model's
`wait` on a cell that no running script holds: nothing runs for it, and the
next Runtime answers it that no script with that cell is running, or the
interrupt that ends the turn cancels it.

## Reschedule budgets (`reschedule_budget.go`)

`RescheduleBudgetsFromEnv` reads `TETRAL_PROVIDER_RESCHEDULE_BUDGET` (default
3) and `TETRAL_COMPACTION_RESCHEDULE_BUDGET` (default 2) for Agent
Controller. The first is the budget of one reply: `EndModelRequestTx` sets
`provider_attempts` to 0 when it completes a request that is no summary. The
second counts every summary of a turn. Both counters are also 0 once the turn
ends. A budget is an
integer from 0 to 10; an empty value takes the default, and any other value is
a configuration error that stops the service.

## Inputs that never start a run (`non_starting_input.go`)

`AppendNonStartingInputTx` is the one writer of a new mailbox row of a kind
that never starts a run (`runtimeinput.IsNonStarting`): queued, unbound,
without events; the row itself is the owed work. Its callers are
`internal/computer.WriteMachineMessageTx` (api) and `StoreDriveSyncReportTx`
(computer-hub). A `machine_message` row may be accepted with no binding.
`HandBackQuiescedRuntimeInputsTx` (a Runtime's release) leaves an accepted row
as it is and returns a delivering one to `queued`; `HandBackRuntimeInputsTx`
(retirement, idle release) hands back accepted and delivering rows alike.

## Drive sync reports (`drive_sync_reports.go`)

`StoreDriveSyncReportTx`, called by computer-hub's `POST /v1/client/drive-sync`,
is the one writer of `session_drive_sync_reports`; it delivers each report as
one `drive_sync` input of the thread `DriveSyncThreadTx` chooses.
`MoveDriveSyncToMainThreadTx` moves a thread's live `drive_sync` inputs to the
main thread when the thread's inputs leave it: at Agent Controller's child close and at a
child's termination (`cancelRuntimeTerminationInputsTx`, for Agent Controller's
Runtime-declared terminal failure and Agent Controller's exhausted interrupt fence
and delivery exhaustion). `DriveSyncPayloadTx` is Agent Controller's reader of the
delivered payload.

## Machine-bound tool calls (`tool_dispatch.go`, `tool_settlement.go`, `tool_reports.go`)

A call of `exec_command`, `edit` or `view_image` has a
`session_runtime_tool_results` row of tool kind `machine_tool`, a `write_stdin`
one of `machine_control`. The row is `pending` until settled, then
`terminal_unconsumed` with its settlement record, then `consumed` once a result
event of the call commits. Each downstream instruction of a call has a
`session_tool_dispatches` record (`tool.execute`, `tool.stdin` or
`tool.cancel`), issued under its `message_id` once it is ready.

| Transition | Writer |
| --- | --- |
| row `pending` to `terminal_unconsumed` | `SettleToolCallTx`, inside every writer below that settles; it issues the call's result notice in the same transaction |
| execute, stdin or cancel `ready` to `reported`; a report stored; a background task started or ended with its `task_notification` | `StoreToolReportTx`: computer-hub `POST /v1/client/tool-status` |
| row `terminal_unconsumed` to `consumed`, its record cleared | `WriteToolResultTx`, under `SettleMachineCallResultTx`: Agent Controller `SettleMachineCallResult`, and `CloseOutCallTx` at an interrupt's commit, a termination and an archive |
| none to execute `waiting_instance`, `waiting_preparation` or `ready`, or the row settled at once | `AdmitToolCallTx`: Agent Controller `AdmitToolCall` |
| execute `waiting_instance` to `waiting_preparation` | `AwaitPreparationTx`: `internal/computer.FulfilRequests` (computer-hub ready) |
| execute `waiting_preparation` to `ready`, or ended when the CLI lacks the capability | `ReleasePreparedTx`: `internal/computer.StoreReport` of a prepared report |
| execute `waiting_preparation` to ended | `EndPreparationWaitersTx`: `internal/computer.StoreReport` of a failed report |
| execute `waiting_instance` to ended | `EndRequestWaitersTx`: `internal/computer.Fail` and `Expire` |
| execute, stdin or cancel `ready` to ended with the call settled "computer offline, result unknown"; `waiting_preparation` to ended; a running background task to `unknown_outcome` with its `task_notification` | `EndConnectionCallsTx`: `hubflow.EndConnection`, under the locks of the Sessions `ConnectionCallSessionsTx` returns |
| execute `waiting_*` to ended | `CancelToolCallTx`: Agent Controller `CancelToolCall` (turn end), interrupt closeout and termination |
| none to stdin `ready`, or the `write_stdin` settled at once from the stored result of a command that has ended | `AdmitToolControlTx`: Agent Controller `AdmitToolControl` |
| none to cancel `ready`, or ended when its route is gone | `CancelToolCallTx`, also for a stored running report whose call has no result at Agent Controller's interrupt closeout and termination; at most one per task |

An execute record is released to `ready` only when the connection's accepted
ready provides the call (`capabilityGap` in `tool_dispatch.go`); otherwise the
call settles not executed with one of: "The computer's CLI does not provide
this tool." (no capabilities, or the tool missing); "The computer's CLI runs
in container mode and does not provide this computer's sandbox." (a CLI whose
`tool_execution.isolation` is `container_permissive`, on a computer of a
sandboxed instance); "The computer's CLI cannot enforce this call's sandbox
policy." (a policy version or network mode the CLI does not list, or, on a
container CLI, any policy but the open one).

Every writer that moves or issues a record locks the computer row first
(`FOR NO KEY UPDATE`), then the row and the record: in Agent Controller after its thread,
route and Session locks; in a termination, which Agent Controller writes,
after its Session and thread locks; in computer-hub after its connection locks;
and at a connection's end after the connection and Session locks. Connection
reads under that lock take no lock (`instance.ReadOnlineConnection`,
`instance.ReadLiveConnection`).

Two seams lead to `internal/computer`, which imports this package. Admission
reaches a computer's request and preparation writers through `ComputerRouting`,
and Agent Controller passes `internal/computer.AdmissionRouting`. `StoreToolReportTx`
returns the Session errors a report names in its `StoredReport`, and
computer-hub writes them through `internal/computer.WriteSessionErrors` in the
same transaction.

A report answers the record `ReportedDispatchTx` finds without a lock: the
`request_message_id` issued on the report's connection, `ready` or `reported`,
of its Session, binding, tool use and task, a `tool.execute` for an execution
report and a `tool.stdin` or `tool.cancel` for a control reply; any other
report is `unknown_instruction`. computer-hub holds the report's connection
`FOR UPDATE` and finds its `message_id` in no replay record before
`StoreToolReportTx` stores it; that writer then locks the computer row, the
call's row and the record, and applies these rules at the database clock:

- A `running` or `terminal` report settles a pending call with its result
  (`{"settlement":"report"}`); a `running` one that settles it starts the
  task's background task. A `terminal` report moves the record to `reported`
  and ends a running background task, `completed` for a success and `failed`
  otherwise, with its notification. A `running` report after the call settled,
  and any report after the record was reported, changes nothing more.
- A `rejected` report moves the record to `reported` and settles a pending call
  `{"settlement":"rejected"}`. Engine logs the rejection as
  `tool.report_rejected` except for `binding_unavailable`, which reaches only
  the model, and `sandbox_unavailable`, whose first rejection for a Session on
  a connection is a Session error, as is each drive a report lists as
  unmounted. Report bodies are decoded in Go, never cast in SQL, since report
  text may hold U+0000.
- A control reply moves its record to `reported`; a reply to a `tool.stdin`
  settles its pending `write_stdin` `{"settlement":"reply"}`. A reply to a
  `tool.cancel` reaches no call.
- A command that has ended with a stored result (`completed` or `failed`)
  answers its `write_stdin` from that result (`endedCommandReplyTx`), since the
  CLI may drop the command's output once its terminal report and the replies
  that wait are acknowledged. The result is read twice: when the control is
  admitted, under the lock that a terminal report also takes, and then the
  machine is sent nothing, also when its connection has ended; and when the CLI
  answers a sent `tool.stdin` with `result_unavailable`, because the command
  ended in between. A read gets the result. Input gets it with the error
  `stdin_closed`, which says the input was not delivered, beside the error the
  command itself ended with, if any. Any other reply of the CLI stands, also
  when it comes after the terminal report: the command may have taken the
  input. The command's notification is kept: it retires the number the model
  knows the command by.

A stored report records its spans in the trace of the call's trace context
(`RecordToolSpans`). A terminal report with metrics gives the CLI's span
`execute_tool <tool>`, which ends when the report was received and lasts
`wall_time_ms`, with the children `queued`, `drive_wait`, `run` and `sync` laid
end to end from its start in that order and of those lengths; a report that
settled its call gives `tool.settle` over the settlement. No CLI clock is read:
the CLI reports durations only.

### A local MCP call (`local_mcp_call.go`)

A script's call of a tool of a `local` MCP server is a machine-bound call of
tool kind `machine_mcp` (row `tool_name` `mcp`) with one `mcp.call` record,
whose payload is `{session_id, binding_id, tool_use_event_id, task_id, server,
tool, arguments}`. `AdmitToolCallTx` takes it for the tool `mcp` with the input
`{server, tool, arguments}` exactly, no sandbox policy and no limits; the
arguments are kept as given, compacted. Before any row it answers `too_large`
with the limit `arguments` (65,536) when the compact arguments are longer, then
`instruction` (131,072) when the complete `mcp.call` with the longest
connection ID, binding ID and trace context is longer, then `metadata`
(65,536) when the instruction without its arguments is. The last two cannot
both pass at exactly 131,072 bytes: an instruction of that size has 65,538
bytes of metadata. It then refuses as `INVALID_ARGUMENT`, before any row, a
call that is not the one its `agent.mcp_tool_use` declared: the server and the
tool must be the declared ones, the computer must be the declared input's
`computer_id`, and the arguments must be the rest of that input, compared
canonically. The admission reads no tool list and routes the record as an
execute record is routed: a persistent computer that is offline settles
"computer offline", an offline ephemeral one is requested.

Each release, at once or after a preparation (`ReleasePreparedTx`), reads the
connection's accepted ready and the `instance_mcp_tool_lists` row of the
connection's instance for `server`: unless the ready declared
`capabilities.local_mcp` and the row lists `tool` by name, the record ends and
the call settles not executed with the code `local_mcp_unavailable` and the
message `tool not available on <computer_id>`. A released record takes one
execution report: a `terminal` report or a `rejected` one finds it only while
it is `ready`, so a second terminal report is `unknown_instruction`; a repeat
of the first is answered from the replay ledger. The end of its connection
settles it "computer offline, result unknown", as for an execute record, and
nothing is sent again. `CancelToolCallTx` treats it as an execute record.

`SettleMachineCallResultTx` renders the settlement (`renderLocalMCPResult`)
into one `agent.mcp_tool_result` and the script's outcome:

| Settlement | The script's call |
| --- | --- |
| a `success` report | returns the stored `CallToolResult`, rendered by `RenderMCPResult`; `is_error` is its `isError` |
| not executed `local_mcp_unavailable`; rejected `mcp_server_unavailable` | throws `tool not available on <computer_id>` |
| any other not executed or rejected settlement; `cancelled` with `sent: false` | throws `The tool call was not executed: <message>` |
| `mcp_error` | throws `MCP error <detail.code>: <detail.message>` |
| `mcp_timeout`; `mcp_server_exited`; `cancelled` with `sent: true`; unknown outcome | throws `<message without its final period>: the call may have run; check effects before retrying.` |
| `mcp_result_too_large`; `mcp_invalid_result`; `resource_exhausted` | throws `ran; result could not be returned: <message>` |

A thrown text is also the event's one text block, with `is_error: true`. No
outcome writes a Session error.

The outcome a script's machine call is answered with, of a local MCP tool or
of a built-in tool, carries `not_run` when its settlement is not executed or
rejected, the settlements that prove the call did not run
(`StoredScriptCallResult.NotRun`, stored with the call's result and answered
again by a repeat).

## Scripts (`script.go`)

A script is the run of one `execute` call and the calls it makes. Its row in
`session_scripts`, keyed by the execution ID the Runtime gave the `execute`,
names its thread, its `execute`'s Tool Use, its cell once a result left it
running, the Tool Uses of its calls in the order they were declared
(`call_event_ids`) and its notice until it is taken.

| Status | Meaning | Entered on |
| --- | --- | --- |
| `running` | the script may still run and declare calls | `InsertScriptTx`, in the `WriteEvent` that declares an allowed `execute` |
| `ended` | closed for the cause `ended`, `interrupt` or `turn_end` | `CloseScriptTx` |
| `lost` | closed for the cause `lost` | `CloseScriptTx` |

While the script runs, `AppendScriptCallTx` adds each call it declares, and
`WriteEvent` answers the declaration of a call of a script that is not
running `refused_by_closed_script`, writing nothing. `SetScriptCellTx` sets the cell
from the first result that leaves the script running, which must be its
`execute`'s; a later one must name the same cell.

### Closeout

`CloseScriptTx` closes one `running` script for one cause and returns false,
changing nothing, for a script that is not running. In one transaction it
closes each call of `call_event_ids` that is still `pending` or `resolving`
(`closeScriptCallTx`), then, for every cause but `ended`, tells the stop
(`tellScriptStopTx`), and sets the status (`lost` for `lost`, `ended`
otherwise) and the notice. `CloseThreadScriptsTx` closes every running script
of a thread for one cause, oldest first. `CloseLostThreadScriptsTx` closes
them for `lost`, unless the thread has an `interrupt_control` row `queued`,
`delivering` or `accepted` (`ThreadInterruptAcceptedTx`): a lost script of a
thread whose interrupt is not yet committed is left to that interrupt, whose
commit closes it for `interrupt`. `SettleLostScript` leaves it the same way,
whatever made the Runtime lose the script, a hand-over included. A load
answers the scripts it left `running` with the calls of each that have no
result, its `execute` and its `wait`s (`scriptsLeftToInterruptTx`,
`ScriptOpenOwnCallsTx`), and the checkpoint of a release does not count the
calls of such a script as open (`checkpointThreadsTx`), so the Session is
handed over with the interrupt still owed.

A call of the script is closed by its state, in the first row that fits; only
the cancel of a machine-bound call depends on the cause:

| The call | Its end |
| --- | --- |
| a custom tool call, `pending` | `cancelled`, with no result |
| a custom tool call, `resolving` (the client's answer accepted) | its `custom_tool_result` row is `cancelled` and its events marked processed when no run took it; the call is `resolved` with the client's answer (`ResolveCustomToolCallTx`) |
| a remote MCP call (`mcp_execute`), `resolving` with `allow`, with no `tool_confirmation` row of it in the mailbox | its MCP row is sealed (`SealMCPToolResultTx`): a stored result is the call's result, `resolved`; with none, `The script ended before this call returned: the call may have run; check effects before retrying.`, `cancelled` |
| a machine-bound call (`machine_tool`, `machine_control`, `machine_mcp`) with a record | cancelled by `CancelToolCallTx` with the cause `script_end` for `ended` and `lost`, whose unknown outcome is `Tool execution outcome is unknown because its script ended.`, and with the script's cause for `turn_end` and `interrupt`; then settled from its record (`SettleMachineCallResultTx`) |
| a sub-agent call, `resolving` and not denied | settled by `SettleSubAgentCallTx` with the no-effect text `Tool execution was cancelled; the call took no effect.` |
| `resolving` with the decision `deny` | the stored `deny_message`, or `The user denied this tool call.`, `resolved` |
| any other call | `Tool execution was cancelled; the call took no effect.`, `cancelled` |

Before that, a call `resolving` by an approval (`ask`) whose
`tool_confirmation` row is still `queued`, `delivering`, `accepted` or
`parked` has that row `cancelled`, with its events marked processed, when no
run took it. A mailbox row that a run took is left to that run.

`tellScriptStopTx` writes by whether the `execute` already has a result:

- **No result.** The `execute`'s result is written, an error, with the write
  ID `script:<execution_id>`: `Script terminated` (`interrupt`, `turn_end`) or
  `Script failed` (`lost`) with the time since the `execute`'s declaration
  (`ScriptStatusItem`), `Script error:\n<stop text>`, and the list of the
  script's calls when it made any. No notice is stored.
- **A result, and a cell.** Each `wait` of the cell from the thread's model
  that has no result, in sequence order, is answered `Script failed` with the
  time since its declaration and `Script error:\nNo script with cell ID <n> is
  running.`, and the notice is stored:
  `Script with cell ID <n> is no longer running.\n<stop text>`, followed by
  `\n<list>` when the script made calls. A cell ID returns in a thread once
  its host session was lost, so the waits of a script are those of its cell
  declared after its own `execute` (`scriptWaitCallsTx`).

| Cause | Stop text |
| --- | --- |
| `interrupt` | `The script was stopped because the turn was interrupted. ` + advice |
| `turn_end` | `The script was stopped because the turn ended. ` + advice |
| `lost` | `The script stopped before it finished. Values saved with store() were cleared. ` + advice |

The advice is `Tool calls it already made may have completed; inspect their
results before retrying. You may continue with a fresh execute call.`

The list (`ScriptCallListTx`) is built after the calls are closed, so a call
this closeout ended shows that end. It is `Tool calls made by this script:`,
then `... and <k> earlier calls` when the script made more than 40, then each
of its last 40 calls in declaration order as `<n>. <name> <input>:
<state>\n<text>`. `<n>` is the call's place among all of them; `<name>` is
`<server>.<tool>` for an MCP call, `custom.<tool>` for a custom tool call and
the tool's name otherwise; `<input>` is the call's canonical input, cut to 400
bytes at a character boundary and then `…`; `<state>` is `completed` for a
stored result that is no error and `failed` otherwise; `<text>` is the stored
output, a string as it is and any other value as JSON with each object that
holds an `attachment_ref` replaced by `[<mimeType> omitted]`, or, for a call
with no result, `The script ended before this call returned: the call may
have run; check effects before retrying.`, cut to 1,000 bytes (250 tokens)
that keep its head and tail around `…<n> tokens truncated…`. The same list is
added to a result the Runtime writes that ends the script and begins `Script
failed\n` or `Script terminated\n`, and, once, to the end of a watched script
that is marked as an error or whose first line is `Script with cell ID <n>
failed` or `… terminated` (`ScriptCallListOfTx`, `ScriptCellStatus`).

### The notice

The notice is stored in `session_scripts.notice` by the closeout. A thread's
notices not yet taken are read by `ScriptNoticesTx`, oldest change first, for
`LoadContext` and for the receipt of the thread's interrupt, and the answer of
`SettleLostScript` carries the script's own. The Runtime appends it as a
notice under the key `script:<execution_id>` with no text;
`TakeScriptNoticeTx` gives that `runtime_notification` entry the stored text
and clears the column in the same transaction, so a notice is taken once, and
the append of a notice for a script that owes none is refused
`FailedPrecondition`.

### Where scripts are closed

| Caller | Cause | When |
| --- | --- | --- |
| `runtimeapistore` `SettleToolResult` (`CloseScriptTx`) | `ended` | the Runtime writes the result of the script's `execute` or `wait` that names it ended |
| `runtimeapistore` `SettleScriptCompletion` (`CloseScriptTx`) | `ended` | the script ended while the Runtime watched it and no `execute` or `wait` of it was open; the transaction also stores the end as an entry of the thread's history |
| `runtimeapistore` `SettleLostScript` (`CloseScriptTx`) | `turn_end` or `lost` | the Runtime ends a turn while the script runs, lost its host session, or rests for a hand-over; a `lost` script of a thread whose interrupt is not committed is answered as left to the interrupt and stays `running` |
| `runtimeapistore` commit of an interrupt (`settleInterruptedThreadToolsTx`, `CloseThreadScriptsTx`) | `interrupt` | the Runtime commits the thread's interrupt; the receipt carries the thread's notices |
| `runtimeapistore` `LoadContext` (`closeLoadedThreadScriptsTx`, `CloseLostThreadScriptsTx`) | `lost` | a load of a thread with a running script; the load returns the thread's notices and the scripts it left to an interrupt |
| `deliverystore` `settleUnboundIdleInterruptTx` (`CloseThreadScriptsTx`) | `interrupt` | `delivery` commits an interrupt of a thread with no open run in a Session with no binding |
| `deliverystore` `endExhaustedAnswerTx` (`CloseThreadScriptsTx`) | `lost` | a `tool_confirmation` or `custom_tool_result` row that answers a script's call and that no run took has used up its tries |

`ReadRunningScripts` (`ReadRunningScriptsTx`) answers the execution identities
of the thread's scripts stored `running` and writes nothing. A Runtime that
holds a script in memory reads it to learn that the script was closed without
it, as by the archive of its thread.
| `repairLostBindingTx` (`loss_repair.go`, `CloseLostThreadScriptsTx`) | `lost` | the retirement repair of a lost Runtime, for each thread of a Session that is not archived |
| `WriteReleaseThreadStepsTx` (`release.go`, `closeReleasedScriptsTx`, `CloseThreadScriptsTx`) | `lost` | the idle release, and the retirement repair of an archived Session |
| `SettleRuntimeTerminationTx` (`request.go`; `settleRuntimeTerminationDurableFactsTx` and `closeRuntimeTerminatedSessionSiblingsTx` in `termination.go`, `CloseThreadScriptsTx`) | `lost` | a runtime termination of the thread, and of each other thread of the Session when the main thread terminates |
