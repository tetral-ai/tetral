# runtimecontrol

This package owns reusable durable Runtime control rules: Session arbitration,
binding and mutation fences, request and Tool closeout, context projections,
interrupt custody, input receipts and completion mail. Bridge calls these rules
from Runtime RPC transactions. Job Runner calls them from reconciliation,
repair, delivery finalization and cleanup transactions.
Ownership of a Session's running and idle status is under Session status below.

Every Session-scoped database helper receives the caller's transaction. Queue
birth, exact lease ACK/NACK, receipt and context mutations therefore retain the
owning transaction's atomicity. Explicit custody DTOs carry only the durable
identities and fences required by actual Bridge and Runner callers. RuntimeJob,
Queue consumer orchestration, process configuration and connection lifetimes
remain service-owned. The package never calls either service's business code or
opens an independent transaction to hide a partial commit.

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
time, not writing (retired, not current or starting), or overdue. It retires
nothing, because its caller may already hold a Session: retiring there would
take the other bound Sessions after the incarnation row, and two writes on two
Sessions of one overdue incarnation deadlock
(`TestPostgreSQLRuntimeTwoWritesOnTwoSessionsOfAnOverdueRuntimeAreBothRefusedWithNoDeadlock`).
The caller refuses with `RetireThenRefuse`: its transaction rolls back,
`RetireOverdueProcess` retires the incarnation in a transaction of its own,
and the refusal returns only after that commits, so whoever sees the refusal
sees the retirement and the whole hand-back. If that retirement fails, the
refusal still returns, with no effect of the refused work, and the
incarnation is left to Job Runner's observer. `RequireCurrentProcessTx` refuses
anything but in time. `RetireProcessTx` hands back, in the retiring
transaction, every Session bound to the incarnation, read across Workspaces
through `public.tetral_runtime_process_bindings`; `OverdueProcesses` and
`RetireOverdueProcess` serve Job Runner's observer.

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
task with one `task_notification` for the calling thread, born parked when
a close of that thread or an ancestor is in progress or done (under the Session's Runtime
binding, or with no custody once that binding is gone, until a resume queues
it with its job) and absent for an archived or deleted Session. When a
connection ends (`hubflow.EndConnection`),
`EndConnectionCallsTx` settles each call issued on it without a final report
as "computer offline, result unknown", ends the calls waiting for its
preparation, and ends each of its running background tasks as
`unknown_outcome` with the same one notification. A runtime termination's
terminal result for a tool use, written by Bridge or, when an interrupt, a
recovery or an agent message cannot be delivered, by Job Runner under its
own role, closes its machine-bound call in the same
transaction (`closeTerminatedMachineCallTx`, for the terminating thread and,
when the main thread terminates, each sibling): a pending call is cancelled as
a turn end cancels it, a running report the Runtime never committed gets its
task's one `tool.cancel`, and the call is consumed by that result, so a later
preparation or report neither sends the command nor delivers it again. A
background command whose result the Runtime committed is not an orphan of the
termination and keeps running. Settling a call issues its
refs-only wake notice in the settling transaction through
[`resultnotify`](resultnotify), a leaf package that imports only the database
client, so every settling writer can import it.

A tool error that a request supplies (a Runtime's settlement or a declared
tool result) is checked for its shape, for internal text and for the stored
bound (`StoredToolErrorWithinBound`, 512 KiB of `{"error": …}` in stored JSON);
its type exempts none. A stored part is checked for its shape alone. The
closeout of a call whose row holds the client's decision `deny` writes the
stored `deny_message` as the `tool_denied` error exactly, with no other check,
so a denial the API accepted is always written once. Every error a closeout
writes, and the one it answers the interrupt's commit with, is encoded with
`StoredJSON`.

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
to JSONB, because mail text may hold U+0000.

Assistant context of a model request is a parts-mode message: a small header
in `session_messages` and immutable `session_message_parts` rows.
`LockAssistantMessageHeaderTx` locks the header without reading content, and
`AppendAssistantMessagePartsTx` is the one append primitive for Bridge
declarations, ordinary and terminal Tool settlement and Job Runner retirement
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
`MessagesCommandJSON` is the `messages_json` that Job Runner sends for a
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
`message_parts_test.go` runs the append primitive under the real Bridge and
Job Runner roles and proves parts are insert-only, workspace-isolated and bound
to their message's scope and parts mode.

## Stored rows and their writers

Each transition of these tables has one writer here. Services call the writer
inside their own transaction and keep their own refusals; the writer reports
whether its fenced statement matched a row. `session_events` rows are written
by `internal/sessioneventwrite`, and `queue_jobs` rows by `internal/queue`.

| Table | Transition | Writer | Callers |
|---|---|---|---|
| `session_threads` | child created `idle` | `InsertChildThreadTx` | Bridge |
| `session_threads` | `idle`/`rescheduling` → `running` with a run | `OpenThreadRunTx` | Bridge |
| `session_threads` | run → `idle` with a stop reason | `WriteThreadIdleTx`, `WriteThreadIdleRowTx` | Bridge, Job Runner |
| `session_threads` | `running` → `rescheduling`, attempt counted | `CountRetryAttemptTx` | Bridge, Job Runner |
| `session_threads` | `rescheduling` → `running` | `ResumeRescheduledThreadTx` | runtimecontrol |
| `session_threads` | turn error stored or cleared | `StoreTurnErrorTx`, `ClearTurnErrorTx` | Bridge, Job Runner |
| `session_threads` | run marked interrupted | `InterruptThreadRunTx` | runtimecontrol |
| `session_threads` | child → `closed_for_runtime` | `CloseChildThreadTx` | Bridge |
| `session_threads` | `closed_for_runtime` → `idle` | `ReopenClosedChildThreadTx` | Bridge |
| `session_threads` | reviewer trunk demoted | `DemoteApprovalReviewerTrunkTx` | Bridge |
| `session_threads` | → `terminated` | termination writers in `termination.go` | runtimecontrol |
| `session_threads` | thread inserted | `InsertSessionThreadTx` | API (`internal/session`) |
| `session_threads` | unarchived → archived | `ArchiveThreadTx` | API (`internal/session`) |
| `session_messages`, `session_message_parts` | history entry inserted | `InsertHistoryEntryTx` | Bridge |
| `session_messages`, `session_message_parts` | assistant parts appended | `AppendAssistantMessagePartsTx` | Bridge |
| `session_model_requests` | request started | `StartModelRequestTx` | Bridge |
| `session_model_requests` | request ended | `EndModelRequestTx` | Bridge, Job Runner |
| `session_tool_calls` | call inserted `pending` or `resolving` | `InsertToolCallTx` | Bridge |
| `session_tool_calls` | `pending` → `resolving` by a confirmation | `ResolvePendingToolConfirmationTx` | API (`internal/sessionevent`) |
| `session_tool_calls` | `resolving`/`cancelled` → `resolved` | `ResolveSettledToolRouteTx` | Bridge |
| `session_tool_calls` | `pending`/`resolving` → `resolved`/`cancelled` with a result | `CloseOutCallTx` | Bridge, Job Runner |
| `session_runtime_inbox` | client input inserted `queued` | `InsertAcceptedClientInputTx` | API (`internal/sessionevent`) |
| `session_runtime_inbox` | review input inserted `accepted` | `InsertApprovalReviewInputTx` | Bridge |
| `session_runtime_inbox` | child control input inserted | `InsertChildControlInputTx` | Bridge |
| `session_runtime_inbox` | non-starting input inserted | `AppendNonStartingInputTx` | computer |
| `session_runtime_inbox` | mail custody inserted | `BirthAgentMailCustodyTx` | Bridge |
| `session_runtime_inbox` | task notification inserted | `TaskNotificationInboxTx` | runtimecontrol |
| `session_runtime_inbox` | input taken by a run | `OpenThreadRunTx` | Bridge |
| `session_runtime_inbox` | `queued`/`delivering`/`accepted` → `committed`, named by the given run when the row names none | `CommitInputRowTx`, called by `CommitInputTx` with the thread's open run after the input's entries (a task notification's entry by `AppendTaskNotificationEntryTx`), by `CommitInterruptTx` with none, and by Bridge for a task notification whose entry is already written; for the rows that a run took, `CommitClaimedInputsTx` calls `CommitInputTx` at the commit of an interrupt or at the closing write of a failed turn | Bridge, Job Runner |
| `session_events`, `session_messages`, `session_background_tasks` | a task notification's `runtime_notification` event and entry, and the task's `terminal_event_id` | `AppendTaskNotificationEntryTx` | Bridge, Job Runner |
| `session_runtime_inbox` | task notification that no run took → `parked` and back to `queued` | `ParkTaskNotificationInboxTx`, `RequeueParkedTaskNotificationTx` | Bridge, Job Runner |
| `session_runtime_inbox` | `accepted` → `cancelled` below an interrupt | `CancelInterruptedAcceptedInputsTx` | runtimecontrol |
| `session_runtime_inbox` | closed child's input → `cancelled` | `CancelClosedChildInputTx` | Bridge |
| `session_runtime_inbox` | review inputs → `cancelled` | `CancelAcceptedApprovalReviewInputsTx` | Bridge |
| `session_runtime_inbox` | review text stored | `StoreApprovalReviewContentTx` | Bridge |
| `session_runtime_inbox` | drive sync moved to the main thread | `MoveDriveSyncToMainThreadTx` | Bridge |
| `session_runtime_inbox` | `delivering`/`accepted` under a lost or released binding → `queued` with no binding, keeping `run_id`; an `accepted` row, or a `delivering` row that a run took, with no `pending` or `leased` job gets a new job; a `delivering` row that no run took with no such job is refused as an invariant error | `handBackRuntimeInputsTx`, through `HandBackRuntimeInputsTx` (retirement), `HandBackQuiescedRuntimeInputsTx` (release) and `HandBackCleanedRuntimeInputsTx` (idle cleanup) | Job Runner, Bridge |
| `session_runtime_inbox` | `queued` → `delivering` under a binding; `delivering` under the same binding stays | `ClaimInputDeliveryTx` | Job Runner |
| `session_runtime_inbox` | `delivering` → `queued` with no binding when the Session has none | `ReturnUnboundInputToQueueTx` | Job Runner |
| `session_runtime_inbox` | computer change `queued`/`delivering` → `accepted` with no binding when the Session has none | `AcceptUnboundComputerChangeTx` | Job Runner |
| `session_runtime_inbox` | `delivering`/`accepted` → `accepted` under its binding; a `committed` row under it stays | `AcceptDeliveredInputTx` | Job Runner |
| `session_runtime_inbox` | `delivering` → kind `rejection` with its reason | `RejectDeliveringInputTx` | Job Runner |
| `session_runtime_inbox` | `queued`/`delivering`/`accepted` that no run took → `dead_lettered`, with a rejection reason when one is given: when delivery is exhausted; for a delivered row beside a malformed job (`ReplaceMalformedRuntimeInputCustodyTx` calls it only for a `delivering` or `accepted` row and leaves a row that a run took, dead-lettering only the job); and for a task notification with an invalid stored result that no run took, delivered under the caller's binding (Bridge, reason `task_notification_result_invalid`) | `DeadLetterInputTx` | Bridge, Job Runner |
| `session_runtime_inbox` | `queued`/`delivering`/`accepted` → `cancelled` under a barrier-stale job | `CancelActiveInputTx`, in `CancelLeasedRuntimeInputCustodyTx` | Job Runner |
| `session_runtime_inbox` | `queued`/`delivering` → `queued` with no binding under a deferred job | `DeferInputDeliveryTx`, in `DeferLeasedRuntimeInputCustodyTx` | Job Runner |
| `session_runtime_inbox` | `queued`/`delivering`/`accepted`/`parked` → `cancelled` at the Session's deletion | `CancelDeletedSessionInputsTx` | API (`internal/session`) |
| `session_runtime_inbox` | at a termination, the thread's (or, Session-wide, every thread's) `delivering`/`accepted` rows, its `queued`/`parked` task notifications and, when the termination includes them, its other `queued`/`parked` rows → `cancelled`, keeping `run_id` and writing no entry or event, so a task notification that a run took goes `accepted` → `cancelled` | `cancelRuntimeTerminationInputsTx`, in `SettleRuntimeTerminationTx` | Bridge, Job Runner |
| `session_runtime_tool_results` | tool admitted | `AdmitToolCallTx`, `AdmitToolControlTx` | Bridge |
| `session_runtime_tool_results` | tool settled or consumed | `SettleToolCallTx`, `ConsumeToolCallTx` | runtimecontrol |
| `session_runtime_tool_results` | MCP claim inserted, renewed, stored, relinquished, consumed | `InsertMCPToolResultClaimTx`, `RenewMCPToolResultClaimTx`, `StoreMCPToolResultTx`, `RelinquishMCPToolResultClaimTx`, `ConsumeStoredMCPToolResultTx` | Bridge |
| `session_thread_context_prefixes` | prefix inserted and consumed | `InsertThreadContextPrefixTx`, `ConsumeThreadContextPrefixTx` | Bridge |
| `session_runtime_operations` | operation receipt inserted | `InsertOperationTx` | Bridge |

A `committed` row is terminal: no writer above moves it. No writer above
parks or dead-letters a row that a run took (`run_id` set); such a row is its
run's, and it ends when its run commits it, when an interrupt's commit or a
failed turn's closing write commits it for the run, or when a termination
cancels it (`cancelRuntimeTerminationInputsTx`)
(`TestAMalformedRuntimeInputJobOfADeliveredParkedOrMissingRowIsNotReplaced`,
`internal/runtimecontrol`). The writers that
settle a row with its job (`ReplaceMalformedRuntimeInputCustodyTx`,
`CancelLeasedRuntimeInputCustodyTx`, `DeferLeasedRuntimeInputCustodyTx`, the
interrupt's commit, a termination, a hand-back and a drive sync move) write the
job through `internal/queue`'s transitions in the same transaction. Queue's
`CancelInterruptFencedMessagesTx` is the one writer of mailbox rows outside
this package: it cancels the `queued` and `delivering` messages below an
interrupt with their pending jobs in one statement when Job Runner claims the
interrupt.

A row goes back to `queued` with no binding through one statement,
`requeueInputUnboundTx`; it leaves `run_id` as it is. Its callers keep their
own source statuses, fences, transactions and Queue effects:
`handBackRuntimeInputsTx` moves `delivering`/`accepted` rows under the lost or
released binding, `ReturnUnboundInputToQueueTx` a `delivering` row when the
Session has no binding, and `DeferInputDeliveryTx` a `queued`/`delivering` row
of the deferred job's kind.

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
the Session's runtime mutation lock. Its callers are Bridge (`WriteEvent` of a
running event, `FinishIdle`, a request's reschedule in `WriteRequestEnd`, a
child's close), Job Runner (the retirement settlement, a failed delivery, the
recovery that sets a thread running again, an MCP discovery input) and this
package (a child's termination). A change here also changes
`internal/session`'s idle check of the operations allowed only while the
Session is idle.

## Interrupt custody (`interrupt.go`)

An interrupt's custody is a barrier of its own thread. Job Runner's
acknowledgment of the interrupt's Queue job is a separate release that Job
Runner owns, and a writer across the Session's threads joins the Session
arbitration lock before it reads the barriers of every thread.

`LockRuntimeInputQueueCustodyTx` and the interrupt custody reads lock the
active Queue rows of Runtime inputs first, in the order of their IDs, and the
mailbox rows after, each by its exact `runtime_input_id`; no caller locks a
mailbox row before a Queue row. An empty thread list means every thread of the
Session. A thread with more than one active interrupt has as its barrier
the one first in `accept_order`.

An interrupt bars the commit of other inputs of its thread while its mailbox
row is `queued`, `delivering` or `accepted`, and its barrier ends at its
commit. A `cancelled` or `dead_lettered` mailbox row under an active Queue job
is refused as a conflict.

The interrupt's commit cancels the thread's `accepted` messages, rejections
and tool confirmations that sit below the interrupt in `accept_order` and that
no run took (`CancelInterruptedAcceptedInputsTx`). The `queued` and
`delivering` ones are cancelled with their pending jobs by Queue's
`CancelInterruptFencedMessagesTx` when Job Runner claims the interrupt, before
any delivery or commit of it.

The writes of a run take the thread row with `LockThreadMutationRowTx`, which
reads no barrier: an event, a call's result, a request end, an idle, a
termination, and Bridge's child, reviewer and machine-call writes (a spawn, a
mail, a close, a resume, a reviewer's input and a machine call's admission) are
committed while an interrupt of the thread or of their target is accepted and
not committed, since the Runtime that holds the thread asks for that commit
itself. The start of a model request is the exception:
`RequireModelRequestStartAllowedTx` refuses it with `FailedPrecondition` while
an interrupt of the thread is sent to the Runtime (`delivering` or `accepted`)
and not committed, and a `queued` interrupt refuses no start
(`TestWritesThatNoRunMayMakeAreRefusedAndNotAnsweredStale`, `services/bridge`).
`LockThreadMutationTx` reads the barrier, and the commit of inputs and
of a task notification's result answers it `barrier_stale`. An interrupt's
closeout passes the barrier inside one transaction by its context authority,
minted only by `ValidateInterruptLeaseRefTx` or the exhaustion of the final
lease.

After the interrupt's commit, the commit of another input of the thread and
the start of a model request are no longer refused. An input that the
interrupt's commit cancelled stays `cancelled`, and its commit is refused as
not deliverable
(`TestAnInputThatAnInterruptsCommitCancelledStaysCancelledAndTheNextInputIsCommittedOnce`,
`integration`). The Queue leases no later job of the thread while the
interrupt's job is pending, so an input after the interrupt in the mailbox is
delivered after Job Runner acknowledges that job and is committed once; one
that the Runtime holds before that acknowledgment is committed once as well
(`TestPostgreSQLJobRunnerReplaysIdleInterruptReceiptBeforeAckAndCommitsAFollowerSetDeliveringBySQLOnce`,
`integration`), and its later job is acknowledged with no delivery.

## Idle cleanup (`idle_cleanup.go`)

`EnsureIdleCleanupScheduledTx` restores a missing cleanup timer after terminal
input settlement without changing the Session's status. Job Runner's discovery
and delivery finalizers and Bridge's interrupt input commit call it; it keeps
the current idle event and binding as the fence. When no status event was ever
published, it writes the first idle only after every cleanup guard holds, and
keeps the original `idle_since`. Delivered agent mail may stay `accepted` once
its `committed_at` records that a run consumed it; it does not hold the timer.
A `parked` row holds no timer: nothing delivers it while its thread stays
closed. The due time is the transaction's time plus the Session idle time,
which every writer of `cleanup_after` takes from its caller
(`SessionIdleCleanupFromEnv` in `session_idle.go` parses it for Bridge and Job
Runner). `RefreshSessionStatusTx` refuses a running-to-idle change without one:
the API's archive, which never makes a running Session idle, passes none.

## Archive (`archive.go`)

The API's archive calls three functions in its transaction.
`SessionOwesInputTx` is the one reading of whether a Session owes an input:
a mailbox row `queued`, `delivering` or `accepted` of a kind that starts a run,
but for delivered agent mail whose `committed_at` records that a run consumed
it, or a `pending` or `leased` `runtime_recovery` job of the Session's
partition.
`MakeSessionCleanupDueTx` sets `cleanup_after` to the archive time for a
Session with a binding and sets nothing for one without.
`CloseOutArchivedApprovalsTx` closes out, with the cause `archive`, each direct
call that a thread's `requires_action` names and that waits for the client's
approval (`pending`, `ask`, no result), writes each such thread's idle anew and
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
gets the `session.error` `unknown_error` with the message `The session was
released before the turn continued.` and its idle with `retries_exhausted`. A
thread that still waits for the client keeps waiting. Job Runner's cleanup
calls it for an idle or archived Session, and the retirement repair calls it for
an archived one. The deletion's cleanup does not, since nothing follows
`session.deleted`.

## Reschedule budgets (`reschedule_budget.go`)

`RescheduleBudgetsFromEnv` reads `TETRAL_PROVIDER_RESCHEDULE_BUDGET` (default
3) and `TETRAL_COMPACTION_RESCHEDULE_BUDGET` (default 2) for Bridge and Job
Runner, which read them from the same `bridge-config` entries. A budget is an
integer from 0 to 10; an empty value takes the default, and any other value is
a configuration error that stops the service.

## Inputs that never start a run (`non_starting_input.go`)

`AppendNonStartingInputTx` is the one writer of a new mailbox row of a kind
that never starts a run (`queue.IsNonStartingRuntimeInputKind`): queued,
unbound, without events, with its `runtime_input` job. Its callers are
`internal/computer.WriteMachineMessageTx` (api) and `StoreDriveSyncReportTx`
(computer-hub). A `machine_message` row may be accepted with no binding.
`HandBackQuiescedRuntimeInputsTx` (a Runtime's release) and
`HandBackCleanedRuntimeInputsTx` (an idle cleanup the Runtime accepted) leave an
accepted row as it is and return a delivering one to queued with its job;
`HandBackRuntimeInputsTx` (retirement) hands an accepted one back with a new job
built by `RuntimeInputEnqueueRequest` and a delivering one with its own job.

## Drive sync reports (`drive_sync_reports.go`)

`StoreDriveSyncReportTx`, called by computer-hub's `POST /v1/client/drive-sync`,
is the one writer of `session_drive_sync_reports`; it delivers each report as
one `drive_sync` input of the thread `DriveSyncThreadTx` chooses.
`MoveDriveSyncToMainThreadTx` moves a thread's live `drive_sync` inputs to the
main thread when the thread's inputs leave it: at Bridge's child close and at a
child's termination (`cancelRuntimeTerminationInputsTx`, for Bridge's
Runtime-declared terminal failure and Job Runner's exhausted interrupt fence
and delivery exhaustion). `DriveSyncPayloadTx` is Job Runner's reader of the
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
| row `terminal_unconsumed` to `consumed` | `ConsumeToolCallTx`: Bridge's interrupt closeout and a termination's terminal result (`closeTerminatedMachineCallTx`) |
| none to execute `waiting_instance`, `waiting_preparation` or `ready`, or the row settled at once | `AdmitToolCallTx`: Bridge `AdmitToolCall` |
| execute `waiting_instance` to `waiting_preparation` | `AwaitPreparationTx`: `internal/computer.FulfilRequests` (computer-hub ready) |
| execute `waiting_preparation` to `ready`, or ended when the CLI lacks the capability | `ReleasePreparedTx`: `internal/computer.StoreReport` of a prepared report |
| execute `waiting_preparation` to ended | `EndPreparationWaitersTx`: `internal/computer.StoreReport` of a failed report |
| execute `waiting_instance` to ended | `EndRequestWaitersTx`: `internal/computer.Fail` and `Expire` |
| execute, stdin or cancel `ready` to ended with the call settled "computer offline, result unknown"; `waiting_preparation` to ended; a running background task to `unknown_outcome` with its `task_notification` | `EndConnectionCallsTx`: `hubflow.EndConnection`, under the locks of the Sessions `ConnectionCallSessionsTx` returns |
| execute `waiting_*` to ended | `CancelToolCallTx`: Bridge `CancelToolCall` (turn end), interrupt closeout and termination |
| none to stdin `ready` | `AdmitToolControlTx`: Bridge `AdmitToolControl` |
| none to cancel `ready`, or ended when its route is gone | `CancelToolCallTx`, and `CancelRunningTaskTx` for a stored running report at Bridge's interrupt closeout and termination; at most one per task |

Every writer that moves or issues a record locks the computer row first
(`FOR NO KEY UPDATE`), then the row and the record: in Bridge after its thread,
route and Session locks; in a termination, which Bridge or Job Runner writes,
after its Session and thread locks; in computer-hub after its connection locks;
and at a connection's end after the connection and Session locks. Connection
reads under that lock take no lock (`instance.ReadOnlineConnection`,
`instance.ReadLiveConnection`).

Two seams lead to `internal/computer`, which imports this package. Admission
reaches a computer's request and preparation writers through `ComputerRouting`,
and Bridge passes `internal/computer.AdmissionRouting`. `StoreToolReportTx`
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

A stored report records its spans in the trace of the call's trace context
(`RecordToolSpans`). A terminal report with metrics gives the CLI's span
`execute_tool <tool>`, which ends when the report was received and lasts
`wall_time_ms`, with the children `queued`, `drive_wait`, `run` and `sync` laid
end to end from its start in that order and of those lengths; a report that
settled its call gives `tool.settle` over the settlement. No CLI clock is read:
the CLI reports durations only.
