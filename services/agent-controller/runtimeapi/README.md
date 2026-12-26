# runtimeapi

## Responsibilities

`runtimeapi` is the Runtime's durable half, a part of
[Agent Controller](../README.md): the gRPC service `AgentControllerService`.
Every fact the agent loop needs persisted crosses exactly one boundary, a
call of this service, and each call that writes commits its result in one
PostgreSQL transaction; read-only resolvers are the exception. Some writing
calls also open separate short transactions around that commit: an interrupt
`CommitInputs` reads its request event for its log after commit, and
`WriteRequestEnd` reads its request start in a read-only transaction before
writing. Only the MCP `Claim`/`Commit` pair uses a reservation with a lease on
the connector's side before its refs-only result commit. The Runtime holds hot
state only and mutates it after the service's acknowledgement; nothing a
Runtime holds is ever the source of truth, so a lost Runtime loses no durable
fact. Tenant isolation is structural: durable rows carry `workspace_id`,
reads and mutations enforce workspace scope, and every caller presents a
signed principal binding that the service verifies before any read or
mutation.

A write by the Runtime is authorised by the Session's current binding and by
the state of the row it writes. The run that holds an input may commit it
under the current binding though the row is `queued` and unbound, and a run's
idle commits what it still holds; without that an input would be stranded
after a Runtime's loss.

The package holds the service's handlers, its role check and its settings;
the PostgreSQL code is `internal/runtimeapistore`. It owns no provider
lowering, no model calls and no public HTTP; it never deletes durable history.

## States & lifecycle

### Process lifecycle

The service exposes authenticated gRPC plus health and metrics HTTP. Startup validates
process diagnostic controls and database schema/runtime role before constructing
business listeners and clients. The database connection follows
[dbconnect](../../../internal/dbconnect/README.md): `TETRAL_DATABASE_TLS_CA_PATH`
forces verified TLS, and without it the URL's `sslmode` decides. Shutdown withdraws HTTP readiness and
gRPC health, closes admission, and gives admitted RPCs their configured drain
budget. Execution-result LISTEN and attachment GC stay available while those
RPCs settle. After graceful completion or forced cancellation, handlers,
listeners and maintenance owners join before retained MCP connections, Blob
resources or the database pool close. The process diagnostic
owner closes last with a bounded shutdown budget. The executable enforces one
absolute drain-plus-join deadline; an uncooperative producer causes exit status 1
without premature resource closure. Drain plus join may not exceed 50000 ms. A healthy idle listener emits
no periodic successful diagnostic records.
The shared `internal/workload` diagnostic owner defaults to `info` and validates
`TETRAL_LOG_LEVEL` values `debug`, `info`, `warn` or `error` plus bounded record,
limiter and sink controls at boot;
configuration changes require restart. Health metrics expose dropped records
and sink failures. A stalled diagnostic sink cannot own a business receipt or
block transaction producers. See [workload diagnostics](../../../internal/workload/README.md).


Tool results have their own channel. The production write that transitions
a call to `terminal_unconsumed`, `runtimecontrol.SettleToolCallTx`, emits a refs-only
`tetral_tool_execution_result` notification
(`internal/runtimecontrol/resultnotify`) in the same transaction, so
commit publishes the result and its hint together and rollback publishes
neither. The process owns one reconnecting `LISTEN` connection
for that channel and routes each hint to the local `AwaitToolCall` waiters whose workspace-qualified durable identity it names; LISTEN readiness
and every reconnect broadcast a catch-up wake to all local waiters. A waiter
registers and takes its wake snapshot before its first verification read, so a
commit landing during the read or between the read and blocking forces an
immediate re-read instead of a missed wake. `dbnotify.WakeSignal.Until` is
the one loop that keeps this order, snapshot and then read and then wait,
for `AwaitToolCall` and for `AwaitChildInterrupt`. A hint is never a result: every
wake leads through the durable verification read. There is no periodic result
query within a wait, and `AwaitToolCall` sets no deadline of its own: when its
RPC breaks, the Runtime calls again and the new wait begins
with a durable read. A result missed during a listener outage is therefore
observed on reconnect catch-up or on that new call. Detecting a half-open
listener connection depends on TCP keepalive and network settings; reconnect
has no fixed detection bound, and there is no fixed delivery guarantee.
Connection failures are logged before retry; an unexpected listener error return
is logged as `runtimeapi.execution_result_listener.stopped`. Normal shutdown is quiet.

### Runtime process custody

A Runtime's calls carry its role token (role `runtime`) and its Runtime ID in
the metadata `tetral-runtime-id`; that ID is the Runtime identity every
process call and scope check names. `RegisterRuntimeProcess` registers one
incarnation ID per boot, with its gRPC address and its capacity, as a
non-current starting candidate. The service allocates its registration order and
opaque receipt with the database clock; caller timestamps are not trusted. The
same transaction creates the incarnation's liveness row with no report yet.
Exact registration retry returns the same order and receipt; a retry whose
liveness row is missing fails as an internal invariant error instead of
creating one. Only the matching receipt-bearing accepting report promotes a
candidate, and only if its registration order is above the identity's last
promoted order. Promotion retires the previous current incarnation in the same
transaction, handing back its Sessions (`runtimecontrol.RetireProcessTx`). An
unseen or abandoned candidate cannot write, receive placement, or displace the
current incarnation.

`ReportRuntimeProcess` locks the identity row and reads the database clock.
When the incarnation's last report is older than the freshness limit, it next
locks the Sessions bound to that incarnation, in `(workspace, Session)` order,
because retiring it hands them back. Then it locks the incarnation row and its
liveness row. A missing or retired incarnation is stale and a different
receipt is denied. A current incarnation whose last report is older than the
freshness limit is retired in that transaction, which commits, and the report
is answered stale: a late report never renews it. Otherwise the report records
the time on the liveness row and applies the promotion and drain rules; all of
it commits together. A missing liveness row fails the transaction as an
invariant error. The accepting report that promotes a candidate locks the
Sessions bound to the Runtime's current incarnations before it locks those
incarnations, since their retirement hands those Sessions back. No other report
locks a Session.

`CheckRuntimeBindings` answers a Runtime's question about the bindings it
holds in memory. For each `(workspace, Session, binding ID, generation)` the
request names, the answer is `present` when `session_runtime_bindings` holds
that row for the asking process and `absent` otherwise, in the request's
order. The call only reads: the process is checked in a read-only transaction
(`runtimecontrol.ReadProcessInTimeTx`: the receipt, current, not retired, not
starting, reported within the freshness time), and each workspace's bindings
are read by one statement in a read-only transaction of that workspace. It records no report
time, takes no lock on a Session, and retires no process: an overdue one is
refused as stale and left for its next report or write to retire. A Runtime
asks about 1,000 bindings in a call and ends a residency only on `absent`
([the Runtime's README](../../agent-runtime/README.md#states--lifecycle)).

Every Runtime scope carries `runtime_process_id` alongside binding ID,
generation and target Runtime ID. New mutations hold Session arbitration, the
exact binding row, then the matching current process shared lock until commit
or rollback, and decide by `runtimecontrol.ProcessStandingTx` whether the
incarnation is still in time; one found overdue is retired, that retirement
commits, and the write is refused. One receipt-scope verification takes those
locks once per transaction and returns a transaction-local proof of the locked
binding and process facts. Receipt replay may use the proof even after the
process retired; every new mutation first checks on that same proof that the
process is current, unretired and not starting, without repeating binding or
process SQL. The proof is passed down the RPC's own transaction closure only.
`CommitTaskNotificationResult` still locks the binding and
process a second time before new work; `CommitRuntimeTermination`, whose terminal
receipt replays without a binding, locks them once through the standalone
current-process check. The lock order is Session, binding, process `FOR SHARE`
for mutations; identity, process row `FOR UPDATE`, liveness for reports. Ordinary receipt replay may bypass
process-current after retirement only while its authenticated workspace,
Session, Thread and exact binding remain unchanged. It returns the stored identity/result without touching timestamps,
claims or projections.
Context, attachment and first-effect authorization reads
still require current process custody. Once the binding is superseded, ordinary
receipt replay rejects. A child's close or resume repeated from the binding
that now holds the Session gets its stored answer as `duplicate`, whichever
binding stored it. Named terminal receipts and cooperative release use their
separately persisted old-owner proofs.

`ReleaseRuntimeBinding` requires the old current process's acknowledged draining
phase. The release of a Session that is terminated, archived or deleted writes
no Thread disposition, since the Session owes no work, and removes its binding;
when the Session's end already removed the binding, the current draining
process's release is answered with its receipt all the same. Under Session arbitration it
checks every resident Thread's reconstructible
checkpoint, hands back ordinary accepted/delivering input custody, preserves
committed inputs and accepted executor identities, then atomically removes the old
binding and writes immutable per-Thread `IDLE` or `RECOVER` dispositions. For
each `RECOVER` Thread the same transaction sets the thread's recovery
(`session_threads.recovery_id`, with the `handoff_id` as its source); `IDLE`
Threads get none. A Thread is
`RECOVER` when it has unfinished work, read from its derived state
(`runtimecontrol.ThreadFacts.OwesWork`): a run is open, its status is `running`
or `rescheduling`, or it is idle with `requires_action` and none of the calls
its stop reason names is `pending` or `resolving`. A Thread that waits for the
client's answer or for the delivery of an accepted answer is `IDLE`, whether the
answer allows or denies. A `queued` answer's row stays as it is;
an answer delivered under the released binding that no run took goes back
to `queued` (`HandBackQuiescedRuntimeInputsTx`). Either way, under the
next binding the answer has one effect: the call goes on once and
gets one result, however many deliveries that takes. A release is refused as
not checkpointed (`checkpointThreadsTx`) while a thread has an open model
request, a call without a result other than an `ask` call that is `pending` or
`resolving` with an answer that no run took (`queued`, `delivering` or
`accepted` with no `run_id`), an accepted, uncommitted reviewer input, or a
close in progress: a call that is out, and a call whose answer a run took or
committed, keep the release refused. A call that ended is ordinary handoff:
the thread is `RECOVER` when it waited for no other call and `IDLE` when its
turn ended.
Exact release response-loss retry reads the original receipt after unbind; it
cannot hand back again or reapply custody transitions.
The process sink records `runtime.binding.released` or
`runtime.binding.release_rejected` with exact operation, binding and process
correlation. Successful release records its handoff ID, Thread `target.count`
and returned inbox `input.count`; rejection records the owning `grpc.code`.
A release, a write or a context load that its Runtime cancelled before the
answer is no rejection and records none.

### Lifecycle settings

Settings are positive milliseconds and resolve once at startup. Registration and
report budgets share the Runtime contract:

| Setting | Default |
|---|---:|
| `TETRAL_RUNTIME_REGISTER_TIMEOUT_MS` | 5000 |
| `TETRAL_RUNTIME_REPORT_TIMEOUT_MS` | 1000 |
| `TETRAL_RUNTIME_REPORT_INTERVAL_MS` | 2000 |
| `TETRAL_RUNTIME_PROCESS_FRESHNESS_MS` | 10000 |
| `TETRAL_DRAIN_TIMEOUT_MS` | 40000 |
| `TETRAL_CANCEL_JOIN_TIMEOUT_MS` | 5000 |
| `TETRAL_AGENT_CONTROLLER_ADMISSION_TIMEOUT_MS` | 3000 |
| `TETRAL_AGENT_CONTROLLER_RELEASE_RUNTIME_BINDING_TIMEOUT_MS` | 5000 |

`TETRAL_AGENT_CONTROLLER_SESSION_IDLE_CLEANUP_MS` (milliseconds, default
1800000) is the Session idle time: the release time that is set when a Session
goes idle, and when an input settles and starts no run, is that transaction's
time plus it. `delivery` and `upkeep` read the same setting.

`TETRAL_AGENT_CONTROLLER_ATTACHMENT_LIFETIME_SECONDS` (whole seconds, default 3600) is how long an image store attachment
stays live after it is stored. Every 60 seconds the image store collection
deletes at most 100 rows past that lifetime, across Workspaces, and the bytes
no row and no upload entry names any more; it then releases at most 100
upload entries past their `check_after`, the bytes of uploads whose caller
never stored them (`internal/imagestore`).

Report timeout must be shorter than report interval, which must be shorter than
freshness. Admission and release attempts must fit within the drain budget. An
in-process store whose lifecycle policy has a non-positive phase or violates
these phase limits rejects the RPCs that use it with `FailedPrecondition` rather
than substituting defaults.
Admission commits and waits have separate budgets: a successful admission never
keeps a transaction open while waiting for a tool call's result. Caller deadlines clip the owning phase; cancellation
remains distinguishable from deadline expiry. Wait expiry preserves durable
accepted work for exact rejoin. No proxy or application retry guesses a new
operation identity.

### Database connection pool configuration

`TETRAL_DB_MAX_OPEN_CONNS` defaults to **20 per process**, shared by the four
parts of Agent Controller, and all of them serve transactions. The
execution-result listener and the listener that wakes `delivery` each hold a
connection of their own beside the pool (`internal/dbconnect`). An await
waiter returns its query connection before waiting for a wake.

### An input's way

```text
the producer of an input (the public entry, or a call of this service)
  -> event + the target thread's row in session_runtime_inbox (one transaction)
  -> delivery decides under the Session's lock and commits the decision
  -> the Runtime's thread takes the input
  -> this service's receipt + the row's settlement
```

An interrupt fences only its target thread's later delivery and mutation.
Committing an interrupt while the Session remains idle restores a missing
release time through `runtimecontrol.EnsureIdleCleanupScheduledTx`, retaining
the existing idle event. Source and sibling threads keep their own custody.
A configuration change is work of the whole Session; an interrupt alone may
go while one is owed. The order is `delivery`'s
([its README](../delivery/README.md#the-order-of-a-sessions-work)).

### The calls

Grouped by what each call settles. Every durable-write RPC carries a stable
idempotency identity: replaying it with the identical payload returns the
stored ACK; the same identity with a divergent payload is a fatal conflict.
The service admits 64 MiB messages for complete `WriteEvent`
declarations and `LoadContext` responses. Attachment clients retain their
separate 32 MiB transport fuse and existing per-attachment semantic limits.

| Group | RPCs | Settles |
| --- | --- | --- |
| Context | `LoadContext`, `ReadInputContent` | Cold-start one thread from its rows: the thread's turn state, a forked child's fork copy (`fork_copy`, the parent's entries it inherited, each with the sequence, kind, `source`, key, parts and `model_request_id` that the parent's load returns for it; a fork copy stored before it kept `model_request_id` returns its entries without one), its own entries with their parts, its request and call rows, its unresolved waits, its mailbox rows that are `queued`, `delivering` or `accepted`, and pending media. A committed mailbox row is not in the answer: what it committed stands in the thread's entries, each with its `input_key`. A sub-agent's load also holds each `machine_message` row of a replaced computer that was stored after the sub-agent was created and whose notice the sub-agent has not stored, whatever the row's status. Every answer, measured as the message the client receives (for `ReadInputContent` the whole response, not only its page), is at most one message of the method; an answer that cannot fit even with one part is refused (`ResourceExhausted`); a row that does not fit one answer travels in ranges, below. Every part is stored in the form its bound measures, so each fits one answer, and a load and a continuation's digest return and compare it at its stored bytes; a fork copy holds each inherited part at the bytes of the parent's stored part. Every fork copy entry and every selected own entry stands in the answer in history order with its `content_bytes`; a load whose whole answer, with every part and row and no `continuation`, is at most one message is returned so; otherwise the answer holds the parts of the first entries, fork copy entries before own entries, and, once every entry's parts are in, the content of the first mailbox rows, as many as fit when the answer is measured with its real `continuation`: both pagers start from a lower bound of each part's and row's bytes and leave out the last one until the message fits. An entry with no parts and `content_bytes` above zero, or a row with no `content_json`, has its content left out, and `continuation` names the rest: `ReadInputContent` answers it in the same order, fork copy entries, then own entries (`entries`, each with its `fork_copy` flag, so a fork copy entry and an own entry of the same sequence stay apart), then rows (`contents`), within the same size, each answer holding as many of the owed parts and rows, in order, as fit, with the next continuation while content remains. An entry whose parts do not fit one answer travels in its stored parts, in their order, over consecutive answers, each part whole: each item of `entries` names the index of its first part (`first_part_index`), the continuation names the first part still owed, and the entry is complete when its parts hold the `content_bytes` that `LoadContext` stated for it. Until then it still owes content: each of its later items keeps the sequence, `fork_copy` flag and place in the order of its first, and the check for a change below applies to it. A mailbox row whose content does not fit one answer travels in consecutive ranges of its stored `content_json`, in order, over consecutive answers of `ReadInputContent`. Each range is the first item of its answer's `contents`; every range but the last is the answer's only item, and the last may be followed by the next rows. `content_offset` is present for a range, at zero too, and absent for a whole row; it is the zero-based offset of the range in the stored content, in stored UTF-8 bytes, the measure of `content_bytes`. Each range ends on a UTF-8 character boundary, so it is a valid string but need not be valid JSON: a reader parses the row once it holds, in offset order, the `content_bytes` that `LoadContext` stated for it. The continuation names the row and its first byte still owed. A row's content does not change once it is stored (a rejection changes only its kind and reason), so a range carries no digest. Every answer holds the content that the load's transaction selected: a continuation that names an entry whose parts changed since the load, as when a tool's settlement appends a part to the assistant entry of its request, or rows that are gone, or a row that is no longer `queued`, `delivering` or `accepted`, is refused (`FailedPrecondition`); a continuation whose earlier answers already held all of that entry's parts goes on, since it names only the content it still owes; the refusal comes at the latest in place of the answer that would carry the changed entry, for an entry sent in part the answer that would carry its changed content, so answers of unchanged entries can come before it, and the Runtime drops a refused load whole and starts again with `LoadContext`; and a Runtime that no longer holds the binding is answered `stale`. Every load also carries the Session's `runtime_config_json`, the text `internal/runtimeconfig` builds, its machine table `machine_table_json`, a JSON array of its attached computers in the row shape of a machine message (`computer.ReadRuntimeTable`), and `retry_budgets`. It carries the thread's stored prompt (`thread_prompt`) when the thread has one, and each entry of a notice its `notice_key`. A sub-agent's load also holds, among its rows, each `replaced` machine message of its Session written after the sub-agent was created whose notice the sub-agent's history does not hold. A machine message's or drive sync report's row stores no content: its content, at the load and in every continuation, with `content_bytes` of the same bytes, is the payload `delivery` sends for it, the machine message's stored `payload_json` or the report's drive sync payload (`runtimecontrol.DriveSyncPayloadTx`), read by the row's input ID, so a report moved to another thread keeps its original report. The service does not project Message mutation history. |
| Input | `CommitInputs`, `CommitTaskNotificationResult` | User / inter-agent / internal-reviewer inputs stamp and project in one transaction. Tool confirmation settles the named pending-tool state. Interrupt intent makes the service census every unfinished durable Tool Use, write and consume one honest terminal conversation result per target, cancel the target's accepted messages and rejections before its fence, which the Runtime drops at that interrupt, and stamp their source events processed with one feed revision in the same transaction so that no hand-back delivers them again, commit every input that the stopped run took (a task notification with its `runtime_notification` event and entry, as `CommitTaskNotificationResult` writes them; a repeat of the commit adds nothing), and return only minimal hot-state projections; background-task settlement stays with the computer's tool reports and never creates a second public Tool Result. `CommitTaskNotificationResult`, to the holder of the Session's binding, answers `committed` with the entry's sequence, the entry as stored (the text that tells the model the command ended) and the ended task's ID when it writes the entry, to a repeat, and for a notification already `committed`, by its own commit or by an interrupt's, under this or an earlier binding, whose answer it stores. A notification that the thread's open run took is committed once from `queued`, `delivering` or `accepted`, whichever binding delivered it, so after a retirement the replacement Runtime commits what the lost run took. For a notification that no run took it answers `parked` while the thread or an ancestor closes; `rejected` for an invalid stored result; and `FailedPrecondition`, with nothing written, when it was not delivered under that binding (a `queued` row) or is not deliverable. It answers `FailedPrecondition`, with nothing written, also for a notification that a run other than the thread's open run holds, or with an invalid stored result while a run holds it; `barrier_stale` while an interrupt of the thread is accepted and not committed; and `stale` only to a scope without the Session's binding or of a deleted Session, with nothing written. An answer of `CommitInputs` that is larger than one message of the method, measured as the whole encoded `CommitInputsResponse`, is answered `committed` with `receipt_continuation` in place of its application, on the commit and on its repeat: `ReadInputContent` with that continuation answers the operation's stored receipt (`session_runtime_operations.receipt_json`, the same `CommitInputsCommitted` the repeat is answered from) encoded in protobuf with deterministic marshalling, in consecutive `receipt` ranges each with its offset, the encoding's whole size and its SHA-256 digest, each answer within one message, until no continuation remains. The continuation is signed and bound to the asking Runtime's binding like every continuation of `ReadInputContent`: a Runtime that lost the Session is answered `stale`, another Runtime's continuation is refused, and that Runtime's repeat of the commit is answered from the same receipt with a continuation of its own. An answer that fits, at exactly the limit too, travels whole as before. |
| Events | `WriteEvent` | One non-result semantic event plus its projection in one transaction; a public Tool Use may carry the anchored prefix of completed reasoning parts. An event whose payload holds a key its served event drops is refused. |
| Settlement | `SettleToolResult`, `SettleScriptCompletion`, `SettleLostScript`, `SettleSubAgentCall`, `WriteRequestEnd`, `FinishIdle`, `CommitRuntimeTermination` | `SettleSubAgentCall` writes the result of a sub-agent call that has none from the control rows the call left: `<tool> was accepted.` with the child's name and thread for a valid command, the no-effect error when the call left no row, and the unknown-outcome error for rows that name no one child; a call that has its result answers with the stored one. `SettleToolResult` derives one public result Event and terminal Tool projection from the named durable Tool Use; its closed result is only committed, duplicate, or stale, and `committed` and `duplicate` carry the stored result. The Runtime states one text and an error mark; for a denied call it states no output and the service writes the call's stored denial text. A call that holds a machine call row is refused with `FailedPrecondition` and nothing written: its result is written by `SettleMachineCallResult`. Request End writes usage and cumulative projection in one transaction. An ordinary successful end may append only its final not-yet-durable Assistant members before sealing the existing model-request projection; retryable failure seals only content already durable and carries the reschedule leg. An interrupt during an open provider request joins its separately owned `CommitInputs` envelope. The reschedule leg increments the durable per-thread retry budget and writes rescheduled status only when the ceiling admits — at most one terminal end per model request, a losing close yields. `FinishIdle` writes the thread's idle event, a sub-agent's completion mail and the idle status in one transaction. `CommitRuntimeTermination` validates the open durable turn and stores only deterministic terminal declarations. A child failure remains local and, when the child is a sub-agent, commits its completion mail; a Main failure atomically closes every non-terminal sibling request and Tool obligation, cancels remaining Session input custody, closes the live residency row to `idle` without arming ordinary TTL cleanup, and terminates the Session while retaining the binding identity only for closeout replay, without mailing the terminal Main Thread. |
| Children | `CreateSubagentThread`, `EnsureApprovalReviewerTrunk`, `EnsureApprovalReviewerSidecar`, `AdmitApprovalReviewInput`, `ListChildThreads`, `DeliverInterAgentMail`, `ReadAgentMail`, `AdmitChildInterrupt`, `AwaitChildInterrupt`, `CloseApprovalReviewer`, `MarkChildThreadActive` | service-owned child identity and exact snapshot of Runtime-selected parent Message references; accepted reviewer Inbox custody; durable sender-time mail delivery plus target-owned text reads; durable admission of an interrupt or a close and the wait for its targets; the stored resume of a child and the reviewer lifecycle marks. A child's fact says it owes a turn when it is idle and one of its mailbox rows that starts a turn (a message, a rejection, mail, a task notification, a tool confirmation or a custom tool result) is still `queued`, `delivering` or `accepted`; the run that takes such a row opens before the row is committed |
| Machine tools | `AdmitToolCall`, `AdmitToolControl`, `CancelToolCall`, `AwaitToolCall`, `SettleMachineCallResult`, `CloseOutApprovalReviewerCall`, `ListLocalMcpTools` | Admission of a call for a Session computer with its tool result row, task and dispatch record in one transaction, routed to the computer's connection, request or preparation; `write_stdin` on its task's recorded route; the turn-end cancel of a waiting call; the wait until a call has settled, with no deadline of its own and no record in its answer; the write of a settled call's result, rendered by the service from the stored record, which answers the stored result and a started command's session number on the first call and on every repeat; the closeout of a reviewer thread's call from the rows the call left; the read of the local MCP tool lists that the current instances of the attached computers reported |
| Attachment resolution (Gateway, read-only, scope-validated) | `ResolveAttachment` | For provider-request lowering, an image store attachment's bytes while it is live and belongs to the scope's Session, and for a PDF the `pdf_page_count` its row records, with `Internal` for a PDF row that records none or a negative one; one `unavailable` outcome for an unknown attachment, another Session's or one past its lifetime; an error when the row is live and its bytes cannot be read (`internal/imagestore/README.md`) |
| MCP | `ClaimMcpToolResult`, `CommitMcpToolResult`, `RelinquishMcpToolResult`, `ReadMcpToolResult` | Leased pre-execution reservation, refs-only durable result commit with every image of the result in the image store, exact-claim deterministic relinquish, and the Runtime's read of a stored result ([below](#mcp-durable-claimcommit-idempotency)) |
| Prompt and notices | `StoreThreadPrompt`, `AppendRuntimeNotification`, `ReadDriveSettings` | `StoreThreadPrompt` keeps one `session_thread_prompts` row per thread: its system segments, tool definitions and announced state at `prompt_version`. A store with no `expected_prompt_version` writes the row at version 1 and answers `exists` when the thread has one; a store that names the row's version replaces it whole at the next version; any other version answers `conflict` and writes nothing. Both writes answer `stale` for a binding that is not current before they judge the request, and then refuse an incomplete one (`InvalidArgument`). `AppendRuntimeNotification` answers, in this order: `stale` for a binding that is not current; `duplicate` with the message's sequence when the thread's history holds the `notice_key`; `duplicate` with sequence 0 for an empty `text` under `input:<runtime_input_id>` whose mailbox row is `committed`; `conflict` when the row's version is not `expected_prompt_version`. Otherwise it writes, in one transaction, for a nonempty `text` one internal `runtime_notification` event and one `session_messages` row with the text and the key; for a key `input:<runtime_input_id>` whose mailbox row is the appending thread's own (the main thread for a machine message, the addressed thread for a drive sync report) the commit of that row with `committed_at`, from `queued` too; the announced state; and the version plus one. An append by another thread leaves the row unchanged. The entry of a drive sync report is the service's own text: the append comes from the report's thread with an empty `text` (anything else is `FailedPrecondition`), the service renders the stored `session_drive_sync_reports` row (the computer, the saved and deleted counts, then the drives that failed to mount, the rejected paths, the paths not synced and the files still downloading, each list closed by `... and <n> more` when the report counts more than it lists), writes that text as the entry and answers it in `committed.text`; a report row that is missing is `Internal`. `ReadDriveSettings` answers `stale` for a binding that is not current, and otherwise the `skills_path`, `memory_path` and `memory_instructions` of each asked drive that the Session binds, in the asked order; a drive the Session does not bind is left out of the answer. |
| Summaries | `StoreSummary`, `CommitCompaction`, `VoidSummary`, `RecordModelRequestSpans` | The summary of a thread's earlier entries and the model request that made it ([Summary writes](#summary-writes)). Each answers `stale`, with nothing written, for a binding that is not current. |
| Binding | `RefreshRuntimeBindingToken` | Re-mints a thread's gateway token from live binding state under the locking binding fence, so a superseded Runtime never gets a fresh token |

Callers are checked twice before any durable mutation: the role token first
(its signature and role), then the binding fence —
the request's workspace, session, binding id and generation, and Runtime ID must
match the live binding row (bindings are session-scoped; the thread scope
rides the request and the per-thread gateway token), or the call is rejected
as a retryable stale-binding error.

### Idle reasons

| Reason | Written by | Meaning |
| --- | --- | --- |
| `end_turn` | Runtime `FinishIdle` | Clean turn end |
| `requires_action` | Runtime `FinishIdle` | Blocking approval / external wait; carries the blocking public event ids |
| `retries_exhausted` | Runtime `FinishIdle`, or retirement repair | The reschedule budget is spent or a reschedule was denied by the service; the turn is dead but the session stays resumable |

### Closeout failure dispositions

A run fiber that dies without reaching a settlement write still routes through
a durable closeout — a terminal `session.error` then the idle settlement, so
the child-completion discriminator classifies it errored, never a false
completion. When the closeout write itself fails, the governing asymmetry is:
a **lost** closeout (released when a retry would have landed it) is
unrecoverable; a **loud** retry loop is visible and curable. Release is
therefore only ever sentinel-gated (`internal/runtimecontrol/closeout.go`), and retry is the
default:

| Disposition | Trigger | What the service does |
| --- | --- | --- |
| Retryable (default) | Any closeout-write failure with no release sentinel | The Runtime retries the same immutable operation (1 s doubling to 60 s cap) until it commits, replays as duplicate, reaches a typed terminal condition, or shutdown supersedes it |
| Superseded (`scope_superseded`) | Custody has demonstrably ended: binding row absent or replaced, process retired, session deleted, caller Runtime ID mismatch, or a terminated Session, whose termination deleted its binding; or the start of a run or the commit of an input names an input that an archive voided while the Runtime held it; or the start of a run names a task notification that was parked, for a close in progress, while the Runtime held it | The service reads the condition inside the write's transaction, under the binding row's lock, maps it to that RPC's closed `stale` result and writes nothing; the Runtime releases. No other condition is answered `stale`, and a write that committed is answered by what it stored even when the binding moves after the commit |
| Unrepairable (`closeout_unrepairable`) | A durable validation or target failure means the same operation cannot succeed | The service preserves the typed gRPC failure; the Runtime terminates retry and emits a bounded redacted record |

Each closeout RPC returns its own closed result union. A committed or duplicate
variant contains only service-created facts that its caller immediately uses;
it never echoes the operation identity or submitted declaration payload.

## Seams

Each replaceable boundary states its contract, lifecycle, the invariants a
replacement must preserve, and the conformance suites that prove it.

### Runtime declaration boundary

Runtime owns Agent business content and sends operation-specific, bounded
context deltas. The service validates caller scope, durable target, custody,
fencing, idempotency, bounds, projection safety, and transaction ownership; it
does not validate a Runtime message state machine or accept database message,
part, status, origin, or timestamp fields. PostgreSQL assigns durable ordering
and audit metadata outside the stored provider-visible context.

JSON content bounds count the UTF-8 bytes of JavaScript `JSON.stringify`.
The shared Go encoder correction preserves actual Unicode line and paragraph
separators while keeping literal backslash-u text escaped. Declaration identity,
stored context validation, and stable reasoning metadata accounting use this
same correction; a literal `\\u2028` is not a Unicode separator.

Tool declaration normalization owns fresh canonical Provider and public execution
inputs alongside their decoded context. Digest encoding reuses those validated
raw bytes while retaining their numeric and escape spelling. It applies separator
restoration to the entire envelope, then canonicalizes and hashes that envelope;
unsupported or unprepared envelopes retain the ordinary encoder and its errors.

`CommitInputs`, `WriteEvent`, `SettleToolResult`, `WriteRequestEnd`, repair,
compaction, idle, and termination retain separate request and result types.
There is no generic declaration result. Each successful hot-path application
uses the immutable request plus only newly assigned facts returned by that
operation. Cold recovery is `LoadContext`: its `LoadContextResponse` carries
the thread, its stored entries, its open requests, the latest ended and the
latest completed request, its waiting and machine calls, its inputs and the
copy a forked child inherited (`fork_copy`). Entries carry no lifecycle flags,
and loading alone starts no tool work.

`LoadContext`, the declared sub-agent prefix and the reviewer-sidecar prefix
keep their own message selection and differ only in how a selected message's
content is read. An embedded message returns its stored document. The
Assistant message of a model request returns its immutable part rows joined
in index order, keyed by its workspace and message ID; the rows must be
exactly `0..next_part_index-1`, otherwise the read fails with the existing
durable-context `FailedPrecondition` and never substitutes an empty or
embedded document. The assembled text goes to the same number-preserving
decoder and part validator without any database cast. Child creation stores
the entries it read in the immutable prefix envelope, each part at the bytes of
its stored part row and the envelope in the stored form
(`runtimecontrol.StoredJSON`); later parent appends,
settlements, compaction or retirement repair never change that stored prefix.

Request End retention references must belong to that request. Completed
outcomes name every declared Tool; failed, interrupted and rescheduled
outcomes may omit a Tool only after its durable result exists. Every unfinished
Tool remains required, preserving custody through final settlement. Selection
changes provider-context eligibility while retaining the original audit events.

### Event-writer and Tool-settlement boundaries

- **Contract.** `WriteEvent` persists one non-result `session_events` row plus an
  event-specific append to the request's Assistant parts in one transaction. Usage,
  transport metadata, raw provider payloads, request ids, and raw attachment
  bytes never project. Opening or resolving an external wait updates
  `session_tool_calls` in the same transaction: the trigger is the tool
  event's `evaluated_permission`. `ask` upserts an approval route with
  `status='pending'` and no decision; `allow` and `deny` upsert
  `status='resolving'` routes with the corresponding decision
  (`applyToolUseBookkeepingTx` in `internal/runtimeapistore/events.go`). An allowed route
  records the execution decision; it does not itself prove execution acceptance
  or a terminal result. A public tool event may
  carry an anchored reasoning prefix. `SettleToolResult` is the sole ordinary
  Tool-result writer, and `SettleMachineCallResult` the writer for a call a
  computer ran; both write through `WriteToolResultTx` in
  `internal/runtimecontrol/tool_result.go`. For an ordinary call the Runtime
  supplies the durable Tool target and one bounded text with its error mark; for
  a machine call it supplies the target alone and the service renders the result
  from the stored record. The service resolves the immutable Tool Call from
  its direct Tool Event/execution facts and appends a separate terminal Tool
  Result paired by call id. The Tool Call is never rewritten. The service derives the
  public result Event and Tool family from those direct facts. The settlement payload is not returned to Runtime.
- **Review records.** `approval_review.decision` and `approval_review.failure`
  are the record of one review (`internal/runtimeapistore/review_record.go`).
  Both hold `type`, `review_id`, `parent_thread_id`,
  `target_model_request_id`, `target_model_tool_call_id` and
  `target_tool_name`. A decision adds `outcome` (`allow`, `deny`),
  `risk_level` (`low`, `medium`, `high`, `critical`), `user_authorization`
  (`unknown`, `low`, `medium`, `high`) and `rationale`; a failure adds
  `failure_kind` (`timeout`, `parse_failure`, `runtime_failure`) and
  `message`. Every field of the kind is present and not empty, and no other
  field is. The write's `runtime_write_id` is `rwrite_<review_id>_decision` or
  `rwrite_<review_id>_failure`, and it names no model request. A record that
  breaks one of these is `InvalidArgument`. The record is written in an
  internal reviewer thread whose parent is the `parent_thread_id` it names;
  any other thread is `FailedPrecondition`. Both are refused before anything is
  stored. The stored event is `internal`, so no list and no stream serves it.
- **Reviewer threads.** A model request of the kind `approval_reviewer` starts
  only in a reviewer thread. A reviewer thread declares one kind of call: an
  `exec_command` on the route `machine_tool` whose decision is
  `{"type":"always_allow"}`, on a request of the kind `approval_reviewer`.
  Every other declaration in a reviewer thread is `FailedPrecondition`.
- **Tool relation.** Every Tool event writer stores its relation in scalar
  `session_events` columns derived, together with the payload and projection,
  from the one validated fact it is writing. A Tool Use or MCP Tool Use row
  carries `model_tool_call_id`, and `WriteEvent` inserts it once with its
  complete projection. An ordinary or MCP Tool Result carries
  `tool_use_event_id`, the event ID of the Tool Use it answers; its public
  payload names the same event as `tool_use_id` or `mcp_tool_use_id`. The
  Thread-scoped unique call-ID index is the only call-ID
  admission check: reusing a call ID in the Thread, including after
  compaction, returns `AlreadyExists`; another Thread may use it. No
  declaration reads message history. Every result, interrupt, settlement,
  context and child-control association joins on `tool_use_event_id` within
  its workspace, Session and Thread. Tool declaration validation already rejects an unpaired
  surrogate escape or a number beyond float64 range in the provider input,
  which is the execution input unless a distinct provider input is declared.
  Values that pass it but PostgreSQL JSONB cannot store fail the Tool Use
  storability CHECK at the declaration INSERT: escaped U+0000 in either input
  or the MCP server name, an unpaired surrogate escape or a number outside the
  PostgreSQL numeric range only in an execution input that has a distinct
  provider input, and in either input a nonzero number whose magnitude is
  below that range. Both rejections return `InvalidArgument` and write
  nothing. The CHECK exists because other readers still cast Tool Use payloads
  and projections to JSONB; assistant text, reasoning and Tool Results carry
  no such requirement.
- **Agent mail identity.** `agent.thread_message_sent` and
  `agent.thread_message_received` carry the mail text verbatim; a completion
  mail is the sub-agent's final answer, which may contain U+0000. Each writer
  stores the envelope identity (delivery, source and target Thread, source
  Tool Use) in the mailbox row's `mail_*` columns, and a child's lineage in its
  `session_threads` row; every mail lookup, join and index uses those columns; a reader
  that needs the message decodes the payload in Go and never casts it to JSON
  or JSONB.
- **Event feed.** Every feed-producing writer inserts its event through
  `sessioneventwrite.InsertInitialTx` after taking its existing Session
  mutation serialization: one reserved value of the change identity, one
  complete event INSERT at revision 1 with both stream positions set to that
  value, and one matching revision-1 change at the same position. The writer
  issues no follow-up UPDATE of the row it just inserted. Because the value is
  reserved after the Session serialization, a waiting writer on another Thread
  commits at a later position and a reader cursor never skips it; a
  rolled-back writer leaves a legal gap. `CommitInputs` marks committed inputs
  processed through `sessioneventwrite.RecordProcessedRevisionTx`, which keeps
  the insert position and records revision 2 at a newly reserved position; only
  such a later revision moves `latest_stream_position`. The task
  notification remains the one event without a feed change.
- **Lifecycle.** `WriteEvent` is idempotency-keyed by `runtime_write_id`; the attached
  reasoning set folds into the request hash. `agent.message` and `agent.thinking`
  additionally require the Gateway-supplied `preallocated_event_id` (`evt_`
  followed by 32 lowercase hexadecimal characters) and model-request identity.
  That ID participates in the declaration digest and is returned unchanged on
  commit or exact receipt replay; it is forbidden on all other declarations.
  Missing or malformed identity fails before receipt lookup. New text and
  thinking require one durable request Start and no End; an exact pre-End
  receipt may still replay after End under the existing binding fence.
  Event IDs are globally unique. A collision returns a bounded conflict and
  rolls back the event, stream change, context append and receipt together,
  without returning the existing event or choosing a replacement ID. The service
  assigns event IDs for other event types and all database sequences.
  `SettleToolResult` hashes its
  bounded outcome under the Tool Use identity. Runtime updates
  hot state from the stored result the answer carries. An unknown transport
  result retries the same frozen declaration and receives the duplicate
  variant with the same stored result. `SettleToolResult` is keyed by the
  durable Tool Use and returns only `committed`, `duplicate`, or `stale`; cold
  recovery reads the resulting durable Event and projection directly.
- **The end of a script that the Runtime watched.** `SettleScriptCompletion`
  stores the output of a script that ended with no `execute` or `wait` of the
  model observing it. It judges in this order: `stale` for a binding that is
  not current; `duplicate` with the stored entry for a repeat, and
  `AlreadyExists` for another output of the same script; `FailedPrecondition`
  for a script the thread does not have; `already_closed` for one that is no
  longer `running`; `left_to_interrupt` while the thread's interrupt is not
  committed; `FailedPrecondition` for a script with no cell or with an
  `execute` or a `wait` that has no result, whose own result tells the end.
  Otherwise one transaction closes the script with the cause `ended`, writes
  one internal `runtime_notification` event and one `session_messages` row
  under the key `script_completed:<execution ID>` with the output's texts and
  resolved images, and the receipt, and answers `committed` with that entry.
  The texts are fitted to the 524,288 bytes of a stored result as those of
  `SettleToolResult` are; an end whose texts that are kept whole pass that
  bound alone is refused with `InvalidArgument` and stores nothing, and the
  Runtime, which tells at most 32 images, sends none. The list of the script's
  calls closes an end that is marked as an error or says `failed` or
  `terminated`.
  The receipt has the operation `settle_tool_result` and the source kind
  `settle_script_completion`, keyed by the execution ID, so it stands apart
  from the receipt of a Tool Use. `AppendRuntimeNotification` refuses a key
  with the prefix `script_completed:`. No open run is required: a script may
  end while its thread rests `requires_action`.
- **Invariants a replacement must preserve.** Event and message declaration are atomic;
  the declaration class is whitelisted by event type; a replay is byte-identical or a
  fatal conflict; no double-count on replay; per-request stable-reasoning
  byte/part budgets roll back the enclosing transaction when validation fails.

### Settlement transaction

- **Contract.** `WriteRequestEnd`, `FinishIdle`, and `CommitRuntimeTermination`
  are the request/model-usage and idle/terminal writers. `WriteRequestEnd`
  inserts the request-end span, inserts request usage detail idempotently, and
  updates `sessions.usage` only when the detail insert wins. It may append the
  request's final not-yet-durable Assistant members and then seals the existing
  assistant projection without replacing its owning event. Its closed result
  distinguishes ordinary and rescheduled commits and returns only
  service-assigned facts with an immediate caller. The end of a
  `compaction_summary` request stores no Assistant message. It may carry the
  summary the reply gave (`sync_summary`), which is stored as the Thread's
  `sync` summary in the same transaction and refused while the Thread holds
  another stored summary, except on a reviewer thread: no Runtime loads a
  reviewer's summary again, so the one its Thread still holds was never
  swapped in and is voided as `swap_failed` first; or a `turn_error`, which
  ends the turn and commits
  the inputs the request's start counted (`counted_input_ids` on the end must
  name the same inputs or none); or a reschedule, which spends the summary's
  own retry budget. A summary, a turn error and a reschedule exclude each
  other, and an agent's request carries neither a summary nor counted inputs.
  A summary changes the selected context window only when `CommitCompaction`
  swaps it in, and never removes historical Tool identity events.
  A no-content end still commits the request boundary so a stale custodian
  cannot continue merely because there is no assistant projection.
  An interrupt received while the request is open carries only its admitted
  source envelope. The service derives and terminalizes the locked unfinished-Tool
  census in the nested input transaction. The response carries only the
  operation-specific interrupt Tool outcomes needed by the caller, and the
  stored entry that says the reply was cut (`cut_reply_entry`) when that end
  appended one; the caller reads the rest of the interrupt's receipt with a
  `CommitInputs` under the same interrupt identity, which answers the stored
  receipt.
  A write that the thread's interrupt refuses answers `refused_by_interrupt`,
  with nothing written, in place of a status, and the caller stops writing and
  closes its run with that interrupt. `WriteEvent`, `WriteRequestEnd` and
  `FinishIdle` hold that answer. The writes refused are the start of a model
  request while the interrupt is delivered and not committed, and a request
  end that settles an interrupt which is no longer the thread's barrier
  ([interrupt custody](../../../internal/runtimecontrol/README.md#interrupt-custody-interruptgo));
  an event, a request end and an idle of the run are otherwise committed. A `CommitInputs` that commits context answers the
  entries it stored (`committed_entries`), on the commit, on its repeat and
  in a paged receipt, read from the context rows in the answering transaction
  and stored nowhere a second time.
  The reschedule leg increments the thread row's attempt counter and writes rescheduled
  status only when the ceiling admits. A completed end of a request that is no
  summary sets `provider_attempts` to 0 in the same transaction
  (`runtimecontrol.EndModelRequestTx`), so each reply of a turn has the whole
  budget. Private `LoadContext` direct facts pair
  that accepted attempt with the effective deadline from the request-end receipt
  and identify the request's Assistant message sequence; Runtime consumes those
  identities before constructing provider-visible entries. `FinishIdle` writes
  the thread's idle event in one transaction.
  Each transaction that changes a thread's status — `WriteEvent` of a
  running event, `FinishIdle`, the reschedule leg of `WriteRequestEnd` and a
  child's close, for every role — ends by calling
  `runtimecontrol.RefreshSessionStatusTx`, which alone moves the Session
  between `running` and `idle` and writes the Session's own
  `session.status_running` and `session.status_idle` on the primary stream.
  The main thread's status events carry its thread and stay on its thread
  stream.
  `CommitRuntimeTermination` accepts only the live loop's current-thread
  declarations under the open durable-turn identity. A sub-agent declaration
  persists local failure and completion mail; other child roles persist local
  failure without mail. A Main declaration additionally
  closes every non-terminal sibling's open request and Tool Use from durable
  evidence, marks those children terminated, and terminates the Session in the
  same transaction. The response returns only the declaring Thread's
  database-assigned stamps.
- **Child creation authority.** Runtime interprets `spawn_agent` and declares
  the child metadata plus the bounded initial prompt once, together
  with the exact ordered durable parent Message references selected from
  public `fork_turns`. A task name is 1 to 128 characters of valid UTF-8,
  whatever its bytes, as the tool's definition tells the model
  (`validActorTaskName`). An initial prompt and the content of
  `DeliverInterAgentMail` are valid UTF-8 of at most 2 MiB that is not empty
  and not all white space (`validAgentMailText`), and that, encoded as the
  inbox row's content, fits one 4 MiB command with the widest IDs such a
  command can carry (`runtimecontrol.AdmittedAgentMailFitsOneDelivery`,
  checked as the custody is born in `BirthAgentMailCustodyTx`); a mail that
  does not fit is refused `InvalidArgument`, which the Runtime gives the
  model or the script as `The tool call was not executed.`, so no mail is
  admitted that cannot be sent to the Runtime. The text is stored and
  handed to the child as it was given, with the white space and the
  newlines at its ends. The Runtime refuses a prompt or a message of white
  space only when it judges the call, so this refusal is met only by a
  caller that did not.
  `CreateSubagentThread` verifies the exact public executable Tool route, live
  parent scope, reference custody and bounds, and source-event
  idempotency without parsing Tool business arguments. The Tool Use may belong
  to an open provider request: The service snapshots exactly the referenced Messages
  before its durable Assistant boundary and commits the
  child, immutable prefix, first-mail sent/received Events, the target's Inbox
  row, and minimal child-identity operation receipt in one transaction. Exact replay returns that
  committed lineage without requiring the route to remain executable or
  rereading later parent Message growth; a new Tool Use identity still crosses
  task-name uniqueness rather than aliasing the earlier receipt.
  The Tool Use may be a call of a script. Its boundary is then the Assistant
  Message of the request that made the script's `execute` call, and
  `CreateSubagentThread` and `DeliverInterAgentMail` answer `script_outcome`
  in place of `result`: the object `{task_name, session_thread_id, status:
  "delivered"}`, stored with the call and answered again by a replay. The
  call's `agent.tool_result` holds the text a reply's call is given.
- **Child-control authority.** Runtime resolves `task_name` and declares the
  exact direct public subagent plus interrupt/close action (or resume target).
  the service checks the route capability and parent-child ownership mechanically;
  interrupt targets only the declared child, close freezes that child and its
  descendants, and resume targets exactly that child. An accepted interrupt or
  close stores one control row for each target (`internal/runtimeapistore/child_interrupt.go`):
  a mailbox row of kind `interrupt_control` with the command's
  `control_operation_id`, `control_action`, the target's `control_disposition`
  and the asking call in `control_source_tool_use_event_id`. A target that
  needs a delivery gets the row `queued`; any other target, and every
  approval reviewer below the child, gets it `committed` in the same
  transaction. A target that a close already addresses answers `closing` and
  nothing is written. The command is done when every one of its control rows
  is finished, and that is the whole of a close: the commit of the close's
  interrupt (`internal/runtimecontrol/child_commands.go`) stores the child
  `closed_for_runtime` in the transaction that commits its control row, parks
  each task notification of an announced background command that no run took,
  cancels every other input no run took, and moves the child's drive report
  to the main thread; its receipt says `thread_closed`. A task notification
  that the child's open run took is committed with the other inputs of that
  run. An interrupt that does not close leaves the child's task notifications
  as they are. `AwaitChildInterrupt` has no time limit and holds neither a
  transaction nor a lock while it waits: it registers for the notice of the
  asking call, reads the targets' rows, and waits for the next notice, which
  every writer that finishes a control row sends. `MarkChildThreadActive`
  stores what a resume did in a `resume_control` row that is `committed` when
  it is written (`resumed`, `already_active`, `preserved_failed` or
  `preserved_terminated`); a resume row is no interrupt, so the load of the
  child gives the order of its last committed `interrupt_control` row alone
  and an approval accepted before the resume is taken after it; the row is
  written in the transaction that reopens a closed child and
  queues its parked task notifications again; only the reopening of a closed
  child counts against the limit of open sub-agents
  (`TETRAL_AGENT_CONTROLLER_MAX_OPEN_SUBAGENTS`, default 3), which a creation
  reads under the same Session lock, and at the limit it answers
  `limit_reached` with nothing written. A repeat of the admission, of the
  resume and the wait for the command read the command and its targets from
  these rows, and the root target is the one whose parent is the asking thread;
  the declaration digest is derived from the rows again, without requiring an
  executable route or decoding the source Tool input again. The
  `thread_interrupt_completed` or `thread_interrupt_stale` log of a committed
  interrupt (`logCommittedThreadInterrupt`) reads its identity from the mailbox
  rows after the commit transaction, so it cannot change the result or a retry.
- **Lifecycle.** At most one terminal end per `model_request_id` (Runtime close and
  repair close both check inside the transaction, serialized on the start-row
  lock; a divergent loser is rejected and cold-recovers the durable winner). `FinishIdle` and
  `CommitRuntimeTermination` are idempotent on the database-named durable turn:
  declaration-and-close or nothing. A live child loop supplies its errored
  completion-return envelope in that transaction. A Main terminal declaration
  derives sibling closeout only from already durable requests and Tool Uses;
  it never invents sibling model content or completion mail. Once a custodian
  is mechanically gone, the retirement and cleanup repair paths own the
  postmortem closeout.
- **Invariants a replacement must preserve.** The request-end transaction is
  the sole provider/model-usage writer; cumulative usage never double-counts; current-thread live closeout is
  atomic, and postmortem writers remain disjoint from live loop authorship.

### Summary writes

A thread's summary request is a model request of the kind
`compaction_summary`. A turn either waits for it (it is then started with
`WriteEvent`, which stores the inputs the Runtime counted into the context as
`counted_input_ids`, and ended with `WriteRequestEnd`), or the thread goes on
working while it runs (a background request, which no event starts). A
reviewer thread has no background request. Since no row shows an open background
request, the start of each request of a turn says in
`background_summary_open` that one starts beside it (`true`) or none is open
(`false`), and leaves the field out while one runs on; the end of each background request clears it
([runtimecontrol](../../../internal/runtimecontrol/README.md#unfinished-work-session_unfinishedgo)).

- `StoreSummary` stores a background request's summary as the Thread's one
  stored summary, with the request's identity, times and usage, and writes no
  event and no request row. It answers `stored`; `duplicate` for the same
  request again; `summary_exists` when the Thread holds another stored
  summary, of either path. A request identity that a request row, an event or
  another Thread's summary already uses is `FailedPrecondition`.
- `CommitCompaction` swaps the stored summary of the named request in, in one
  transaction. It counts the parts of the entries the summary covers (the
  Thread's own entries from its latest `compaction` entry through
  `covers_through_sequence`, and the entries a forked child inherited that no
  swap has consumed) and answers `entry_changed`, with nothing written, when
  the count differs from the summary's `covered_parts`. Otherwise it appends
  the `compaction` entry with the text the Runtime rendered, consumes the
  inherited entries, writes `agent.thread_context_compacted` on the Thread's
  own stream, sets the Thread's `background_summary_failures` to 0, marks the
  summary `swapped`, and for an agent's thread replaces the stored prompt at
  the next `prompt_version` (`conflict`, with nothing written, when the
  Thread's prompt is not at `expected_prompt_version`; a reviewer thread's
  swap carries no prompt). A background summary's request row and spans are
  written here, once. The answer carries the entry's sequence and the
  failures the Thread had before the swap; the same swap again answers
  `duplicate` with the same two values. A void summary is
  `FailedPrecondition`.
- `VoidSummary` gives a stored summary up for `entry_changed`, `swap_failed`
  or `kept_part_too_large`. For a background summary it writes the request
  row and spans once and, for the first two reasons, adds one to the Thread's
  `background_summary_failures`. A void for `entry_changed` of a `sync`
  summary may carry a `turn_error`: it then ends the turn as a failed summary
  request's end does and commits the inputs that request's start counted. It
  answers the Thread's failures, on the void and on its repeat; a swapped
  summary is `FailedPrecondition`. The reason `unfinished` names no stored
  summary: the Thread leaves the Runtime's memory while a background request is
  open, and nothing but the note that it is open is cleared.
- `RecordModelRequestSpans` writes the request row and spans of a background
  request that produced no stored summary, once. With `attempt_failed` it
  adds one to the Thread's `background_summary_failures`; a repeat adds
  nothing, and a repeat that says `attempt_failed` for a request recorded
  without it adds the one failure, once.

Every write that makes a background request's row adds that request's usage
to the Session's usage in the same transaction. The loss of a Runtime ends an
open summary request as `runtime_lost`: an agent's thread spends one of the
summary's retries and, when none is left, ends its turn and commits the inputs
the request's start counted; a stored summary stays stored, and the Runtime
that loads the Thread finds it in `LoadContext` (`stored_summary`, beside
`background_summary_failures`, the path of the latest swap and the committed
inputs of the open run).

### Incremental Assistant members and stable reasoning

- **Contract.** `WriteEvent` appends only newly completed Assistant members.
  A text or Tool Use event may carry preceding reasoning or step-boundary
  members in the same ordered append; later writes never resend them.
  `SettleToolResult` independently names one durable Tool Use and appends its
  separate terminal Tool Result without mutating the earlier Tool Call. A
  successful `WriteRequestEnd` may append an otherwise
  unanchored reasoning/step suffix before sealing the request. Runtime declares
  the ordered parts; The service assigns durable message and event identities,
  sequences, and timestamps. A stored
  tool result is `{type:"tool_result", modelToolCallId, output}`, with
  `isError: true` on a result that is an error and no such member otherwise. Its
  `output` is one text, or a list of `{type:"text", text}` and
  `{type:"media", attachmentRef, mimeType}` parts; the output bound counts the
  text alone. The text of an error result that a tool other than a script
  declares is refused when it reads as a diagnostic (a credential, a
  connection string, a URL, a temporary path, among others). A script's
  result is held to no such check: its texts are what the script wrote and
  threw, data of the model's own, and its error mark only says the script
  failed. The result of a script (a call of the route `script`, `execute` or
  `wait`, with or without `script_state`)
  declares a picture as `{type:"media", attachmentRef}` alone: the settlement
  takes the media type and the size from the Session's stored attachment
  (`ResolveResultMediaTx`), and writes a reference that is no identifier, holds
  a zero byte or names no stored picture of this Session as the text
  `[image not found]`. A call that an
  interrupt, the turn's end or an archive closes
  holds an error result whose text says either that the call took no effect or
  that it may have run. The settlement answer returns the stored result, and the
  Runtime places that result in its context.
- **Storage.** The Assistant message of a model request is a small header plus
  immutable `session_message_parts` rows. Every append, whether a declaration,
  repair, request-end suffix or Tool settlement, goes through the shared
  `runtimecontrol` append primitive under the caller's existing fences: it
  locks the header without reading content, validates only the new delta,
  inserts the new parts at the next contiguous indexes with one statement and
  advances the header counters once. Each part is stored in the form its bounds
  measure, the `JSON.stringify` form (no HTML escaping, separators restored,
  `runtimecontrol.StoredJSON`), so its stored bytes are the bytes that were
  bounded, and it is never read back, re-encoded or rewritten by a later append,
  so escaped U+0000, large integers, signed zero and exponent spellings survive
  settlement unchanged. A rolled-back append leaves its indexes for the next
  commit; replay appends nothing; no second message or sequence is allocated.
- **Budget.** `MaxStableReasoningPartsPerRequest` (16) and
  `MaxStableReasoningBytesPerRequest` (2 MiB) are one budget charged against
  the header's reasoning counters, not per append. Each reasoning part is
  charged once when it is admitted: its UTF-8 text bytes plus its metadata in
  the transported `JSON.stringify` form (no HTML escaping, separators
  restored), absent metadata counting as `{}`. Declarations and request-end
  suffixes are checked cumulatively and rejected with
  `InvalidArgument` past either cap; Tool results add nothing; the database
  repeats both caps. Reasoning remains only in its provider-visible context
  member; The service does not create a second audit projection.
- **Invariants a replacement must preserve.** Each append and create is atomic,
  positional, and idempotent under its owning operation key. Tool settlement
  is independent of prior reasoning, text, and sibling Tool Uses. Replay must
  return the operation-specific result; a changed declaration conflicts.
- **Failure behavior.** An error or rescheduled request end carries no new
  Assistant append. Every member already acknowledged by its owning
  `WriteEvent` remains durable audit history. The service returns that direct Message
  plus Request/Tool facts; Runtime alone decides provider eligibility, excluding
  failed text while retaining exact terminal Tool Call/Result pairs and holding
  nonterminal Tool ownership privately. Request-local fragments still buffered
  in Runtime memory are discarded. Retirement remains stricter: an abandoned open
  draft is excluded unless reconciliation completes the exact Tool Call/Result
  repair pair.

### Tool result wait

- **Result wait.** `AwaitToolCall` blocks on wake hints from the
  `tetral_tool_execution_result` channel (see States & lifecycle) for a
  machine-bound call or `write_stdin`, with reconnect catch-up instead of
  periodic queries, and sets no deadline: it answers `settled`, with no record,
  for a `terminal_unconsumed` row and `FailedPrecondition` for a `consumed` one,
  and when its RPC breaks the Runtime calls again.
  The stored row — its identity match, terminal state,
  and result JSON validity — remains the only acceptance authority.
- **Result write.** `SettleMachineCallResult` renders a `terminal_unconsumed`
  row's record into the result the model reads, writes the public result Event
  and the history entry, sets the row `consumed` and clears its record in one
  transaction, and counts the result in
  `tetral_agent_controller_machine_call_results_total` by tool and outcome. A
  repeat for a `consumed` row answers the stored result. A call that is not
  settled, or holds no machine call row, is answered `FailedPrecondition`; a
  scope that lost the Session is answered `stale`.

### Machine-bound tool calls

- **Contract.** `AdmitToolCall` takes a call of `exec_command`, `edit` or
  `view_image` for a Session computer, its tool input already mapped by the
  Runtime (without `computer_id`, `sandbox_permissions` or `justification`),
  its complete sandbox policy and its visible limits, which lower the text the
  tool's reports show per stream; an unset limit keeps the tool's default. It
  checks the scope, the
  process and the durable route (`resolving`,
  `allow`, route capability `machine_tool`) as every service-owned executor
  does; a retired process may still replay an admission it recorded, which is
  answered `duplicate` before any effect. An interrupt of the thread that is
  accepted and not committed does not hold the call back. It then calls
  `runtimecontrol.AdmitToolCallTx` in the same transaction,
  within `TETRAL_AGENT_CONTROLLER_ADMISSION_TIMEOUT_MS`. The outcomes are `admitted` and
  `duplicate` with the call's `task_id`, `too_large` naming the limit exceeded
  and the size in bytes (input over 4,194,304 bytes, instruction metadata over
  65,536),
  `computer_not_attached` and `stale`. An identical replay is `duplicate`; a
  different call under the same tool use is `AlreadyExists`; a top-level
  `computer_id`, `sandbox_permissions` or `justification` in the input, or an
  invalid policy, is `InvalidArgument`. A persistent computer without an online
  connection, and a reviewer thread's call to a computer without one, settle
  at once as not executed (`computer_offline`). A failure that asking again
  may meet is `Unavailable`: a changed route, a transient database failure
  (`dbconnect.Transient`) or another admission of the same call that stored
  its row first, which the next attempt answers `duplicate`. Any other failure
  of `AdmitToolCall`, `AdmitToolControl` or `CancelToolCall` is `Internal` and
  writes the ERROR record `runtimeapi.machine_call.failed` (`internal_error`)
  with the operation, Session, thread and tool use. Neither admitted or sent
  anything.
- **Controls.** `AdmitToolControl` admits a `write_stdin` (route capability
  `machine_control`) for a `task_id` admitted in the Session
  (`InvalidArgument` otherwise). `chars` over 32,768 bytes or a `tool.stdin`
  over 262,144 bytes is `too_large`. A control for a command that has ended
  with a stored result settles at once from that result and is not sent
  ([how](../../../internal/runtimecontrol/README.md)). A nonempty write gets
  the task's next `write_seq`. It is sent on the task's recorded connection
  while that is still its instance's live connection and the instance is still
  the computer's current one; otherwise it settles not executed
  (`connection_ended`).
- **Turn-end cancel.** At a turn's normal end the Runtime calls
  `CancelToolCall` for each machine call of the thread still waiting for its
  result. A call never sent ends not executed (`cancelled_before_start`); a
  sent one gets its task's single `tool.cancel` and settles as an unknown
  outcome; a `write_stdin` gets no `tool.cancel`. The RPC does not wait for
  the cancel's reply. At an interrupt the service's closeout does the same with
  cause `interrupt` for each such call that is not consumed, writes its
  result event (`runtimecontrol.CloseOutCallTx`) and consumes the row; a call whose
  running report the Runtime has not committed also gets its `tool.cancel`.
- **Reviewer call closeout.** `CloseOutApprovalReviewerCall` ends one call of a
  reviewer thread when the Runtime does not know whether its admission
  arrived. The service decides from the rows the call left, in one
  transaction under the caller's current binding
  (`CloseOutCallTx` in `internal/runtimecontrol/call_closeout.go`). A call with
  a machine call row gets the turn-end cancel and the write of its result: a
  call that waited for its computer ends not executed, a sent one gets its
  single `tool.cancel` and an unknown outcome, and one that reported its end
  keeps that result. A call without the row gets the result that it took no
  effect, and an admission that arrives later is `FailedPrecondition` and
  sends nothing. A call that already has its result is answered with the
  stored result and nothing is written. A caller that no longer holds the
  Session is answered `stale` and nothing is written. A call of a thread that
  is not a reviewer thread is `FailedPrecondition`.
- **Local MCP.** `ListLocalMcpTools` answers, under the Session's current
  binding (`stale` otherwise), the stored tool list of each named server that
  the current instance of each attached computer reported, ordered by
  computer and server; a computer without a current instance and a server its
  instance did not report give nothing. It reads in a read-only transaction
  and asks no device. The answer is a page: lists are added while their
  encoding stays within the 4 MiB command bound less a 4,096-byte reserve,
  and a page holds at least one list, so the largest report, 4 MiB, travels
  alone; when lists are left, `next` names the computer and server of the
  page's last list, and the caller asks again with it as `after` for the
  lists that follow it in that order. The Runtime reads this RPC with the
  32 MiB attachment bound, so any page fits, however many computers a
  Session holds. `AdmitToolCall` with the tool `mcp` takes a script's call
  of a local server's tool, declared with the route `machine_mcp`, its input
  exactly `{server, tool, arguments}`, with no policy and no limits; it reads
  no list. It answers `too_large` with the limit `arguments` (65,536 bytes of
  compact arguments), `instruction` (131,072 bytes of the whole `mcp.call`) or
  `metadata` (65,536); a call whose server, tool, computer or arguments are
  not the ones its tool use declared is `InvalidArgument`, with no row and
  nothing sent; otherwise it routes the call as an `exec_command`.
  The list is checked at each release, and `SettleMachineCallResult` writes
  one `agent.mcp_tool_result` and answers the call's `script_outcome`
  (`internal/runtimecontrol/README.md`, a local MCP call).
- **Cold start.** A request that admission creates starts the computer's
  `request` phase after commit; each preparation it issues starts `prepare`.
- **Observability.** Admission is the span `tool.admit` in the turn's trace;
  the dispatch record keeps that `traceparent`, which its instruction carries.

### MCP durable claim/commit idempotency

- **Contract.** MCP tool calls (`internal/runtimeapistore/mcp.go`,
  `internal/runtimeapistore/mcp_result_read.go`)
  are backed by this service because the mcp-connector owns no writable Tool Result store. `Claim
  McpToolResult` replays a stored result on hash match, fences concurrent
  execution with a leased reservation, or admits execution; it answers `stale`
  for a call whose row was ended without a result (below). `CommitMcpTool
  Result` carries the server's `CallToolResult` without `_meta` as
  `result_json` and its images in `inline_media`, in the order in which their
  blocks stand in `content`. Each image's block (an `image` block, or the
  `resource` of a blob resource) stands in `result_json` in its final shape with
  an empty `attachment_ref`. The commit is refused with `InvalidArgument`, and
  stores nothing, when the number of images differs from the number of such
  blocks, when an `image` or `audio` block still holds `data` or a resource
  still holds `blob`, when a block's `attachment_ref` is not empty, when an
  image is not `image/png`, `image/jpeg`, `image/gif` or `image/webp`, names
  another type than its block's `mimeType` or has bytes of another type, or when
  the images together pass 10,485,760 bytes. Before its transaction the commit
  uploads every image to the image store (`internal/imagestore`, `Upload`); in
  the transaction it stores each image's row (`Store`), writes the row's
  reference and the size of the stored bytes into the block of the same
  position (`attachment_ref`, `size_bytes`), stores that completed result
  (compact JSON, keys in sorted order) and answers it in `committed`. A failed
  upload, a failed transaction and a transaction that stores nothing release
  every upload it made (`Release`), so no blob of it stays; the entry of an
  upload whose put failed is left to the collection. A repeat of the commit by
  the same claim answers `duplicate` with the stored result and uploads
  nothing. A commit for a row that is `stored` or `consumed` without its
  receipt, or for another claim than the row's, answers `stale` and stores
  nothing. `RelinquishMcpToolResult` deletes only the named in-flight claim
  and records the operation for lost-ACK replay; it returns stale without
  changing stored results or a different active claim.
- **The Runtime's read.** `ReadMcpToolResult` answers, only under the
  Session's current binding (`stale` otherwise, as every call of the Runtime),
  `stored` with the completed result while the call's `mcp` row is `stored`, or
  `consumed` with a result, and `none` for no row, an `in_flight` row and a row
  ended without a result. It reads in a read-only transaction: it claims
  nothing, changes no row and closes no script.
- **Lifecycle.** Each Connector execution attempt creates a `claimId`.
  Same-claim replay renews its lease; a different unexpired claim returns
  in-flight; expiry admits a new `claimId` takeover. Commit and relinquish both
  fence the exact active claim, whose terminal lifetime ends only when its
  result is committed, it is explicitly relinquished, it is replaced after
  lease expiry, or the call's result is written. The active claim is stored as
  `mcp_claim_id`; no generic request
  identity aliases this ownership. The service compares the normalized input hash against the durable
  Tool declaration internally; the hash is not executor ownership and is not
  returned as a claim handle. At most one result is ever persisted.
- **The result write.** `SettleToolResult` for a remote call writes
  `agent.mcp_tool_result` and sets the `mcp` row `consumed` in one
  transaction (`runtimecontrol.SealMCPToolResultTx`). For a `stored` row the
  event holds the stored result, also when the Runtime sent a thrown text, and
  the answer's `script_outcome` carries it as `data_json`. For an `in_flight`
  row the event holds the Runtime's thrown text with `is_error: true` and the
  row becomes `consumed` with no result, which ends the claim: a later commit
  answers `stale`, a later claim answers `stale`. For a call with no row
  (relinquished or never claimed) the event holds the thrown text, no row is
  inserted, and a later claim is refused (`FailedPrecondition`) and starts no
  call. A repeat of the settlement answers `duplicate` with what the first
  answered. The script's closeout seals a remote call the same way
  (`internal/runtimecontrol`).
- **Invariants a replacement must preserve.** The mcp-connector never writes the
  attachment store — the service is the sole writer, and attachment creation cannot
  be split from commit by a crash. Persisted results carry text, metadata, and
  `attachment_ref` capabilities only, never raw or base64 media. Relinquish is
  for an attempt known not to have committed; an ambiguous commit outcome never
  relinquishes, and a stored or consumed result or another active claim answers
  it as stale and stays authoritative. A replay of a completed claim needs only
  the receipt proof; a new claim or a renewal also needs current process
  authority on that proof. When a concurrent commit won the result after an
  invocation made its uploads, those uploads are released and only the stored
  result's references are authoritative.

## What it owns

The platform's widest writer surface, every row keyed by `workspace_id` and
idempotent: runtime-side `session_events` and the `session_messages`
projection with its `session_message_parts`; `session_model_requests`; `session_tool_calls`; `session_background_tasks`;
`session_runtime_inbox` (Runtime commits and interrupt receipts); the usage columns of the request rows
and the `sessions.usage` projection;
the collection of expired `session_attachments` rows, past-due
`session_attachment_uploads` entries and their blobs;
the turn state of `session_threads` (run, attempts, retry time, stop reason);
`session_runtime_tool_results` (including the `tool_kind = mcp`
claim/stage/consume lifecycle); `session_runtime_status` (the binding columns, and the Session's running/idle
change through `runtimecontrol.RefreshSessionStatusTx`)
and the runtime-side writes on `session_threads` (child lifecycle; public
archive admission stays with api). Through its RPCs it also writes the
event change-log rows that ride every public
event write, and, for machine-bound tool calls through `internal/runtimecontrol` and
`internal/computer`, `session_tool_dispatches`, the computer's request and
preparations, and the tool instructions in `connection_instructions`.

Boundaries it does not cross: no hot loop state (no run slots, fibers, or
provider streams); no provider lowering, credentials, or model calls; no public HTTP termination; and cleanup
never deletes durable history.

## Records

Image-store attachment GC logs INFO `runtimeapi.attachment.gc_completed` with
`attachment.deleted` and `attachment.failed` for every successful pass, including
an empty one. Deletion failures log WARN `runtimeapi.attachment.gc_partial`; a failed
scan logs ERROR `runtimeapi.attachment.gc_failed`.

A child's interrupt or close whose call already holds its result is refused
and recorded as the other writes of a sub-agent call record theirs: WARN
`actor_boundary_rejected` with the status as `reason`. Its admission
(`AdmitChildInterrupt`) is answered `FailedPrecondition` "durable Tool route
already holds its result", writes nothing, and is recorded with `operation`
`admit_child_interrupt`, the call as `operation.id` and `phase` `admission`;
its wait (`AwaitChildInterrupt`) is answered `FailedPrecondition`
`child_control_source_terminal` and recorded with `operation`
`await_child_interrupt`, the control operation as `operation.id` and `phase`
`delivery`. Both are expected: the Runtime does not cut an admission it began,
and its cancel of a wait can arrive after the wait's next read, so either can
reach the service after an interrupt of its thread committed and gave the call
its one result. A refused admission takes no effect; a refused wait follows an
admission whose command was written, and the call's result says it was
accepted. A request missing a field, or naming a malformed target or an unknown
action, is recorded WARN at `phase` `validate`; an admission whose source
identity is malformed, and a wait from a caller that is not the Session's
Runtime, are refused with no record. Any other failure of the admission or the wait, a missing route, a
route of another capability and a missing census among them, is recorded ERROR
`thread_control_failed` with its `stage`.

## Testing

The stores are tested on a real PostgreSQL in `internal/runtimeapistore` and
`internal/runtimecontrol`; the paths through the whole system are the tests
of [integration](../../../integration/README.md), and the calls nobody drives
yet are listed in [Agent Controller's README](../README.md#paths-not-yet-proven).
