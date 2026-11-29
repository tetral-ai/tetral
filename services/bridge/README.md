# bridge

## Responsibilities

Agent Runtime Bridge is the runtime's durable half. Every fact the agent
loop needs persisted crosses exactly one boundary — a Bridge RPC — and
each durable-write RPC commits its result in one PostgreSQL transaction;
read-only resolvers are the exception. Some write RPCs also open separate
short transactions around that commit: an interrupt
`CommitInputs` reads its request event for its log after commit,
and `WriteRequestEnd` reads its request start in a read-only transaction before
writing. Only the MCP `Claim`/`Commit` pair
uses a connector-side leased reservation before its refs-only result commit.
The Runtime Pod
holds hot state only and mutates it after the Bridge ACK; nothing the pod
holds is ever the source of truth, so a lost pod loses no durable fact.
Tenant isolation is structural: durable rows carry `workspace_id`, reads and
mutations enforce workspace scope, and every caller presents a signed principal binding that Bridge
verifies before any read or mutation. Bridge runs as an independent Deployment and ServiceAccount, with one
`bridge-api` process (`cmd/bridge-api`). It serves Runtime and executor-facing
RPCs and owns its database pool, execution-result listener and attachment GC.
[Job Runner](../job-runner/README.md) independently consumes runtime-facing Queue
jobs and owns binding declaration, delivery, loss repair and Session cleanup.
Each process has its own credentials and shutdown lifecycle. Bridge
owns no provider lowering, no model calls, and no public HTTP; it never deletes durable history.

## States & lifecycle

### Process lifecycle

Bridge exposes authenticated gRPC plus health and metrics HTTP. Startup validates
process diagnostic controls and database schema/runtime role before constructing
business listeners and clients. Protected PostgreSQL and Blob clients require
`TETRAL_DATABASE_TLS_CA_PATH` / `TETRAL_DATABASE_TLS_SERVER_NAME` and
`TETRAL_BLOB_TLS_CA_PATH` / `TETRAL_BLOB_TLS_SERVER_NAME`. When
`TETRAL_ROUTING_PROXY_REQUIRED=true`, startup also waits for the local routing
proxy before admitting business calls. Shutdown withdraws HTTP readiness and
gRPC health, closes admission, and gives admitted RPCs their configured drain
budget. Execution-result LISTEN and attachment GC stay available while those
RPCs settle. After graceful completion or forced cancellation, handlers,
listeners and maintenance owners join before retained MCP connections, Blob
resources or the database pool close. The process diagnostic
owner closes last with a bounded shutdown budget. The executable enforces one
absolute drain-plus-join deadline; an uncooperative producer causes exit status 1
without premature resource closure. Drain plus join may not exceed 50000 ms
inside the 60-second Pod grace. A healthy idle listener emits
no periodic successful diagnostic records.
The shared `internal/workload` diagnostic owner defaults to `info` and validates
`TETRAL_LOG_LEVEL` values `debug`, `info`, `warn` or `error` plus bounded record,
limiter and sink controls at boot;
configuration changes require restart. Health metrics expose dropped records
and sink failures. A stalled diagnostic sink cannot own a business receipt or
block transaction producers. See [workload diagnostics](../../internal/workload/README.md).


Tool results have their own channel. The production write that transitions
a call to `terminal_unconsumed`, `runtimecontrol.SettleToolCallTx`, emits a refs-only
`tetral_tool_execution_result` notification
(`internal/runtimecontrol/resultnotify`) in the same transaction, so
commit publishes the result and its hint together and rollback publishes
neither. The `bridge-api` process owns one reconnecting `LISTEN` connection
for that channel and routes each hint to the local `AwaitToolCall` waiters whose workspace-qualified durable identity it names; LISTEN readiness
and every reconnect broadcast a catch-up wake to all local waiters. A waiter
registers and takes its wake snapshot before its first verification read, so a
commit landing during the read or between the read and blocking forces an
immediate re-read instead of a missed wake. A hint is never a result: every
wake leads through the durable verification read. There is no periodic result
query within a wait, and `AwaitToolCall` sets no deadline of its own: when its
RPC breaks, the Runtime calls again, on any Bridge pod, and the new wait begins
with a durable read. A result missed during a listener outage is therefore
observed on reconnect catch-up or on that new call. Detecting a half-open
listener connection depends on TCP keepalive and network settings; reconnect
has no fixed detection bound, and there is no fixed delivery guarantee.
Connection failures are logged before retry; an unexpected listener error return
is logged as `bridge.execution_result_listener.stopped`. Normal shutdown is quiet.

### Runtime process custody

`RegisterRuntimeProcess` authenticates the Pod and registers one stable boot ID
as a non-current starting candidate. Bridge allocates its registration order and
opaque receipt with the database clock; caller timestamps are not trusted. The
same transaction creates the process's liveness row with no report yet.
Exact registration retry returns the same order and receipt; a retry whose
liveness row is missing fails as an internal invariant error instead of
creating one. Only the matching receipt-bearing accepting report promotes a
candidate. Promotion compares the last promoted order, retires the previous
process atomically, and schedules old binding reconciliation after commit. An
unseen or abandoned candidate cannot write, receive placement, or displace the
current process.

`ReportRuntimeProcess` keeps lifecycle and liveness apart. Every report first
reads the process row without locking it in one READ COMMITTED transaction: a
missing or retired process is stale and a different receipt is denied. An
unchanged report of the current process (same phase) then updates only its
`runtime_process_liveness` row, conditioned on the process still being current,
unretired, in that phase and with that receipt, and commits. It never takes the
Pod or process locks, so it neither waits for Session mutations holding the
process `FOR SHARE` nor delays promotion. Its acknowledgment reflects the
process row as that UPDATE statement saw it: a promotion or drain committing
meanwhile can supersede the reply, which is only an observation acknowledgment
and grants no mutation authority, placement or custody. Everything else
(promotion, phase change, abandonment, a draining process asking to accept,
or an unchanged report whose UPDATE matched no row) rolls back and runs in a
new transaction that locks the Pod row, then the old current and candidate
process rows in registration order, applies the existing promotion rules and
records the report on the candidate's liveness row; all of it commits together.
A missing liveness row fails that transaction as an invariant error. Neither
path locks a Session.

Every Runtime scope carries `runtime_process_id` alongside binding ID,
generation and target Pod UID. New mutations hold Session arbitration, the exact
binding row, then the matching current process shared lock until commit or
rollback; they never read liveness. One receipt-scope verification takes those
locks once per transaction and returns a transaction-local proof of the locked
binding and process facts. Receipt replay may use the proof even after the
process retired; every new mutation first checks on that same proof that the
process is current, unretired and not starting, without repeating binding or
process SQL. The proof is passed down the RPC's own transaction closure only.
`CommitTaskNotificationResult` still locks the binding and
process a second time before new work; `CommitRuntimeTermination`, whose terminal
receipt replays without a binding, locks them once through the standalone
current-process check. The lock order is Session, binding, process `FOR SHARE`
for mutations; Pod, process rows `FOR UPDATE`, liveness for lifecycle reports;
liveness alone for unchanged reports. Ordinary receipt replay may bypass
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
phase. Under Session arbitration it checks every resident Thread's reconstructible
checkpoint, hands back ordinary accepted/delivering input custody, preserves
committed inputs and accepted executor identities, then atomically removes the old
binding and writes immutable per-Thread `IDLE` or `RECOVER` dispositions. For
each `RECOVER` Thread the same transaction enqueues one new `runtime_recovery`
job carrying `handoff_id`, deduplicated by workspace, Session, Thread and
handoff, and records its Queue ID; `IDLE` Threads get no job. A Thread is
`RECOVER` when it has unfinished work, read from its derived state
(`runtimecontrol.ThreadFacts.OwesWork`): a run is open, its status is `running`
or `rescheduling`, or it is idle with `requires_action` and none of the calls
its stop reason names is `pending` or `resolving`. A Thread that waits for the
client's answer or for the delivery of an accepted answer is `IDLE`, whether the
answer allows or denies. A `queued` answer's row and its job stay as they are;
an answer delivered under the released binding that no run took goes back
to `queued` with one new pending `runtime_input` job beside its
acknowledged one (`HandBackQuiescedRuntimeInputsTx`). Either way, under the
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
cannot enqueue again or reapply custody transitions.
The process sink records `runtime.binding.released` or
`runtime.binding.release_rejected` with exact operation, binding and process
correlation. Successful release records its handoff ID, Thread `target.count`
and returned inbox `input.count`; rejection records the owning `grpc.code`.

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
| `TETRAL_BRIDGE_ADMISSION_TIMEOUT_MS` | 3000 |
| `TETRAL_BRIDGE_RELEASE_RUNTIME_BINDING_TIMEOUT_MS` | 5000 |

`TETRAL_BRIDGE_SESSION_IDLE_CLEANUP_MS` (milliseconds, default 1800000, the
chart's `runtime.sessionIdleCleanupMs`) is the Session idle time: the due time
that Bridge sets when a Session goes idle, and when an input settles and starts
no run, is that transaction's time plus it. Job Runner reads the same Helm
value.

`TETRAL_BRIDGE_ATTACHMENT_LIFETIME_SECONDS` (whole seconds, default 3600, the
chart's `imageStore.lifetimeSeconds`) is how long an image store attachment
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

`TETRAL_DB_MAX_OPEN_CONNS` defaults to **20 per process**. Bridge requires at
least **2** connections: its execution-result listener holds one, leaving at
least one for business transactions. An await waiter returns its query
connection before waiting for a wake. Job Runner has an independent pool and
Queue listener; its corresponding minimum is documented by its owner.

### Session infrastructure and Thread execution

One Session binding hosts a collection of independently executing Threads.
The durable ownership chain is:

```text
SessionEvent producer
  -> Event + target-Thread Inbox + Queue job (one transaction)
  -> Queue Session arbitration + exact delivery lane lease
  -> JobRunner validates lease and Session binding
  -> Runtime target ThreadEntry / runSlot
  -> Bridge receipt + Inbox settlement + Queue ACK
```

`queue_jobs.causal_session_id` orders work against shared configuration,
cleanup, delete, binding loss, and Pod loss. `delivery_scope` and
`delivery_thread_id` separately define lease exclusion: one live lease per
Thread, concurrent sibling Thread lanes, and Session-exclusive shared work.
The short PostgreSQL arbitration owner is acquired before an exact existing
Queue row; it is released before Runtime, Provider, Tool, or approval work.

An interrupt fences only its target Thread's later delivery and mutation.
Committing an interrupt while the Session remains idle restores a missing
cleanup deadline through `runtimecontrol.EnsureIdleCleanupScheduledTx`, retaining
the existing idle event and any already scheduled or claimed cleanup.
Source and sibling Threads keep their own custody. Shared configuration remains
Session-exclusive; only a structurally declared target interrupt may cross a
pending or leased config boundary, and it does not release ordinary input past
that boundary. The concrete carriers are `queue.EnqueueRequest`,
`queue.PostgreSQLQueueStore.LeaseJobRunnerJobs`, `AppendClientEvents`,
`runtimecontrol.ThreadInterruptBarrier`, and Job Runner's
`RuntimePodDirectDeliverer` (`services/job-runner`).

### The Bridge API RPC surface

Grouped by what each call settles. Every durable-write RPC carries a stable
idempotency identity: replaying it with the identical payload returns the
stored ACK; the same identity with a divergent payload is a fatal conflict.
The Bridge API process admits 64 MiB messages for complete `WriteEvent`
declarations and `LoadContext` responses. Attachment clients retain their
separate 32 MiB transport fuse and existing per-attachment semantic limits.

| Group | RPCs | Settles |
| --- | --- | --- |
| Context | `LoadContext`, `ReadInputContent` | Cold-start one thread from its rows: the thread's turn state, a forked child's fork copy (`fork_copy`, the parent's entries it inherited, each with the sequence, kind, `source`, key, parts and `model_request_id` that the parent's load returns for it; a fork copy stored before it kept `model_request_id` returns its entries without one), its own entries with their parts, its request and call rows, its unresolved waits, its accepted mailbox rows and pending media. Every answer, measured as the message the client receives (for `ReadInputContent` the whole response, not only its page), is at most one message of the method; an answer that cannot fit even with one part is refused (`ResourceExhausted`); a row that does not fit one answer travels in ranges, below. Every part is stored in the form its bound measures, so each fits one answer, and a load and a continuation's digest return and compare it at its stored bytes; a fork copy holds each inherited part at the bytes of the parent's stored part. Every fork copy entry and every selected own entry stands in the answer in history order with its `content_bytes`; a load whose whole answer, with every part and row and no `continuation`, is at most one message is returned so; otherwise the answer holds the parts of the first entries, fork copy entries before own entries, and, once every entry's parts are in, the content of the first mailbox rows, as many as fit when the answer is measured with its real `continuation`: both pagers start from a lower bound of each part's and row's bytes and leave out the last one until the message fits. An entry with no parts and `content_bytes` above zero, or a row with no `content_json`, has its content left out, and `continuation` names the rest: `ReadInputContent` answers it in the same order, fork copy entries, then own entries (`entries`, each with its `fork_copy` flag, so a fork copy entry and an own entry of the same sequence stay apart), then rows (`contents`), within the same size, each answer holding as many of the owed parts and rows, in order, as fit, with the next continuation while content remains. An entry whose parts do not fit one answer travels in its stored parts, in their order, over consecutive answers, each part whole: each item of `entries` names the index of its first part (`first_part_index`), the continuation names the first part still owed, and the entry is complete when its parts hold the `content_bytes` that `LoadContext` stated for it. Until then it still owes content: each of its later items keeps the sequence, `fork_copy` flag and place in the order of its first, and the check for a change below applies to it. A mailbox row whose content does not fit one answer travels in consecutive ranges of its stored `content_json`, in order, over consecutive answers of `ReadInputContent`. Each range is the first item of its answer's `contents`; every range but the last is the answer's only item, and the last may be followed by the next rows. `content_offset` is present for a range, at zero too, and absent for a whole row; it is the zero-based offset of the range in the stored content, in stored UTF-8 bytes, the measure of `content_bytes`. Each range ends on a UTF-8 character boundary, so it is a valid string but need not be valid JSON: a reader parses the row once it holds, in offset order, the `content_bytes` that `LoadContext` stated for it. The continuation names the row and its first byte still owed. A row's content does not change once it is stored (a rejection changes only its kind and reason), so a range carries no digest. Every answer holds the content that the load's transaction selected: a continuation that names an entry whose parts changed since the load, as when a tool's settlement appends a part to the assistant entry of its request, or rows that are gone is refused (`FailedPrecondition`); a continuation whose earlier answers already held all of that entry's parts goes on, since it names only the content it still owes; the refusal comes at the latest in place of the answer that would carry the changed entry, for an entry sent in part the answer that would carry its changed content, so answers of unchanged entries can come before it, and the Runtime drops a refused load whole and starts again with `LoadContext`; and a pod that no longer holds the binding is answered `stale`. Every load also carries the Session's `runtime_config_json`, the text `internal/runtimeconfig` builds, its machine table `machine_table_json`, a JSON array of its attached computers in the row shape of a machine message (`computer.ReadRuntimeTable`), and `retry_budgets`. It carries the thread's stored prompt (`thread_prompt`) when the thread has one, and each entry of a notice its `notice_key`. A sub-agent's load also holds, among its rows, each `replaced` machine message of its Session written after the sub-agent was created whose notice the sub-agent's history does not hold. A machine message's or drive sync report's row stores no content: its content, at the load and in every continuation, with `content_bytes` of the same bytes, is the payload Job Runner delivers for it, the machine message's stored `payload_json` or the report's drive sync payload (`runtimecontrol.DriveSyncPayloadTx`), read by the row's input ID, so a report moved to another thread keeps its original report. Bridge does not project Message mutation history. |
| Input | `CommitInputs`, `CommitTaskNotificationResult` | User / inter-agent / internal-reviewer inputs stamp and project in one transaction. Tool confirmation settles the named pending-tool state. Interrupt intent makes Bridge census every unfinished durable Tool Use, write and consume one honest terminal conversation result per target, cancel the target's accepted messages and rejections before its fence, which the Runtime drops at that interrupt, and stamp their source events processed with one feed revision in the same transaction so that no hand-back delivers them again, commit every input that the stopped run took (a task notification with its `runtime_notification` event and entry, as `CommitTaskNotificationResult` writes them; a repeat of the commit adds nothing), and return only minimal hot-state projections; background-task settlement stays with the computer's tool reports and never creates a second public Tool Result. `CommitTaskNotificationResult`, to the holder of the Session's binding, answers `committed` with the entry's sequence when it writes the entry, to a repeat, and for a notification already `committed`, by its own commit or by an interrupt's, under this or an earlier binding, whose answer it stores. A notification that the thread's open run took is committed once from `queued`, `delivering` or `accepted`, whichever binding delivered it, so after a pod loss the replacement pod commits what the lost run took. For a notification that no run took it answers `parked` while the thread or an ancestor closes; `rejected` for an invalid stored result; and `FailedPrecondition`, with nothing written, when it was not delivered under that binding (a `queued` row) or is not deliverable. It answers `FailedPrecondition`, with nothing written, also for a notification that a run other than the thread's open run holds, or with an invalid stored result while a run holds it; `barrier_stale` while an interrupt of the thread is accepted and not committed; and `stale` only to a scope without the Session's binding or of a deleted Session, with nothing written (`TestAfterAPodLossTheReplacementBindingCommitsTheTaskNotificationTheLostRunTookOnceAndRefusesOneNoRunTook`, `TestATaskNotificationsCommitIsRefusedBeforeItsDeliveryAnsweredItsEntryAfterAnInterruptAndStaleOnlyWithoutTheBinding`, `integration`; `TestPostgreSQLBridgeAPIStoreCommitTaskNotificationRequiresSettlementFences`, `services/bridge`). An answer of `CommitInputs` that is larger than one message of the method, measured as the whole encoded `CommitInputsResponse`, is answered `committed` with `receipt_continuation` in place of its application, on the commit and on its repeat: `ReadInputContent` with that continuation answers the operation's stored receipt (`session_bridge_operations.receipt_json`, the same `CommitInputsCommitted` the repeat is answered from) encoded in protobuf with deterministic marshalling, in consecutive `receipt` ranges each with its offset, the encoding's whole size and its SHA-256 digest, each answer within one message, until no continuation remains. The continuation is signed and bound to the asking pod's binding like every continuation of `ReadInputContent`: a pod that lost the Session is answered `stale`, another pod's continuation is refused, and that pod's repeat of the commit is answered from the same receipt with a continuation of its own. An answer that fits, at exactly the limit too, travels whole as before. |
| Events | `WriteEvent` | One non-result semantic event plus its projection in one transaction; a public Tool Use may carry the anchored prefix of completed reasoning parts. An event whose payload holds a key its served event drops is refused. |
| Settlement | `SettleToolResult`, `WriteRequestEnd`, `FinishIdle`, `CommitRuntimeTermination` | `SettleToolResult` derives one public result Event and terminal Tool projection from the named durable Tool Use; its closed result is only committed, duplicate, or stale. Request End writes usage and cumulative projection in one transaction. An ordinary successful end may append only its final not-yet-durable Assistant members before sealing the existing model-request projection; retryable failure seals only content already durable and carries the reschedule leg. An interrupt during an open provider request joins its separately owned `CommitInputs` envelope. The reschedule leg increments the durable per-thread retry budget and writes rescheduled status only when the ceiling admits — at most one terminal end per model request, a losing close yields. `FinishIdle` writes the thread's idle event, a sub-agent's completion mail and the idle status in one transaction. `CommitRuntimeTermination` validates the open durable turn and stores only deterministic terminal declarations. A child failure remains local and, when the child is a sub-agent, commits its completion mail; a Main failure atomically closes every non-terminal sibling request and Tool obligation, cancels remaining Session input custody, closes the live residency row to `idle` without arming ordinary TTL cleanup, and terminates the Session while retaining the binding identity only for closeout replay, without mailing the terminal Main Thread. |
| Children | `CreateSubagentThread`, `EnsureApprovalReviewerTrunk`, `EnsureApprovalReviewerSidecar`, `AdmitApprovalReviewInput`, `ResolveChildThread`, `ListChildThreads`, `DeliverInterAgentMail`, `ReadAgentMail`, `AdmitChildInterrupt`, `AwaitChildInterrupt`, `CloseChildControl`, `CloseApprovalReviewer`, `MarkChildThreadActive` | Bridge-owned child identity and exact snapshot of Runtime-selected parent Message references; accepted reviewer Inbox custody; durable sender-time mail delivery plus target-owned text reads; durable subtree interrupt admission and completion; operation-specific child control and reviewer lifecycle marks |
| Machine tools | `AdmitToolCall`, `AdmitToolControl`, `CancelToolCall`, `AwaitToolCall` | Admission of a call for a Session computer with its tool result row, task and dispatch record in one transaction, routed to the computer's connection, request or preparation; `write_stdin` on its task's recorded route; the turn-end cancel of a waiting call; the wait for a call's settlement, with no deadline of its own |
| Attachment resolution (Gateway, read-only, scope-validated) | `ResolveTransientAttachment`, `ResolveAttachment` | Stored attachment bytes for provider-request lowering; an image store attachment's bytes while it is live and belongs to the scope's Session; one `unavailable` outcome for an unknown attachment, another Session's or one past its lifetime; an error when the row is live and its bytes cannot be read (`internal/imagestore/README.md`) |
| MCP | `ClaimMcpToolResult`, `CommitMcpToolResult`, `RelinquishMcpToolResult` | Leased pre-execution reservation, refs-only durable result commit, and exact-claim deterministic relinquish |
| Prompt and notices | `StoreThreadPrompt`, `AppendRuntimeNotification`, `HandBackThreadInputs` | `StoreThreadPrompt` keeps one `session_thread_prompts` row per thread: its system segments, tool definitions and announced state at `prompt_version`. A store with no `expected_prompt_version` writes the row at version 1 and answers `exists` when the thread has one; a store that names the row's version replaces it whole at the next version; any other version answers `conflict` and writes nothing. Both writes answer `stale` for a binding that is not current before they judge the request, and then refuse an incomplete one (`InvalidArgument`). `AppendRuntimeNotification` answers, in this order: `stale` for a binding that is not current; `duplicate` with the message's sequence when the thread's history holds the `notice_key`; `duplicate` with sequence 0 for an empty `text` under `input:<runtime_input_id>` whose mailbox row is `committed`; `conflict` when the row's version is not `expected_prompt_version`. Otherwise it writes, in one transaction, for a nonempty `text` one internal `runtime_notification` event and one `session_messages` row with the text and the key; for a key `input:<runtime_input_id>` whose mailbox row is the appending thread's own (the main thread for a machine message, the addressed thread for a drive sync report) the commit of that row with `committed_at`, cancelling its pending job when the row is `queued`; the announced state; and the version plus one. An append by another thread leaves the row unchanged. The key of a drive sync report is refused (`FailedPrecondition`): its entry is rendered from the stored report, which Bridge does not do yet. `HandBackThreadInputs` moves each listed row of the scope's thread that starts no run and is `accepted` under the scope's binding back to `queued` with no binding and gives it a `runtime_input` job under the row's job identity, through `runtimecontrol.HandBackAcceptedNoticeTx`, the one writer of that move; it answers the rows it moved. |
| Binding | `RefreshRuntimeBindingToken` | Re-mints a thread's gateway token from live binding state under the locking binding fence, so a superseded pod never gets a fresh token |

Callers are checked twice before any durable mutation: workload identity
first (ServiceAccount, namespace, audience, expiry), then the binding fence —
the request's workspace, session, binding id and generation, and pod UID must
match the live binding row (bindings are session-scoped; the thread scope
rides the request and the per-thread gateway token), or the call is rejected
as a retryable stale-binding error.

### Idle reasons

| Reason | Written by | Meaning |
| --- | --- | --- |
| `end_turn` | Runtime `FinishIdle` | Clean turn end |
| `requires_action` | Runtime `FinishIdle` | Blocking approval / external wait; carries the blocking public event ids |
| `retries_exhausted` | Runtime `FinishIdle`, or pod-loss repair | The reschedule budget is spent or a reschedule was Bridge-denied; the turn is dead but the session stays resumable |

### Closeout failure dispositions

A run fiber that dies without reaching a settlement write still routes through
a durable closeout — a terminal `session.error` then the idle settlement, so
the child-completion discriminator classifies it errored, never a false
completion. When the closeout write itself fails, the governing asymmetry is:
a **lost** closeout (released when a retry would have landed it) is
unrecoverable; a **loud** retry loop is visible and curable. Release is
therefore only ever sentinel-gated (`internal/runtimecontrol/closeout.go`), and retry is the
default:

| Disposition | Trigger | Bridge behavior |
| --- | --- | --- |
| Retryable (default) | Any closeout-write failure with no release sentinel | The pod retries the same immutable operation (1 s doubling to 60 s cap) until it commits, replays as duplicate, reaches a typed terminal condition, or shutdown supersedes it |
| Superseded (`scope_superseded`) | Custody has demonstrably ended: binding row absent or replaced, process retired, session deleted, caller pod-UID mismatch, or a terminated Session, whose termination deleted its binding | Bridge reads the condition inside the write's transaction, under the binding row's lock, maps it to that RPC's closed `stale` result and writes nothing; the pod releases. No other condition is answered `stale`, and a write that committed is answered by what it stored even when the binding moves after the commit |
| Unrepairable (`closeout_unrepairable`) | A durable validation or target failure means the same operation cannot succeed | Bridge preserves the typed gRPC failure; the pod terminates retry and emits a bounded redacted record |

Each closeout RPC returns its own closed result union. A committed or duplicate
variant contains only Bridge-created facts that its caller immediately uses;
it never echoes the operation identity or submitted declaration payload.

## Seams

Each replaceable boundary states its contract, lifecycle, the invariants a
replacement must preserve, and the conformance suites that prove it.

### Runtime declaration boundary

Runtime owns Agent business content and sends operation-specific, bounded
context deltas. Bridge validates caller scope, durable target, custody,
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
operation. Cold recovery returns one ordered `messages` array of
`{messageSequence, contextKind, parts}` and direct `turnFacts`. The separate
`currentRequestMessage` is `{modelRequestId, assistantMessageSequence}` or null;
it references the unique acknowledged Assistant for the current durable
request, including sealed requests with unfinished retained tools. The
selection is a checked projection of Runtime's current-request relation:
ordinary closed runs and no-content requests have no reference. It does not
fall back to a historical Assistant. When no durable turn is open, the bounded
request read includes its actual latest idle or terminal closeout and the exact
paired terminal failure; the Runtime selection rule remains unchanged.
A successful reasoning-only End can assign
the first Assistant sequence; cold loading follows its exact ordinary End
receipt under the same workspace, Session, Thread, Request and End Event. It
does not invent a caller retention selection. Immutable inherited context remains in
`threadContextPrefix.entries`. Messages carry no lifecycle flags or checkpoint,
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
settlements, compaction or Pod-loss repair never change that stored prefix.

Request End retention references must belong to that request. Completed and
compacted outcomes name every declared Tool; failed, interrupted and rescheduled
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
  (`applyToolUseBookkeepingTx` in `bridge_api_events.go`). An allowed route
  records the execution decision; it does not itself prove execution acceptance
  or a terminal result. A public tool event may
  carry an anchored reasoning prefix. `SettleToolResult` is the sole ordinary
  Tool-result writer: Runtime supplies the durable Tool target and final bounded
  provider-visible outcome, while Bridge resolves the immutable Tool Call from
  its direct Tool Event/execution facts and appends a separate terminal Tool
  Result paired by call id. The Tool Call is never rewritten. Bridge derives the
  public result Event and Tool family from those direct facts. Web usage is
  part of the bounded outcome and increments `sessions.usage` exactly once.
  The settlement payload is not returned to Runtime.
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
  without returning the existing event or choosing a replacement ID. Bridge
  assigns event IDs for other event types and all database sequences.
  `SettleToolResult` hashes its
  bounded outcome, including optional web usage, under the Tool Use identity. Runtime updates
  hot state from the immutable declaration and operation-specific result. An unknown transport
  result retries the same frozen declaration and receives the duplicate
  variant without reconstructing content. `SettleToolResult` is keyed by the
  durable Tool Use and returns only `committed`, `duplicate`, or `stale`; cold
  recovery reads the resulting durable Event and projection directly.
- **Invariants a replacement must preserve.** Event and message declaration are atomic;
  the declaration class is whitelisted by event type; a replay is byte-identical or a
  fatal conflict; no double-count on replay; per-request stable-reasoning
  byte/part budgets roll back the enclosing transaction when validation fails.
- **Conformance.** `bridge_api_events_test.go`; `tool_relation_test.go` drives
  every Bridge Tool event writer, the relation and agent mail constraints,
  Tool Use storability, call-ID identity across compaction and text-only
  compaction under the real Bridge role.
  `feed_position_test.go` pauses a writer holding the Session fence and proves
  a concurrent production write on another Thread commits at a later position,
  a rolled-back reservation leaves a gap, and other Sessions proceed.

### Settlement transaction

- **Contract.** `WriteRequestEnd`, `FinishIdle`, and `CommitRuntimeTermination`
  are the request/model-usage and idle/terminal writers. `WriteRequestEnd`
  inserts the request-end span, inserts request usage detail idempotently, and
  updates `sessions.usage` only when the detail insert wins. It may append the
  request's final not-yet-durable Assistant members and then seals the existing
  assistant projection without replacing its owning event. Its closed result
  distinguishes ordinary, rescheduled, and compacted commits and returns only
  Bridge-assigned facts with an immediate caller. A compacted commit's
  checkpoint is text only: a nonempty list of text parts (empty text allowed,
  each within the text byte bound). Any reasoning, Tool call or Tool result
  part is `InvalidArgument` before anything commits, so the previous
  compaction and inherited prefix stay intact. Compaction changes the selected
  context window and never removes historical Tool identity events.
  A no-content end still commits the request boundary so a stale custodian
  cannot continue merely because there is no assistant projection.
  An interrupt received while the request is open carries only its admitted
  source envelope. Bridge derives and terminalizes the locked unfinished-Tool
  census in the nested input transaction. The response carries only the
  operation-specific interrupt Tool outcomes needed by the caller.
  The reschedule leg increments the thread row's attempt counter and writes rescheduled
  status only when the ceiling admits. Private `LoadContext` direct facts pair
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
  normalized child metadata plus the bounded initial prompt once, together
  with the exact ordered durable parent Message references selected from
  public `fork_turns`.
  `CreateSubagentThread` verifies the exact public executable Tool route, live
  parent scope, reference custody and bounds, and source-event
  idempotency without parsing Tool business arguments. The Tool Use may belong
  to an open provider request: Bridge snapshots exactly the referenced Messages
  before its durable Assistant boundary and commits the
  child, immutable prefix, first-mail sent/received Events, target Inbox/Queue
  custody, and minimal child-identity operation receipt in one transaction. Exact replay returns that
  committed lineage without requiring the route to remain executable or
  rereading later parent Message growth; a new Tool Use identity still crosses
  task-name uniqueness rather than aliasing the earlier receipt.
- **Child-control authority.** Runtime resolves `task_name` and declares the
  exact direct public subagent plus interrupt/close action (or resume target).
  Bridge checks the route capability and parent-child ownership mechanically;
  interrupt targets only the declared child, close freezes that child and its
  descendants, and resume targets exactly that child. An accepted interrupt or
  close stores one control row for each target (`bridge_api_child_interrupt.go`):
  a mailbox row of kind `interrupt_control` with the command's
  `control_operation_id`, `control_action`, the target's `control_disposition`
  and the asking call in `control_source_tool_use_event_id`. A target that
  needs a delivery gets the row `queued` with its Queue job; any other target
  gets it `committed` in the same transaction. For a close, the same
  transaction parks every target's task notification that no run took
  (`deferTargetTaskNotificationsTx`): it closes their pending Queue jobs first,
  and a job already leased acknowledges its own lease once it sees the fence.
  A task notification that the target's open run took keeps its row and job;
  the commit of the close's interrupt commits it with the other inputs of that
  run, writing its `runtime_notification` entry as
  `CommitTaskNotificationResult` does.
  An interrupt that does not close leaves the target's task notifications and
  their jobs as they are, and its wait ends when its control row is committed;
  a close's wait also waits for the target's pending task notification jobs. A repeat of the admission, the
  wait for the command and the close read the command and its targets from
  these rows, and the root target is the one whose parent is the asking thread;
  the declaration digest is derived from the rows again, without requiring an
  executable route or decoding the source Tool input again. The
  `thread_interrupt_completed` or `thread_interrupt_stale` log of a committed
  interrupt (`logCommittedThreadInterrupt`) reads its identity from the mailbox
  rows after the commit transaction, so it cannot change the result or a retry.
- **Lifecycle.** At most one terminal end per `model_request_id` (pod close and
  repair close both check inside the transaction, serialized on the start-row
  lock; a divergent loser is rejected and cold-recovers the durable winner). `FinishIdle` and
  `CommitRuntimeTermination` are idempotent on the database-named durable turn:
  declaration-and-close or nothing. A live child loop supplies its errored
  completion-return envelope in that transaction. A Main terminal declaration
  derives sibling closeout only from already durable requests and Tool Uses;
  it never invents sibling model content or completion mail. Once a custodian
  is mechanically gone, the pod-loss and cleanup repair paths own the
  postmortem closeout.
- **Invariants a replacement must preserve.** The request-end transaction is
  the sole provider/model-usage writer (web `server_tool_use` counters arrive
  on `SettleToolResult`, not here); cumulative usage never double-counts; current-thread live closeout is
  atomic, and postmortem writers remain disjoint from live loop authorship.
- **Conformance.** `bridge_api_settlement_test.go`, Runtime termination tests,
  and `closeout_sentinel_test.go`.

### Incremental Assistant members and stable reasoning

- **Contract.** `WriteEvent` appends only newly completed Assistant members.
  A text or Tool Use event may carry preceding reasoning or step-boundary
  members in the same ordered append; later writes never resend them.
  `SettleToolResult` independently names one durable Tool Use and appends its
  separate terminal Tool Result without mutating the earlier Tool Call. A
  successful `WriteRequestEnd` may append an otherwise
  unanchored reasoning/step suffix before sealing the request. Runtime declares
  the ordered parts; Bridge assigns durable message and event identities,
  sequences, and timestamps. Completed
  conversation results contain only the final provider-visible text. A durable
  cancelled result is exactly `{type:"cancelled"}`; truncation and cancellation
  diagnostics remain on their owning Tool Event/operation.
  The settlement
  response does not return any of those facts; Runtime applies its immutable
  request after a committed or duplicate result.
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
  member; Bridge does not create a second audit projection.
- **Invariants a replacement must preserve.** Each append and create is atomic,
  positional, and idempotent under its owning operation key. Tool settlement
  is independent of prior reasoning, text, and sibling Tool Uses. Replay must
  return the operation-specific result; a changed declaration conflicts.
- **Failure behavior.** An error or rescheduled request end carries no new
  Assistant append. Every member already acknowledged by its owning
  `WriteEvent` remains durable audit history. Bridge returns that direct Message
  plus Request/Tool facts; Runtime alone decides provider eligibility, excluding
  failed text while retaining exact terminal Tool Call/Result pairs and holding
  nonterminal Tool ownership privately. Request-local fragments still buffered
  in pod memory are discarded. Pod loss remains stricter: an abandoned open
  draft is excluded unless reconciliation completes the exact Tool Call/Result
  repair pair.
- **Conformance.** `bridge_api_events_test.go` drives PostgreSQL `WriteEvent`
  and `WriteRequestEnd` to prove ordered durable members, deterministic replay,
  Thread-scoped Tool Call identity, target-only Tool settlement, and exact/one-over
  count and byte bounds with transactional rollback. `message_parts_test.go`
  traces appends that read no stored content, commit-ordered indexes through
  every context and prefix reader, rollback reuse and replay, cumulative
  reasoning charges, contiguity failures, and raw U+0000 and numeric tokens
  through settlement, both prefix readers and a frozen child prefix.
  Context-load and Pod-loss tests distinguish ordinary failed/rescheduled
  preservation from incomplete Pod-loss repair exclusion.

### Tool result wait

- **Result wait.** `AwaitToolCall` blocks on wake hints from the
  `tetral_tool_execution_result` channel (see States & lifecycle) for a
  machine-bound call or `write_stdin`, with reconnect catch-up instead of
  periodic queries, and sets no deadline: it returns the settlement record of a
  `terminal_unconsumed` row and `FailedPrecondition` for a `consumed` one,
  and when its RPC breaks the Runtime calls again, on any Bridge pod.
  The stored row — its identity match, terminal state,
  and result JSON validity — remains the only acceptance authority.
- **Conformance.** `execution_result_notification_test.go` (listener
  readiness and reconnect catch-up wake every current local waiter).

### Machine-bound tool calls

- **Contract.** `AdmitToolCall` takes a call of `exec_command`, `edit` or
  `view_image` for a Session computer, its tool input already mapped by the
  Runtime (without `computer_id`, `sandbox_permissions` or `justification`),
  its complete sandbox policy and its visible limits, which lower the text the
  tool's reports show per stream; an unset limit keeps the tool's default. It
  checks the scope, the
  process and the durable route (`resolving`,
  `allow`, route capability `machine_tool`) as every Bridge-owned executor
  does; a retired process may still replay an admission it recorded, which is
  answered `duplicate` before any effect. An interrupt of the thread that is
  accepted and not committed does not hold the call back. It then calls
  `runtimecontrol.AdmitToolCallTx` in the same transaction,
  within `TETRAL_BRIDGE_ADMISSION_TIMEOUT_MS`. The outcomes are `admitted` and
  `duplicate` with the call's `task_id`, `too_large` naming the limit exceeded
  and the size in bytes (input over 4,194,304 bytes, instruction metadata over
  65,536),
  `computer_not_attached` and `stale`. An identical replay is `duplicate`; a
  different call under the same tool use is `AlreadyExists`; a top-level
  `computer_id`, `sandbox_permissions` or `justification` in the input, or an
  invalid policy, is `InvalidArgument`. A user computer without an online
  connection, and a reviewer thread's call to a computer without one, settle
  at once as not executed (`computer_offline`). Any database or routing
  failure is `Unavailable`: nothing was admitted or sent.
- **Controls.** `AdmitToolControl` admits a `write_stdin` (route capability
  `machine_control`) for a `task_id` admitted in the Session
  (`InvalidArgument` otherwise). `chars` over 32,768 bytes or a `tool.stdin`
  over 262,144 bytes is `too_large`. A nonempty write gets the task's next
  `write_seq`. It is sent on the task's recorded connection while that is
  still its instance's live connection and the instance is still the
  computer's current one; otherwise it settles not executed
  (`connection_ended`).
- **Turn-end cancel.** At a turn's normal end the Runtime calls
  `CancelToolCall` for each machine call of the thread still waiting for its
  result. A call never sent ends not executed (`cancelled_before_start`); a
  sent one gets its task's single `tool.cancel` and settles as an unknown
  outcome; a `write_stdin` gets no `tool.cancel`. The RPC does not wait for
  the cancel's reply. At an interrupt Bridge's closeout does the same with
  cause `interrupt` for each such call that is not consumed, writes its
  result event (`tool_dispatch_failed` for a call not executed or rejected,
  `tool_outcome_unknown` otherwise) and consumes the row; a call whose
  running report the Runtime has not committed also gets its `tool.cancel`.
- **Cold start.** A request that admission creates starts the computer's
  `request` phase after commit; each preparation it issues starts `prepare`.
- **Observability.** Admission is the span `tool.admit` in the turn's trace;
  the dispatch record keeps that `traceparent`, which its instruction carries.

### MCP durable claim/commit idempotency

- **Contract.** MCP tool calls (`bridge_api_mcp.go`)
  are Bridge-backed because the mcp-connector owns no writable Tool Result store. `Claim
  McpToolResult` replays a stored result on hash match, fences concurrent
  execution with a leased reservation, or admits execution; `CommitMcpTool
  Result` stores the refs-only result and creates its transient-attachment rows
  from the commit's bounded inline-media leg in one transaction. `RelinquishMcpToolResult`
  deletes only the named in-flight claim and records the operation for lost-ACK
  replay; it returns stale without changing stored results or a different active claim.
- **Lifecycle.** Each Connector execution attempt creates a `claimId`.
  Same-claim replay renews its lease; a different unexpired claim returns
  in-flight; expiry admits a new `claimId` takeover. Commit and relinquish both
  fence the exact active claim, whose terminal lifetime ends only when its
  result is committed, it is explicitly relinquished, or it is replaced after
  lease expiry. The active claim is stored as `mcp_claim_id`; no generic request
  identity aliases this ownership. Bridge compares the normalized input hash against the durable
  Tool declaration internally; the hash is not executor ownership and is not
  returned as a claim handle. At most one result is ever persisted.
- **Invariants a replacement must preserve.** The mcp-connector never writes the
  attachment store — Bridge is the sole writer, and attachment creation cannot
  be split from commit by a crash. Persisted results carry text, metadata, and
  `attachment_ref` capabilities only, never raw or base64 media. Relinquish is
  for an attempt known not to have committed; an ambiguous commit outcome never
  relinquishes, and a stored or consumed result or another active claim answers
  it as stale and stays authoritative. A replay of a completed claim needs only
  the receipt proof; a new claim or a renewal also needs current process
  authority on that proof. When a concurrent commit won the result after an
  invocation made its attachment, only the attachment the replay names is
  authoritative.
- **Conformance.** `bridge_api_mcp_test.go`, `mcp_connector_production_composition_test.go`,
  plus the cross-owner compositions under `integration/`.

## What it owns

The platform's widest writer surface, every row keyed by `workspace_id` and
idempotent: runtime-side `session_events` and the `session_messages`
projection with its `session_message_parts`; `session_model_requests`; `session_tool_calls`; `session_background_tasks`;
`session_runtime_inbox` (Runtime commits and interrupt receipts); the usage columns of the request rows
and the `sessions.usage` projection;
`session_transient_attachments`;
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

## Testing guide

`TestPostgreSQLRuntimeProcessLiveness` and the registration/report response-loss
cases exercise real process arbitration. Held-mutation, overlapping-report and
missing-liveness cases in `runtime_process_test.go` pin the separate liveness
path, and `TestPostgreSQLRuntimeScopeTransactionsLockBindingAndProcessOnce`
counts one binding and process lock per verified transaction.
`TestPostgreSQLRuntimeExecutorReceiptRetirement`
uses authenticated TCP Bridge instances, a same-Pod promotion and complete tenant
table snapshots to prove stored executor replay has no durable effects, then
checks ordinary denial after unbind. `TestPostgreSQLRetiredProcessIsRefusedNewWork`
sends, after a same-Pod promotion, new work to every mutation and current RPC
of the service; each answers stale and no tenant row changes. Integration replica placement, Runtime
handoff, Bridge recovery and worker drain compose the actual owning services.


| Suite | Proves |
| --- | --- |
| `authz_test.go` | Workload-identity check and the binding fence reject before any durable mutation |
| `bridge_api_context_test.go` | `LoadContext` cold-start assembly, pending-media reconstruction |
| `bridge_api_inputs_test.go` | `CommitInputs` / `CommitTaskNotificationResult` stamping, projection, interrupt-snapshot control state, the accepted inputs an interrupt cancels |
| `bridge_api_events_test.go` | `WriteEvent` atomicity, whitelisted projection, anchored-reasoning and usage-attachment folding, replay conflict |
| `bridge_api_thread_prompt_test.go` | The thread's prompt row through its stores and conflicts; each notice appended once, under concurrent appends too, from the version it was computed from; a machine message committed only by the main thread's notice, in that transaction; the hand-back of a leaving thread's own accepted rows |
| `drive_sync_close_test.go` | A drive sync report of a child that is closed or terminated moves to the main thread with a new job and keeps its report row; the main thread's termination cancels every report |
| `bridge_api_settlement_test.go` | `WriteRequestEnd` / `FinishIdle` / `CommitRuntimeTermination`, single-terminal-end serialization, reschedule ceiling |
| `bridge_api_children_test.go` | Child create/resolve/mark lifecycle and thread-context-prefix checkpoint |
| `bridge_api_tools_test.go` | `apply_patch` input split round trip, canonical tool input against the shared JavaScript vectors, Runtime scope checks of the Pod UID and of a deleted Session |
| `bridge_api_tasks_test.go` | Background-task creation, follow-up projection, and idempotent result commit |
| `bridge_api_mcp_test.go` | MCP claim/commit idempotency, reservation fencing |
| `bridge_api_attachments_test.go`, `attachment_transport_test.go`, `scoped_transport_capacity_test.go` | Read-only Gateway resolvers, scope validation, helper-transport capacity scoping |
| `bridge_api_image_store_test.go` | Image store attachments, against MinIO as the bridge role: live until the lifetime ends, unavailable to another Session, collected with their bytes by one pass, shared bytes kept until the last row expires |
| `session_status_test.go` | The Session's running and idle over all its threads: one `session.status_running` and one `session.status_idle` per change, a running child keeping the Session running, the main thread's stop reason and every waiting call of `requires_action` in the Session idle |
| `closeout_sentinel_test.go` | `scope_superseded` stale mapping and precise `closeout_unrepairable` status typing |
| `completion_mail_test.go`, `integration/completion_mail_delivery_test.go` | Child completion-return discriminator, atomic envelope-plus-wake write, and a final answer holding U+0000 read, admitted and cold-loaded verbatim by the parent |
| `config_test.go` | Startup config validation |
| `integration/service_command_process_test.go` (`bridge-api`) | The built command refuses a bad environment, holds its execution-result listener while it serves, and exits 0 on SIGTERM |

If a PR changes an RPC's idempotency identity, the binding fence, the shared durable control
rules, or the closeout dispositions in this folder, it updates the matching section
here.

Shared durable rules live in `internal/runtimecontrol`, and installed configuration
interpretation in `internal/runtimeconfig`. These
packages receive explicit data or the caller's existing transaction; they do
not read process environment, open a database pool, own a Queue consumer or
call a service business package. The process registry behind
`RegisterRuntimeProcess` and `ReportRuntimeProcess` is the exception: it
receives the Bridge client and owns its own short registry transactions,
because promotion must never run inside a Session transaction. Bridge remains the Runtime RPC owner and
Job Runner remains the reconciliation owner. Mixed owner tests live in
`integration/` and call each owner's actual production entry points.

Image-store attachment GC logs INFO `bridge.attachment.gc_completed` with
`attachment.deleted` and `attachment.failed` for every successful pass, including
an empty one. Deletion failures log WARN `bridge.attachment.gc_partial`; a failed
scan logs ERROR `bridge.attachment.gc_failed`.

Transient-attachment GC emits one bounded summary for every completed pass,
including an empty successful pass. Partial deletion failures and failed scans
retain their warning/error classifications and aggregate counts; summaries
contain no object keys or per-row records.
