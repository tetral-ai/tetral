# job-runner

## Responsibilities

Job Runner is its own process that consumes `runtime_input`,
`runtime_recovery`, `runtime_config_update`, `cleanup_session` and
`session_delete_cleanup` Queue jobs. It binds Sessions to Runtimes, delivers
commands directly to the bound Runtime's registered address, retires silent
Runtime incarnations, and finalizes hot-state cleanup. It has no inbound
business gRPC surface. [Bridge](../bridge/README.md) owns Runtime RPC
acceptance, receipts and durable context reads.

## Process lifecycle

`cmd/job-runner` owns its database pool, Queue client, Queue wake listener,
acquisition coordinator, the Runtime observer and outbound Runtime clients.
Startup validates configuration, schema and the database account before
opening listeners or business clients. Shutdown closes acquisition first and
stops the observer. Already running jobs keep their Queue heartbeats and
settlement clients through `TETRAL_DRAIN_TIMEOUT_MS` (30000 by default). At
expiry their work contexts are cancelled, then jobs, the observer and Queue
notifications join before native channels and Blob/database clients close. A
lease response observed after acquisition closed starts no Runtime command:
each of its jobs returns through Queue `ReleaseUnstartedJob` (see
[Acquisition](#acquisition)). `TETRAL_CANCEL_JOIN_TIMEOUT_MS` defaults to 5000;
exceeding it, the executable exits with status 1 at the original
drain-plus-join deadline, without closing dependencies beneath live workers.
Reusable runners still join before resource closure. Readiness is the
process's own.

The process uses shared `internal/workload` diagnostics: `info` by default;
`TETRAL_LOG_LEVEL` accepts `debug`, `info`, `warn` or `error`. Metadata and bounded
record, limiter and sink controls are read once at boot; changes require a
process restart. The owned sink closes after business resources with a bounded
shutdown budget. Diagnostic backpressure never becomes Queue or receipt
custody. Health metrics expose diagnostic drop/failure counts. Secrets, token
contents and connection credentials are excluded from diagnostic records.

`TETRAL_DB_MAX_OPEN_CONNS` defaults to 20 and must be at least 2. One connection
belongs to the Queue listener; at least one remains for business transactions.
Queue insertion and wakeup share a transaction. The notification payload for
Job Runner work is the transient wire value `bridge`, which Queue producers and
this listener share through `ConsumerClassJobRunner`. Hints carry no work:
reconnect triggers catch-up, and Queue's retry hint (at most 1000 ms) bounds
the wait after a lost or coalesced hint. A retirement sends the same hint, so
handed-back inputs are leased again at once.

Configuration and wire identifiers keep their established names when process
ownership moves: boot keys use `TETRAL_BRIDGE_JOB_RUNNER_*` names and the
default Queue lease owner is `bridge-job-runner`. Diagnostics name the owner:
records carry `service.name` `job-runner`, the acquisition and delivery-attempt events
use the `job_runner.` prefix, and transaction labels use `jobrunner.*`. Runtime
calls and Queue calls carry Job Runner's role token (`TETRAL_ROLE_TOKEN`).
Runner reads the object store for Session cleanup.

## Acquisition

Queue chooses the work; the Runner supplies only capacity. The coordinator owns
`TETRAL_BRIDGE_JOB_RUNNER_MAX_JOBS` slots (default 8, bounded by the Queue
direct-lease transport maximum). With no request in flight it reserves every
free slot and makes one `LeaseJobRunnerJobs` call (2000 ms deadline) carrying
only that count, the lease owner and the lease duration; Queue selects
workspaces and kinds as described in the
[Queue contract](../queue/README.md#direct-job-runner-leasing). No workspace is
listed. Each returned job starts at once in its own slot; `processRuntimeJob`
keeps its malformed-input custody and finalization-replay gates and its initial
synchronous Heartbeat before any Runtime delivery. A slot frees only after the
job, its heartbeat and its final Queue transition finish, and that completion
wakes acquisition even while other jobs still run. No request is made while
every slot is busy, and leased work never waits in a local backlog.
`jobrunner_slots_limit` is the slot count and `jobrunner_slots_in_progress` the
slots running a job.

Each job runs in a `job_runner.run_job` span that continues the job's
`trace_context`, the trace its producer enqueued it under (a new trace when it
has none), so the job's records, its Runtime and Queue calls and their
`traceparent` metadata carry the producer's trace ID.

A response with jobs is followed immediately by a request for the remaining
free slots. An empty response waits for Queue's `retry_after_ms`, a committed
Job Runner notification or listener reconnect, or a slot completion, whichever
comes first; the wake generation is captured before each request, so a
notification during the request is not lost. A failed request backs off
100, 200, 400, 800, then 1000 ms, and any successful response resets it. There
is no Runner poll-interval setting.

`TETRAL_BRIDGE_JOB_RUNNER_LEASE_DURATION_MS` must be between 5000 and 300000
(default 30000), and the heartbeat interval must stay below it; startup rejects
other values before serving. When acquisition closes while a request is in
flight, the jobs it returns are not dispatched: each goes back through
`ReleaseUnstartedJob` with a 1000 ms deadline, at most MaxJobs at a time, which
restores its prior attempt count. A failed release is logged and the lease
expires normally.

## Binding, retirement and cleanup

### A Runtime's authority

A Runtime identity has incarnations, one per start: each registers its
address and capacity (Bridge), and becomes current at its first committed
accepting report if its registration is later than the last promoted one; the
previous current incarnation is retired in that transaction. Every report
moves `runtime_process_liveness.reported_at`. `runtimecontrol.ProcessStandingTx`
decides, under the process row's lock and by the database clock read after it,
whether an incarnation may still act: one whose last report is older than the
freshness limit (10 s by default, equal still in time) is overdue. A report, a
write by the Runtime, a placement and the observer all decide this way. A
report that finds its incarnation overdue retires it and is refused in one
transaction (`dbconnect.CommitThenRefuse`); a write, a delivery or a placement
that finds one overdue rolls back, retires it in a transaction of its own and
is refused only after that commits (`runtimecontrol.RetireThenRefuse`), so a
placement leaves its input owed for the next attempt. A late report never
renews an incarnation, and a retired one stays retired.

`runtimecontrol.RetireProcessTx` hands back in the retiring transaction, for
every Session bound to the incarnation at once: under each Session's
arbitration lock it repairs the Session's threads (below), returns every input
the binding held to `queued` with one job each, deletes the binding and clears
the Session's runtime status binding and cleanup due time. Another Runtime's
Sessions are untouched. A delivery answer that arrives later finds no binding
and installs nothing.

### The observer

`RuntimeObserver` runs in Job Runner every report interval (2 s): it lists the
current incarnations whose last report is overdue (`OverdueProcesses`) and
retires each in its own transaction (`RetireOverdueProcess`), so a silent
Runtime is retired with no traffic and no successor, an idle one included. Each
retirement writes `job_runner.runtime_process.retired` with the Runtime, the
incarnation and the numbers of Sessions and inputs handed back; a failed look
writes `job_runner.runtime_observer.failed`. An incarnation in time is never
retired by it.

### Placement

A Session with no binding is bound at its next owed input
(`ProcessTargetResolver`). Under each candidate's process row lock, in
`(runtime_id, runtime_process_id)` order, the candidate must be current,
accepting, in time by the database clock, and hold fewer bound Sessions than
its registered capacity; the first that qualifies gets the binding, whose ID and
generation the same transaction writes to `session_runtime_status`. A candidate
found overdue is retired on the way, and that retirement commits even when
nothing is placed. Two placements contending for the last place serialize on
the process row lock, so only one gets it. A bound Session whose incarnation is
draining or not in time keeps its binding and gets no new one.

When no Runtime qualifies (`runtime_placement_unavailable`,
`runtime_binding_not_available`, `runtime_binding_retired`), a
`runtime_input` (other than an interrupt) or `runtime_recovery` job is deferred:
it goes back to pending without using an attempt (Queue `Defer`, with the
retry policy's backoff, at most one minute), however many times. The input and
its job stay; nothing ends the input and no `session.error` is written for want
of a Runtime. Each attempt writes one `runtime_placement` record with the
Runtime, the incarnation and the outcome.

For `runtime_input` the runner reconciles referenced events first — all
already processed → stale with no command; superseded by a processed
interrupt fence → never delivered — then upserts the delivery-inbox row and
sends the typed command to the bound incarnation's registered address
**directly**. At each interrupt claim it also cancels older same-thread
pending message jobs below the interrupt fence — inputs the user retracted by
interrupting. Their source events are stamped processed with one feed revision
in that same transaction. Accepted inputs remain Bridge-owned.

### Thread repair at retirement

Under the Session arbitration owner and binding fence, durable evidence is
reconstructed per Thread. Threads already owned by an exact interrupt keep
their open Request and control custody for the replacement interrupt owner;
unaffected Threads with unfinished work are repaired independently. For each
included repair scope, unfinished
request spans close as errors (`runtime_lost`, original
`model_request_id` reused). Nonterminal `pending` or `resolving` tool routes
remain durable, including reconstructible `resolving` / `allow` routes, with
the old Runtime scope fenced. The replacement continues
the same tool identity and eventually commits exactly one terminal result;
repair does not synthesize a result for these retained routes. Other
orphaned public tool uses receive exactly one terminal result
(`spawn_agent` / `send_message` settle delivery-aware by their
`delivery_id`, keyed on the durable inter-agent delivery state); a delivered-
but-uncommitted input replays from the inbox; pending waits owned by the lost
binding are cancelled; every included scope the loss left unsettled
resolves to idle with its `session.error` — **except** a scope whose committed
Request End already owns provider reschedule, where repair retires only the
lost residency row and preserves the accepted retry facts, and an interrupted-then-
lost scope, which settles quietly as `end_turn` with no error because the
user's own processed `user.interrupt` (the thread's highest-sequence committed
input) is the durable proof the stop was requested; the retry budget resets.
It queues one `runtime_recovery` job per thread whose stored facts
(`runtimecontrol.ThreadFactsTx`) owe work: an open request, an owed error, a
due closing or continuation, a run whose calls are out, an interrupted run, a
rescheduling thread, or an idle thread with an open model request. A Session
with nothing owed gets no recovery job and no thread row change; its next input
binds it to another Runtime through placement. Provider text is never
reconstructed — only ledgers are repaired.

For each closed request whose Thread is not interrupt-owned, repair then
appends to that request's Assistant message only the Tool facts its immutable
Tool events prove and its parts lack. Candidates are scalar event identities
in event order: a Tool Use yields its call, an ordinary or MCP result yields a
result keyed by the call ID of the Tool Use it references, and a synthetic
invalid-tool repair yields its call then its result. Each candidate is
anti-joined on the message's part-identity index; at most 128 missing
candidates are selected per page, with keyset continuation under the held
fence, and only those are projected from their event projections (numbers
decoded without a float64 round trip) and appended through the shared
`runtimecontrol` primitive. Existing parts are never read, validated or
rewritten, a repeated repair writes nothing, and a request without an
Assistant message stays without one. Repair adds no reasoning, so the
admitted reasoning counters are unchanged.

### Cleanup order (hot Runtime state only)

1. The Runtime accepts `CleanupSession` and clears its hot state (or its incarnation is retired), proving no active run can still resolve a wait;
2. durable `approval` waits remain for a later confirmation;
3. the binding's delivering inputs go back to Queue with their jobs and its accepted ones stay as they are, because the Runtime accepts the cleanup only while it holds no accepted input, except the notices the Runtime hands back: the main thread's accepted `replaced` machine notices and each thread's accepted drive sync reports still accepted under the binding go back to `queued` with no binding and one new job each, through `runtimecontrol.HandBackAcceptedNoticeTx`, in the settlement's transaction, whether or not the Runtime still held their thread and called `HandBackThreadInputs` itself; an accepted addition or removal stays as it is (`TestAReleaseHandsBackTheNoticesItsBindingStillOwesWhetherTheirThreadIsResidentOrNot`); when the pod is proven gone, its inputs go back as pod-loss repair hands them back; then the Runtime binding and `session_runtime_status` finalize after those settlements are durable;
4. durable `session_threads`, `session_events` and `session_messages` are never deleted by TTL cleanup.

The settlement of a cleanup's answer, `completed` and `duplicate` alike,
clears the binding only while the process the binding names may still write
for the Session (`processMayWriteTx`: the incarnation row locked and
`Process.MayWrite`, current, not retired and past `starting`). When another incarnation was promoted first,
the settlement acknowledges the cleanup's job and leaves the binding and its
claim to the retirement, which hands the rows back; whichever comes first,
each row is queued once with one job.

**The tree fence.** The cleanup alarm is a hint and may be stale (armed while
children still run); the **claim** carries the proof. Inside the claim
transaction — which holds the `session_runtime_status` row lock and which
finalize re-executes — the claim additionally proves no `session_threads` row
is busy (`running` or `rescheduling`; `idle`, `requires_action`,
`closed_for_runtime`, `terminated`, `failed` are quiescent, and
`requires_action` is expressly quiescent — an approval may wait days on a
durable, wake-fenced confirmation). A busy result **reschedules at both
enforcement points** (clearing `cleanup_job_id`, `cleanup_claimed_at`,
`cleanup_enqueued_at` and pushing `cleanup_after` forward); a bare stale result at
finalize would strand `cleanup_job_id` set on a past-due row forever. At every
preparation of the claim's job, a Session that owes an input
(`runtimecontrol.SessionOwesInputTx`: a mailbox row of a kind that starts a run,
`queued`, `delivering` or `accepted`, or a queued `runtime_recovery`) is
rescheduled in the same way and gets no `CleanupSession`: the input, which the
API may have accepted after the claim, still has a run to start, whether its
job waits out a retry or the Runtime already holds it. The cleanup thread is
the Session's main thread.

**Lease authority.** Every step of a `cleanup_session` job that writes asserts
the job's exact current lease first, in its own transaction: the preparation
before it claims, re-arms or resets anything, and the busy, completed, stale
and exhausted closings before their writes. A holder whose lease is gone, or
now another worker's, changes nothing, settles nothing and gets
`authority_lost`; a closing whose acknowledgment does not settle rolls its
writes back and gets `authority_lost` too. The one exception is the replay of
an exhausted closing whose job is already `dead_lettered`: it changes nothing
and answers `duplicate` with its lease reported settled, since the job's
terminal is already written.

**Archived Sessions.** The claim takes an archived Session as it takes an
active one; the archive made it due at once. The transaction that clears the
binding after a `completed` or `duplicate` answer, or after its incarnation is
gone, first ends each turn that waits only for its continuation
(`runtimecontrol.WriteReleaseThreadStepsTx`), and the retirement hand-back of an
archived Session hands back the binding's inputs as the active repair does, then
ends those turns and clears the binding; it queues no recovery. The Runtime-side eviction refusal (`session_busy`
while any run slot is active or any thread's accepted-input queue is non-empty)
remains the final authority.

**Delete exception.** The `session_delete_cleanup` branch clears hot Runtime
custody, then deletes the Session's image store attachments
(`imagestore.DeleteSession`: every row, and the bytes no other Session's row and
no upload entry names; a failure retries the job with
`attachment_cleanup_failed`). Each transaction that removes rows asserts the
job's exact lease, and a worker whose lease is gone removes nothing more and
answers that it lost its authority; the removal of the bytes is idempotent and
the next holder repeats it. It keeps the Session's `session_background_tasks`
rows, the history of its tasks.

## Delivery and custody

### Delivery and durable wake machinery

- **Contract.** Message producers commit `session_runtime_inbox` and Queue
  custody beside their source facts. The Job Runner (`job_runner.go`,
  `runtime_delivery.go`) binds that existing custody, sends typed commands to
  the bound Runtime, and maps replies onto queue transitions.
  Child completion returns to the parent through one
  `agent.thread_message_sent` envelope written in the child's settling
  transaction (`completion_mail.go`), with a durable agent-mail wake enqueued
  in the same transaction.
- **Lifecycle.** Completion is decided by an event discriminator, never by stop
  reason alone: a clean `end_turn` mails a completed envelope; `retries_
  exhausted`, an `end_turn` carrying a terminal `session.error`, and a child-
  scoped termination mail an errored envelope; a processed `user.interrupt`,
  `requires_action`, reviewer settlements, and retirement hand-backs mail nothing.
- **Invariants a replacement must preserve.** There is no settled-without-mail,
  mail-without-Inbox, or Inbox-without-Queue birth state. Completion replay
  joins the same durable identities; delivery never scans the event ledger to
  reconstruct custody. Delivery targets the bound Runtime directly, never a
  load-balanced service. A leased interrupt owns only its target Thread lane:
  later inputs still commit their Event, Inbox, and Queue custody, sibling
  Threads continue, and no later target-Thread job is leased until the
  interrupt's atomic Request End,
  Tool settlements, and receipt are durable and its Queue job is acknowledged.
  Runtime acceptance alone never acknowledges an interrupt. Exact receipt
  replay acknowledges without another Runtime call; a 30-second interrupt send
  timeout covers command admission through Tool cancellation/join, durable
  closeout writes, and receipt return. A caller timeout remains outcome-unknown
  and retains the same barrier and attempt identity. A retirement may
  transfer that identity only while attempts remain. At exhaustion, the exact
  live Queue lease owner replays a receipt or terminalizes the target Thread;
  only main-Thread exhaustion terminalizes the Session. An interrupt that the
  Runtime committed while its interrupted run still owes its closeout is
  terminalized the same way, and its mailbox row stays `committed`. Neither path
  sends the interrupt to a replacement Runtime.
- **Inputs that never start a run.** A `machine_message` input (a change to one
  of the Session's computers, written by `internal/computer.WriteMachineMessageTx`)
  and a `drive_sync` input (a machine's drive sync report, written by
  `internal/runtimecontrol.StoreDriveSyncReportTx`, whose payload is
  `{"task_id", "computer_id", "drive_sync"}`) carry no events and never place
  a Runtime. Under the Session mutation lock,
  preparation reads the Session's binding: with none, an `added` or `removed`
  message is accepted unbound (the next load reads the computer rows) and any
  other stays queued, and the job completes; with one, the input is claimed and
  sent to that Runtime as `AcceptNonStartingInput`, and an accepted or duplicate
  reply accepts it. The transaction that creates a binding enqueues one job for
  each queued such input without an active job, in creation order. A retirement,
  and an idle cleanup that finds the Runtime retired, hand accepted
  ones back to Queue and return a delivering one to queued with its job, which
  then delivers it to the Runtime holding the Session, if any; a Runtime's own
  release, an idle cleanup it accepts included, leaves accepted ones as they
  are and returns a delivering one to queued with its job.
  Such an input or its job never makes the Session look busy to a Session
  update or a thread archive.
- **Retirement delivery custody.** A delivering input returns to queued without
  its lost binding. Ordinary inputs retain an active job lease so its holder
  can prepare against the replacement Runtime; a pending job becomes due
  immediately. Interrupt control and agent mail instead reset their jobs to
  pending under their existing recovery rules. `runtimecontrol/input_custody.go`
  owns this hand-back. An approval review is not handed back: in the same
  transaction the reviewer thread's loss repair
  (`runtimecontrol/loss_repair.go`) cancels that thread's accepted or
  delivering reviews of exactly the lost binding, so the next review is a first
  one (`TestPostgreSQLRuntimeAReviewOfALostBindingEndsAtTheRetirementAndTheNextBindingHandsOffItsReviewer`).
  A review row otherwise ends by its reviewer's commit, an interrupt of the
  parent thread or the Session's termination.
- **Agent-mail custody.** Child creation atomically persists the child, context
  prefix, first mail, Inbox row, Queue job, and spawn receipt. First and later
  mail then share one delivery path: `CommitInputs` makes the Message durable,
  Runtime admits that input into hot state, Bridge records the agent-mail-only
  accepted transition, and JobRunner acknowledges the exact Queue lease.
  Request Start remains a Runtime declaration and is never delivery or ACK
  authority. If the accepted Runtime is lost before Request Start, the generic
  retirement returns the same durable input identity to Queue custody. At
  exhaustion, a finalization-only lease performs no Runtime call and atomically
  fails only the target subagent, settles the exact Inbox and Queue custody, and
  emits one existing completion notification to its parent. A mail that the
  sub-agent's run took is its run's: at exhaustion only the job is
  dead-lettered, and neither the sub-agent nor its row changes.
- **Exhaustion of an input that a run took.** Every exhaustion path (the
  general one, a task notification, mail to the main thread, a sub-agent's
  mail) leaves a mailbox row that a run took as it is and writes no
  `session.error` for it; the job ends dead-lettered, and the run commits the
  input once. When the Runtime is then retired or the Runtime releases the binding,
  the row goes back to the Queue with a new job and its run's name, since its
  own job is spent. Beside it, an ordinary input that no run took and whose
  job is still leased at the hand-back gets no new job: at a retirement a
  delivering one keeps the lease, so its holder prepares it against the next
  binding, and otherwise its job goes back to pending
  (`TestPostgreSQLRuntimePodLossPreservesActiveQueueCustody`,
  `services/job-runner`). The next binding commits the handed-back row
  from its cold load, and the new job may run before or after that commit:
  when the commit comes first, the new job is acknowledged with no delivery;
  when the new job runs first, it delivers the input once to the next binding,
  the row is `accepted` and the job acknowledged, and the commit then commits
  it, after which no job delivers it again
  (`TestATaskNotificationThatARunTookAndWhoseDeliveriesRanOutIsHandedBackWithItsRunAndCommittedOnceUnderTheNextBinding`,
  `integration`, both orders). A row that no run took is dead-lettered with one
  `session.error`
  (`TestATaskNotificationWhoseDeliveriesRunOutStaysWithTheRunThatTookItAndIsDeadLetteredOtherwise`,
  `integration`;
  `TestAnAgentMailWhoseDeliveriesRunOutStaysWithTheRunThatTookItAndIsDeadLetteredOtherwise`,
  `services/job-runner`).
- **A client's answer at exhaustion** (`endExhaustedAnswerTx` in
  `runtime_delivery.go`). The transaction that writes the input's
  `session.error` and sets the row `dead_lettered` also gives the answered call
  its result by its stored state and writes the thread's step under the row's
  `runtime_input_id`: nothing for a thread with an open run; an idle with
  `requires_action` naming only the calls that still wait; the closing write of
  a failed turn when the row holds `turn_error`; otherwise an idle with
  `retries_exhausted`. After such an idle, when no thread runs, the same
  transaction writes one further Session `session.status_idle` built from the
  thread rows. A row that a run took is its run's, and the end of its job
  writes nothing.
- **Conformance.** Runner-owned:
  [job_runner_test.go](job_runner_test.go),
  [runtime_delivery_test.go](runtime_delivery_test.go),
  [runtime_delivery_store_test.go](runtime_delivery_store_test.go),
  [runtime_delivery_exhaustion_test.go](runtime_delivery_exhaustion_test.go),
  [completion_mail_test.go](completion_mail_test.go),
  [completion_mail_delivery_test.go](completion_mail_delivery_test.go).
  Cross-owner compositions:
  [completion_mail_test.go](../../integration/completion_mail_test.go),
  [completion_mail_delivery_test.go](../../integration/completion_mail_delivery_test.go),
  [runtime_pod_lost_delivery_repair_test.go](../../integration/runtime_pod_lost_delivery_repair_test.go).

### Runtime recovery

- **Contract.** A `runtime_recovery` job names one Session Thread and exactly
  one source: an event-origin `source_event_id` or a handoff-origin
  `handoff_id` written by Bridge's `ReleaseRuntimeBinding`. A payload with both
  or neither is invalid. Partition and dedupe keys must equal the payload's
  canonical keys (`runtimecontrol.RecoveryDedupeKey`).
- **Source verification.** Under Session arbitration and the exact live Queue
  lease, `runtimecontrol.VerifyRecoverySourceTx` accepts a handoff source only
  while the exact handoff Thread row has the `RECOVER` disposition and records
  this leased job's Queue ID, and no later handoff of the Session has a higher
  binding generation. Whatever its source, a job is current only while no
  later `runtime_recovery` job of the same Thread stands in the Session's
  partition: the job of the latest release or repair is the Thread's one
  recovery, whether a handoff or a retirement queued it. A source that is no
  longer current is acknowledged as a duplicate without a Runtime call.
- **Delivery.** Activation resolves the current binding through the
  process-aware target resolver, marks the Session running and sends
  `RecoverThread` to the bound Runtime with the source and a `RecoveryLeaseRef`
  naming the exact job, lease token, partition and dedupe keys.
- **Exhaustion.** When attempts are exhausted, or a rejection is not
  retryable at any attempt, the exact live lease owner
  records `runtime_recovery_exhausted` through the shared termination
  settlement. A main Thread terminalizes the Session and its pending recovery
  custody; a child Thread is terminalized alone, its exact lease is
  dead-lettered and the Session's status follows its other threads, with or
  without a binding; the main thread's own status and events stay as they
  are. A Session that is already
  terminated cancels the lease without another termination.
- **Conformance.**
  [runtime_handoff_test.go](runtime_handoff_test.go),
  [runtime_delivery_store_test.go](runtime_delivery_store_test.go);
  cross-owner:
  [runtime_delivery_store_test.go](../../integration/runtime_delivery_store_test.go),
  [replica_runtime_handoff_test.go](../../integration/replica_runtime_handoff_test.go).

### Runtime Inbox custody

`claimRuntimeInboxDeliveryTx` (`runtime_delivery.go`) binds the Inbox custody
that an input's producer created to the selected Runtime. A
`session_runtime_inbox` row is never rebuilt from a Queue payload, and
`LoadContext` never projects it into context.

| Status | Meaning | Writer |
| --- | --- | --- |
| `queued` | the source fact and its Queue custody are committed | the input's producer |
| `delivering` | the custody is bound before the send | `claimRuntimeInboxDeliveryTx` |
| `accepted` | execution custody is durably witnessed | `MarkRuntimeInputAccepted` |
| `committed` | the inputs are durably committed | `CommitInputs`; for a task notification, `CommitTaskNotificationResult` |
| `cancelled` | superseded or retracted | the interrupt fence |
| `dead_lettered` | an invariant or exhaustion terminal | finalization |

- An `accepted` row stays owned without an active Queue job; only the exact
  binding-loss reconciliation hands it back to Queue custody. A reclaimed lease
  whose input the current binding already accepted is settled without calling
  Runtime again (`settleCurrentBindingAcceptedRuntimeInputTx`). That check runs
  before the target availability gate, so a Runtime that cannot be reached
  cannot exhaust accepted custody.
- A leased task notification of a Thread whose close, or an ancestor's, is in
  progress moves from Queue custody to the dormant Inbox row (`deferLeasedTaskNotificationTx`) under the
  Session mutation lock, so the close fence and the Inbox transition have one
  winner with the notification's commit and resume. A notification that a run
  took is not deferred: its acceptance is recorded, or its delivery prepared,
  as without a close, and the close's interrupt commits it once
  (`TestAChildCloseAdmittedBeforeTheAcceptanceOfATaskNotificationLeavesAClaimedOneToItsRunAndParksAnUnclaimedOne`,
  `integration`).
- An interrupt passes the same authority check twice: in preparation, before any
  binding or Inbox work, and in a last transaction just before the send
  (`InterruptDeliveryAuthority`), so a lease lost after planning never reaches
  Runtime. A command already in transport is fenced by Runtime's echoed
  capability and Bridge's closeout validation. An interrupt of an idle Thread
  without a binding is settled under the Session and lease authority without
  placing a Runtime (`settleUnboundIdleInterruptTx`); a Thread waiting for an
  approval still takes the ordinary interrupt closeout.

## Direct command transport and policy

Job Runner dials the address the incarnation registered, without encryption
(the processes are on one machine or a private network), and sends its role
token on every call; the Runtime serves its command methods to the `job-runner`
role only.

The process retains channels until its users join. Each direct command has one
attempt; Queue owns later delivery and receipt recovery.
The descriptor-complete policy covers AcceptInput, RecoverThread, AcceptAgentMail,
AcceptTaskNotification, AcceptNonStartingInput, Interrupt, ResolveToolConfirmation,
ApplyRuntimeConfig and CleanupSession. Each initial attempt bound is 30000ms and can
be configured with `TETRAL_RUNTIME_<METHOD_IN_SNAKE_CASE>_TIMEOUT_MS`.
`TETRAL_BRIDGE_JOB_RUNNER_SESSION_IDLE_CLEANUP_MS` (milliseconds, default
1800000, equal to Bridge's `TETRAL_BRIDGE_SESSION_IDLE_CLEANUP_MS`) is
the Session idle time: each due time that Job Runner sets, after an input
that starts no run, at a busy cleanup and at a dead-lettered cleanup, is its
transaction's time plus it. Caller and lease deadlines remain
shorter where applicable. The interrupt plan and native client consume
that same typed policy rather than separate fixed limits.

A command that the client's own send cap refuses before transmission
(`runtimeCommandPayloadTooLargeError`) dead-letters its input under its own
error kind and is never retried; only a `RESOURCE_EXHAUSTED` that the Runtime
returns, reporting itself at capacity, stays retryable
(`runtimeDeliveryResultFromSendError`).

## Shared durable boundaries

`internal/runtimeconfig` interprets the Session-pinned agent version's system
configuration and installed tool families/policy.
`internal/runtimecontrol` owns reusable locks, fences, receipts and atomic
settlement projections. Runner projects its owned RuntimeJob into explicit
custody DTOs; Queue lease identity remains Runner-owned. Helpers receive the
caller's transaction so context mutations and exact Queue ACK/NACK remain
atomic. Shared packages never import Bridge or Runner business code.

When input admission clears an idle cleanup timer but delivery
ends before a run starts, terminal settlement calls
`runtimecontrol.EnsureIdleCleanupScheduledTx`. It restores the missing deadline
while retaining an existing aggregate idle event and cleanup ownership. If the
Session never published a status event, the same guards first publish its
session-wide idle fence, deriving `end_turn` when no thread idle exists. This
does not alter its original `idle_since` or recover historical stuck cleanups.

An interrupt for an idle thread in an idle Session with no Runtime binding is
processed locally and its input/job cancelled; no Runtime is placed just to
interrupt it. Bound Sessions and threads waiting for approval keep their normal
Runtime interrupt closeout.

Retirement repair selects each thread by its own running/rescheduling state or
open model/tool work. Aggregate Session activity alone does not make a finished
main turn eligible for another error or idle event. Its repair of an open request
counts one attempt through `runtimecontrol.CountRetryAttemptTx` against
`TETRAL_PROVIDER_RESCHEDULE_BUDGET` (default 3), or against
`TETRAL_COMPACTION_RESCHEDULE_BUDGET` (default 2) for a summary request
(`internal/runtimecontrol/loss_repair.go`). Job Runner and Bridge both parse
them with
`runtimecontrol.RescheduleBudgetsFromEnv`, so both count against one number:
an empty value takes the default, a budget is an integer from 0 to 10, and a
service refuses to start on any other value.

Every settlement that puts a thread idle or running again (retirement repair, a
failed delivery, recovery activation) ends by calling
`runtimecontrol.RefreshSessionStatusTx`, the one writer of the Session's change
between `running` and `idle`; Job Runner itself writes only the binding and
cleanup columns of `session_runtime_status`.

## Testing

`TestPostgreSQLJobRunnerRunsLeasedJobUnderItsProducerTrace`
enqueues under a trace, leases through the Queue service and checks that the
Runtime delivery and the attempt record carry the producer's trace ID.

Owner-local unit and PostgreSQL suites are in this directory; real Bridge and
Runner compositions are in `integration/`. Bun and Blob fixtures retain their
declared dependencies. The command tests enforce schema/capacity failure
before listeners and clients; Kubernetes lifecycle tests prove watch workers
join before Stop returns.
`integration::TestServiceCommandsRefuseABadEnvironmentAndEndOnSIGTERM/job-runner`
runs the command as the image builds it, in the image's base laid out as its
Pod: the service-account and store-trust mounts and `KUBERNETES_SERVICE_HOST`
and `KUBERNETES_SERVICE_PORT` pointing at a stand-in Kubernetes API that answers
only the Pod and EndpointSlice lists and watches. It becomes ready, is still
running one second after it became ready, and exits 0 within 20 seconds of the
SIGTERM sent then. Run repository `make test-affected` for the declared owner
closure and managed dependencies; direct database tests require an
administrative test DSN and create restricted private clones.

Acquisition and repair controls are `job_runner_slots_test.go` (slot refill,
release after closure, retry hint and capped backoff, slot gauges),
`runtime_pod_loss_repair_test.go` (startup, signal and deadline runs; bounded
pages and mutations), `runtime_binding_discovery_test.go` (the discovery
functions under the installed role, the Runner's only cross-Workspace reads,
including a plan check that the page limits a primary-key range scan and probes
one index per raw row) and the composed
`integration/job_runner_loop_developer_test.go`, which drives `RunJobRunnerLoop`
over the generated Queue client with work admitted through the public API in
two Workspaces, the
notification listener and the timer paths.

New process/placement/lifecycle controls include `runtime_visibility_test.go`,
`runtime_placement_test.go`, `runtime_load_probe_test.go`,
`runtime_command_policy_test.go`, `queue_client_test.go`, and the real
`integration/replica_placement_test.go` PostgreSQL composition. Process freshness
uses the shared `TETRAL_RUNTIME_PROCESS_FRESHNESS_MS` setting (10000), validated
with the registration/report interval policy consumed by Runtime and Bridge.

`message_parts_test.go` drives Pod-loss repair under the real Job Runner role
with a statement tracer: it appends exactly the missing call and result facts
in event order, keeps existing part rows and reasoning counters unchanged,
preserves numeric input tokens, writes nothing on a repeated repair, creates no
Assistant message for a request without one, and leaves the baseline
`{text,truncated}` completion to fail the next context read.
