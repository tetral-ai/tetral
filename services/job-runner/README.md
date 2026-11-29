# job-runner

## Responsibilities

Job Runner is an independent Deployment and ServiceAccount that consumes
`runtime_input`, `runtime_recovery`, `runtime_config_update`, `cleanup_session` and
`session_delete_cleanup` Queue jobs. It declares and replaces Session Runtime
bindings, delivers commands directly to their bound Pod, reconciles lost Pod
custody, and finalizes hot-state cleanup. It has no inbound business gRPC
surface or TokenReview receiver. [Bridge](../bridge/README.md) owns Runtime
RPC acceptance, receipts and durable context reads.

## Process lifecycle

`cmd/job-runner` owns its database pool, Queue client, Kubernetes visibility
watches, Queue wake listener, acquisition coordinator, Pod-loss repair owner
and outbound Runtime clients. Startup validates configuration, schema and
runtime role before opening listeners or business clients. Shutdown closes
acquisition first and cancels the repair owner.
Already running jobs keep their Queue heartbeats and settlement clients through
`TETRAL_DRAIN_TIMEOUT_MS` (30000 by default). At expiry their work contexts are
cancelled, then jobs, the repair owner and Queue notifications join before
native channels, Blob/database clients and visibility watches close. A lease
response observed after acquisition closed starts no Runtime command: each of
its jobs returns through Queue `ReleaseUnstartedJob` (see
[Acquisition](#acquisition)). `TETRAL_CANCEL_JOIN_TIMEOUT_MS` defaults to 5000; exceeding
the executable exits with status 1 at the original drain-plus-join deadline,
without closing dependencies beneath live workers. Reusable runners still join
before resource closure. Drain plus join may not exceed 35000 ms, reserving
10000 ms within the 45-second Pod grace for proxy and scheduling. Bridge cancellation does not stop these
resources. Health readiness depends on synchronized Pod/EndpointSlice visibility.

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
the wait after a lost or coalesced hint. The same connection maps the
`runtime_process` payload, which Bridge sends after committing a Runtime
process takeover, to a Pod-loss repair request; it leases no work.

Configuration and wire identifiers keep their established names when process
ownership moves: boot keys use `TETRAL_BRIDGE_JOB_RUNNER_*` names and the
default Queue lease owner is `bridge-job-runner`. Diagnostics name the owner:
records carry `service.name` `job-runner`, the acquisition and delivery-attempt events
use the `job_runner.` prefix, and transaction labels use `jobrunner.*`. Runtime
outbound calls use projected internal gRPC audience credentials.
Kubernetes visibility uses its separate Kubernetes API audience credential.
Runner receives Blob credentials for Session cleanup.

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

## Binding, repair and cleanup

### The binding fence and pod visibility

The binding names the Pod UID and the registered `runtime_process_id` for
one process boot. Session arbitration, the exact binding row and a shared
process-row lock fence each mutation. Promotion holds the matching process row
until earlier admitted mutations commit or roll back. Report time lives apart
from lifecycle, in `runtime_process_liveness`, which Bridge writes at
registration (no report yet) and on every successful report; an unchanged
report updates only that row. The installer grants Runner SELECT on the global
process tables and EXECUTE on the two fixed lock-only functions, one for the
process row and one for its liveness row; Bridge owns registration, promotion
and liveness writes.

Delivery, placement, cleanup and proactive loss repair share one process-aware
classifier. Every delivery store, in production and in tests, is built with a
target resolver; there is no mode that reads a binding directly and skips the
classifier. A store without a resolver fails delivery and cleanup decisions with
retryable `runtime_visibility_unavailable`. Compositions supply Kubernetes
observations through `jobrunnertest.BindingVisibility`, which shows the Pods of
committed bindings as ready and never proves loss, so delivery still requires a
current accepting process:

| Rechecked evidence | Action |
| --- | --- |
| Matching committed release | Continue its handoff receipt; no loss settlement |
| Later process completed promotion on the same Pod | Fence and repair the old process binding, even after the replacement starts draining |
| Fresh GET proves old Pod absent or UID replaced | Fenced loss repair |
| Current accepting process and reusable Kubernetes target | Reuse, including an expired heartbeat |
| Draining/deleting or temporarily unready current process with fresh heartbeat | Keep custody pending; no new placement |
| Non-reusable target, expired matching heartbeat, confirming GET remains non-reusable | Fenced loss repair after locked liveness recheck |
| Missing registration, unsynchronized watcher or failed confirming GET | Retry without inferring loss |

A cached deletion timestamp, IP change or missing cache entry alone cannot
prove loss. Confirming GET runs outside Session transactions with a two-second
bound. The subsequent transaction rechecks exact binding/process and heartbeat;
a newer report or release wins over an earlier discovery-page observation.
For a current process the final decision takes Session, binding and process
`FOR SHARE`, then the liveness row `FOR SHARE`, and reads database time in a
separate statement after that lock. A report holding the liveness row
therefore commits (fresh, no loss) or rolls back (the old time decides) before
the decision, and a report arriving later waits until the decision commits. A
current process whose liveness row is missing or has no report yet is
unavailable: it is never reused and never proven lost. A retired process is
classified from the committed promotion watermark alone; its last report,
including one acknowledged while promotion committed, does not block repair.
The durable promotion watermark proves retirement independently of the new
process's current admission phase. Registering or abandoning a candidate does
not advance that watermark and cannot displace the current owner.

New placement samples two distinct eligible Pods uniformly, probes their native
PodIP:8080 `/metrics/placement` concurrently and chooses the lower resident
Session count. That page carries only the six placement series, so a Pod whose
full `/metrics` page outgrows the 256 KiB load bound stays placeable.
One valid report suffices; ties use a uniform draw. If both fail, one further
round uses unprobed Pods. The bounded policy defaults are one second per probe,
two seconds total and at most two rounds/four distinct Pods; shorter caller
deadlines win. The owning environment keys are
`TETRAL_RUNTIME_LOAD_PROBE_TIMEOUT_MS`, `TETRAL_RUNTIME_PLACEMENT_TIMEOUT_MS`,
`TETRAL_RUNTIME_PLACEMENT_ROUNDS`, `TETRAL_RUNTIME_LOAD_MAX_BYTES` (262144) and
`TETRAL_RUNTIME_PLACEMENT_MEMORY_CUTOFF` (0.8). Required scalar samples must be
unique, finite and valid: `runtimepod_active_sessions`,
`runtimepod_session_capacity`, `runtimepod_container_memory_usage_bytes`,
`runtimepod_container_memory_limit_bytes`, `runtimepod_ready` and
`runtimepod_accepting_commands`. Unknown/unlimited container limits, full
capacity, usage at the cutoff, nonready or nonaccepting state exclude a candidate.
A real zero resident count is valid. Redirects, excess bytes and malformed
reports fail closed. There are no automatic HTTP retries.

Sampling follows rollback of the initial preparation transaction. Commit then
rechecks Kubernetes identity and current accepting process under Session
arbitration; a concurrent committed binding is reused. The committing
transaction writes the new binding's ID and generation to the Session's
`session_runtime_status` row, so the loss repair's status fence names the
binding from its first accepted input, before the Runtime writes anything. Existing valid bindings
perform no load probe. The single `runtime_placement` attempt record identifies
committed/reused custody and observed load without payloads or credentials.
Its `kubernetes.uid` and `runtime.process.id` identify the binding winner;
`runtime.placement.sampled_pod_uid` identifies the sampled choice, which can
differ when another Runner commits first. `runtime.placement.rounds` and
`runtime.placement.probes` record the bounded work, and
`runtime.load.active_sessions`, `runtime.load.session_capacity` and
`runtime.load.memory_ratio` retain the validated choice's finite load values.
`runtime_placement_probe_total`, `runtime_placement_total` and their duration
counters use only finite outcome labels. The attempt also records each probed
candidate, at most four (two per round, two rounds), as the scalar fields
`runtime.placement.candidate.<n>.*`, `n` from 1 in probe order: the exact Pod UID
(`kubernetes.uid`), observed `runtime.process.id`, the `reason` it was or was not
chosen and, when its report was valid, `runtime.load.active_sessions`,
`runtime.load.session_capacity`, `runtime.load.memory_usage_bytes`,
`runtime.load.memory_limit_bytes` and `runtime.load.memory_ratio`. A probe that
excluded the candidate gives its reason: registry unavailability,
timeout/cancellation, transport or HTTP failure, invalid metrics, response size,
admission or capacity exclusion. An eligible candidate is `selected`,
`more_active_sessions` when the other eligible one had fewer, or `tie_lost` when
the uniform tie draw chose the other. The overall reason distinguishes no
candidates, exhausted probes and selection; it stays separate from the actual
binding outcome when another Runner commits first.

Placement is the pressure point `jobrunner_placement`. An attempt with no
candidates or with every probe exhausted is a refusal counted in
`jobrunner_placement_rejected_total{cause}` (`no_candidates`, `exhausted`) and
recorded by episode (`pressure.rejecting_started`, then
`pressure.rejecting_ended` with the episode's count); a selection is an
admission. Other failures, such as a deadline or unready visibility, are not
refusals.

For `runtime_input` the runner reconciles referenced events first — all
already processed → stale with no command; superseded by a processed
interrupt fence → never delivered — then upserts the delivery-inbox row and
sends the typed command addressed to the bound pod
**directly** (never through a load-balanced service, which could livelock on
identity rejection). At each interrupt claim it also cancels older same-thread
pending message jobs below the interrupt fence — inputs the user retracted by
interrupting. Their source events are stamped processed with one feed revision
in that same transaction. Accepted inputs remain Bridge-owned.

### Repair (Job Runner, on proven-gone)

One repair owner runs independently of acquisition capacity: once at
startup, then on a 30-second deadline or a coalesced request from an observed
Pod deletion or a `runtime_process` notification, at least one second apart
and never two at a time. A run has a 25-second budget and holds no acquisition
lock; shutdown cancels and joins it before database and client closure.

Discovery pages raw binding membership across workspaces in
`(workspace_id, session_id)` key order through the Job Runner-only functions
`tetral_job_runner_binding_upper()` and `tetral_job_runner_binding_page(...)`.
A cycle captures its upper key first. A page selects at most 128 raw bindings
and joins only their process facts; it reads no Session, thread or Inbox state.
The page query runs in a read-only repeatable-read transaction under a
one-second limit, the watcher snapshot is taken after that query, and the
transaction closes before any mutation. A binding whose registered process is
past startup and noncurrent, not visibly reusable or not accepting is
nominated. Under the Session lock the mutation decides again: the binding, the
Session's runtime status naming that binding, and the process decision must
still hold, or the candidate is stale. It then hands every input of the binding
that was delivering or accepted back to the Queue as a `queued` row with a
`pending` job; a row that a run took keeps its run, and the next binding
commits it once
(`TestAfterAPodLossTheReplacementBindingCommitsTheTaskNotificationTheLostRunTookOnceAndRefusesOneNoRunTook`).
A `delivering` row with no `pending` or `leased` job that a run took, as a row
whose deliveries ran out while its run held it, goes back the same way with a
new job (`TestATaskNotificationThatARunTookAndWhoseDeliveriesRanOutIsHandedBackWithItsRunAndCommittedOnceUnderTheNextBinding`,
`integration`); one that no run took fails the candidate (`delivering runtime
input has no active queue custody`), and the binding stays
(`TestPostgreSQLRuntimePodLossRejectsADeliveringInputWithoutQueueCustodyThatNoRunTookAndHandsBackOneARunTookWithANewJob`).
It queues one recovery job per thread whose
stored facts (`runtimecontrol.ThreadFactsTx`) owe work: an open request, an
owed error, a due closing or continuation, a run whose calls are out, an
interrupted run, a rescheduling thread, or an idle thread with an open model
request. It deletes the binding and clears the runtime status's binding and
cleanup due time. A Session with nothing owed gets no recovery job and no thread
row change; its next input binds it to another Pod through placement.

The owner keeps one page of nominated candidates and drains them before reading
another page; a run attempts at most 8 candidate mutations (3 seconds each)
and reads at most 8 pages. The cursor moves past a page, including one
with no candidate, only once its candidates are owner state; a page error or an
unready watcher keeps it. Reaching the upper key ends the cycle and the run;
bindings created behind the cursor are reached in the next cycle. The two
limits bound different things. A run reads at most 8 pages of 128 raw
bindings, so 1,024 bindings is the most the scan advances in one run; it reads
the next page only once every candidate of the page before is attempted, so a
page with many candidates holds the scan back, and the number of runs that a
lost Pod's bindings take is not ceil(bindings / 1024). A run attempts at most 8
candidates, in nomination order, and a candidate whose mutation fails or is
stale takes its turn as well, so a page of N candidates takes at least
ceil(N / 8) runs and a candidate behind others waits for them: when 129
bindings of a lost Pod are candidates, 128 idle ones ahead of one running, the
running one is nominated in the 16th run and released in the 17th. Each candidate converges through the locked
mutation, which re-decides it under Session arbitration, the process lock, the
current-liveness check, the replacement fence and a fresh confirmation lookup;
a failed candidate is logged and reconsidered in the next cycle.

Under the Session arbitration owner and binding fence, durable evidence is
reconstructed per Thread. Threads already owned by an exact interrupt keep
their open Request and control custody for the replacement interrupt owner;
unaffected Threads with unfinished work are repaired independently. For each
included repair scope, unfinished
request spans close as errors (`runtime_pod_lost`, original
`model_request_id` reused). Nonterminal `pending` or `resolving` tool routes
remain durable, including reconstructible `resolving` / `allow` routes, with
the old Runtime scope fenced. The replacement continues
the same tool identity and eventually commits exactly one terminal result;
loss repair does not synthesize a result for these retained routes. Other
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
input) is the durable proof the stop was requested; the retry budget resets;
only then is the stale Runtime binding released. Provider text is never reconstructed
— only ledgers are repaired.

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
Assistant message stays without one. The weaker projection checks remain:
a completed result rebuilt from its `{text,truncated}` projection commits, and
the next context read rejects it, as before. Repair adds no reasoning, so the
admitted reasoning counters are unchanged.

### Cleanup order (hot Runtime state only)

1. Runtime Pod accepts `CleanupSession` and clears its hot state (or is proven gone), proving no active run can still resolve a wait;
2. durable `approval` waits remain for a later confirmation;
3. the binding's delivering inputs go back to Queue with their jobs and its accepted ones stay as they are, because the Runtime accepts the cleanup only while it holds no accepted input, except the notices the Runtime hands back: the main thread's accepted `replaced` machine notices and each thread's accepted drive sync reports still accepted under the binding go back to `queued` with no binding and one new job each, through `runtimecontrol.HandBackAcceptedNoticeTx`, in the settlement's transaction, whether or not the Runtime still held their thread and called `HandBackThreadInputs` itself; an accepted addition or removal stays as it is (`TestAReleaseHandsBackTheNoticesItsBindingStillOwesWhetherTheirThreadIsResidentOrNot`); when the pod is proven gone, its inputs go back as pod-loss repair hands them back; then the Runtime binding and `session_runtime_status` finalize after those settlements are durable;
4. durable `session_threads`, `session_events` and `session_messages` are never deleted by TTL cleanup.

The settlement of a cleanup's answer, `completed` and `duplicate` alike,
clears the binding only while the process the binding names may still write
for the Session (`runtimecontrol.ProcessMayWriteTx`, the predicate with which
Bridge answers `stale`). When another process was promoted on the pod first,
the settlement acknowledges the cleanup's job and leaves the binding and its
claim to the pod-loss repair, which hands the rows back; whichever comes first,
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
binding after a `completed` or `duplicate` answer, or after the pod is proven
gone, first ends each turn that waits only for its continuation
(`runtimecontrol.WriteReleaseThreadStepsTx`), and the pod-loss repair of an
archived Session hands back the binding's inputs as the active repair does, then
ends those turns and clears the binding; it queues no recovery. The pod-side eviction refusal (`session_busy`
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
  the bound pod, and maps replies onto queue transitions.
  Child completion returns to the parent through one
  `agent.thread_message_sent` envelope written in the child's settling
  transaction (`completion_mail.go`), with a durable agent-mail wake enqueued
  in the same transaction.
- **Lifecycle.** Completion is decided by an event discriminator, never by stop
  reason alone: a clean `end_turn` mails a completed envelope; `retries_
  exhausted`, an `end_turn` carrying a terminal `session.error`, and a child-
  scoped termination mail an errored envelope; a processed `user.interrupt`,
  `requires_action`, reviewer settlements, and pod-loss repairs mail nothing.
- **Invariants a replacement must preserve.** There is no settled-without-mail,
  mail-without-Inbox, or Inbox-without-Queue birth state. Completion replay
  joins the same durable identities; delivery never scans the event ledger to
  reconstruct custody. Delivery targets the bound pod directly, never a
  load-balanced service. A leased interrupt owns only its target Thread lane:
  later inputs still commit their Event, Inbox, and Queue custody, sibling
  Threads continue, and no later target-Thread job is leased until the
  interrupt's atomic Request End,
  Tool settlements, and receipt are durable and its Queue job is acknowledged.
  Runtime acceptance alone never acknowledges an interrupt. Exact receipt
  replay acknowledges without another Runtime call; a 30-second interrupt send
  timeout covers command admission through Tool cancellation/join, durable
  closeout writes, and receipt return. A caller timeout remains outcome-unknown
  and retains the same barrier and attempt identity. Proven pod loss may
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
  sent to that pod as `AcceptNonStartingInput`, and an accepted or duplicate
  reply accepts it. The transaction that creates a binding enqueues one job for
  each queued such input without an active job, in creation order. Pod-loss
  repair, and an idle cleanup that finds the Runtime pod gone, hand accepted
  ones back to Queue and return a delivering one to queued with its job, which
  then delivers it to the Runtime holding the Session, if any; a Runtime's own
  release, an idle cleanup it accepts included, leaves accepted ones as they
  are and returns a delivering one to queued with its job.
  Such an input or its job never makes the Session look busy to a Session
  update or a thread archive.
- **Pod-loss delivery custody.** A delivering input returns to queued without
  its lost binding. Ordinary inputs retain an active job lease so its holder
  can prepare against the replacement Runtime; a pending job becomes due
  immediately. Interrupt control and agent mail instead reset their jobs to
  pending under their existing recovery rules. `runtimecontrol/input_custody.go`
  owns this hand-back; uncommitted approval reviewers keep their dependency
  closeout owner.
- **Agent-mail custody.** Child creation atomically persists the child, context
  prefix, first mail, Inbox row, Queue job, and spawn receipt. First and later
  mail then share one delivery path: `CommitInputs` makes the Message durable,
  Runtime admits that input into hot state, Bridge records the agent-mail-only
  accepted transition, and JobRunner acknowledges the exact Queue lease.
  Request Start remains a Runtime declaration and is never delivery or ACK
  authority. If the accepted Runtime is lost before Request Start, the generic
  pod-loss owner returns the same durable input identity to Queue custody. At
  exhaustion, a finalization-only lease performs no Runtime call and atomically
  fails only the target subagent, settles the exact Inbox and Queue custody, and
  emits one existing completion notification to its parent. A mail that the
  sub-agent's run took is its run's: at exhaustion only the job is
  dead-lettered, and neither the sub-agent nor its row changes.
- **Exhaustion of an input that a run took.** Every exhaustion path (the
  general one, a task notification, mail to the main thread, a sub-agent's
  mail) leaves a mailbox row that a run took as it is and writes no
  `session.error` for it; the job ends dead-lettered, and the run commits the
  input once. When the Pod is then lost or the Runtime releases the binding,
  the row goes back to the Queue with a new job and its run's name, since its
  own job is spent. Beside it, an ordinary input that no run took and whose
  job is still leased at the hand-back gets no new job: at a pod loss a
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
  recovery, whether a handoff or a pod loss queued it. A source that is no
  longer current is acknowledged as a duplicate without a Runtime call.
- **Delivery.** Activation resolves the current binding through the
  process-aware target resolver, marks the Session running and sends
  `RecoverThread` to the bound Pod with the source and a `RecoveryLeaseRef`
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
  before the readiness and target availability gates and never consults
  Kubernetes, so a transient control-plane observation cannot exhaust accepted
  custody.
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

Standard routing uses native PodIP:19090; hardened routing uses PodIP:19443
with the fixed Runtime Service DNS and exact Runtime URI SAN from mounted trust.
`TETRAL_TRANSPORT_PROFILE` selects `standard-routed` or `hardened`; the configured
port must match. Captured Queue business traffic retains its mesh transport.
Mandatory proxy readiness precedes admission when
`TETRAL_ROUTING_PROXY_REQUIRED=true`.

The process retains channels until its users join. A valid trust-bundle change
withdraws old channels from new admission, lets admitted RPCs finish under their
own bounds, then closes them. Leaf-only renewal preserves admitted work. Each
direct command has one attempt; Queue owns later delivery and receipt recovery.
The descriptor-complete policy covers AcceptInput, RecoverThread, AcceptAgentMail,
AcceptTaskNotification, AcceptNonStartingInput, Interrupt, ResolveToolConfirmation,
ApplyRuntimeConfig and CleanupSession. Each initial attempt bound is 30000ms and can
be configured with `TETRAL_RUNTIME_<METHOD_IN_SNAKE_CASE>_TIMEOUT_MS`; Helm sets
`TETRAL_RUNTIME_ACCEPT_NON_STARTING_INPUT_TIMEOUT_MS` from
`jobRunner.acceptNonStartingInputTimeoutMs`.
`TETRAL_BRIDGE_JOB_RUNNER_SESSION_IDLE_CLEANUP_MS` (milliseconds, default
1800000, the chart's `runtime.sessionIdleCleanupMs`, which Bridge reads too) is
the Session idle time: each due time that Job Runner sets, after an input
that starts no run, at a busy cleanup and at a dead-lettered cleanup, is its
transaction's time plus it. Caller and lease deadlines remain
shorter where applicable. The interrupt plan and native client consume
that same typed policy rather than separate fixed limits.

A command that the client's own send cap refuses before transmission
(`runtimeCommandPayloadTooLargeError`) dead-letters its input under its own
error kind and is never retried; only a `RESOURCE_EXHAUSTED` that the Pod
returns, reporting itself at capacity, stays retryable
(`runtimeDeliveryResultFromSendError`).

## Visibility

### Kubernetes pod visibility (engine-root `internal/kubernetes`)

- **Contract.** `internal/kubernetes` and `internal/internalgrpc/auth` are
  engine-root shared packages; Job Runner consumes them but does not own them.
  `internal/kubernetes` owns Pod and EndpointSlice visibility clients
  (`VisibilityClient`: list/watch) and a `WatcherCache` that the Job Runner
  consumes via `BindingVisibilitySnapshot`. It holds no control-plane
  ownership and receives explicit inputs; `internal/internalgrpc/auth` may
  import the Kubernetes client libraries only for TokenReview authentication.
- **Lifecycle.** The runner's readiness depends on the cache being synced;
  `SyncAndWatch` primes it and keeps it current. The snapshot classifies the
  bound pod into the `BindingVisibility*` observations consumed by the shared
  process-aware classifier. `ClientsetVisibilityClient.GetPod` supplies its
  outside-transaction confirming observation (see the binding fence table).
- **Invariants a replacement must preserve.** Visibility is read-only — it never
  mutates pods or bindings; proven-gone must be distinguishable from merely-
  unavailable, because only the former is allowed to replace a binding; a
  not-ready snapshot must retry, never finalize.
- **Conformance.** Cross-owner loss recovery:
  [runtime_pod_lost_store_test.go](../../integration/runtime_pod_lost_store_test.go).
  Engine-root (under
  `internal/kubernetes/`): `visibility_client_test.go`, `cache_test.go`
  (covering the `WatcherCache` type in `watcher_cache.go`),
  `pod_observation_test.go`.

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

Pod-loss repair selects each thread by its own running/rescheduling state or
open model/tool work. Aggregate Session activity alone does not make a finished
main turn eligible for another error or idle event. Its repair of an open request
counts one attempt through `runtimecontrol.CountRetryAttemptTx` against
`TETRAL_PROVIDER_RESCHEDULE_BUDGET` (default 3), or against
`TETRAL_COMPACTION_RESCHEDULE_BUDGET` (default 2) for a summary request
(`runtime_pod_lost.go`). Its Deployment reads both from the `bridge-config`
entries that Bridge's request end reads, and both services parse them with
`runtimecontrol.RescheduleBudgetsFromEnv`, so both count against one number:
an empty value takes the default, a budget is an integer from 0 to 10, and a
service refuses to start on any other value.

Every settlement that puts a thread idle or running again (pod-loss repair, a
failed delivery, recovery activation) ends by calling
`runtimecontrol.RefreshSessionStatusTx`, the one writer of the Session's change
between `running` and `idle`; Job Runner itself writes only the binding and
cleanup columns of `session_runtime_status`.

## Testing

Placement's existing probe and attempt timers also populate fixed-bucket
`tetral_operation_duration_seconds{service="job-runner",operation="runtime_placement_probe"|"runtime_placement",outcome=...}`.
A probe covers the process registry proof and actual HTTP load query. An
attempt covers bounded sampling through all started probes joining; it ends
before transactional binding arbitration and command delivery. Eligible probes
and selected attempts are `ok`; timeout/cancellation retain those outcomes;
capacity, not-accepting, no-candidate and exhausted sampling are `rejected`.
Registry, transport, invalid-response, visibility, policy and randomness
failures are `error`. An exhausted attempt means no eligible candidate was
found; the original probe reason counters retain the exclusion/dependency cause.

`runtime_placement_probe_total{outcome}` and `runtime_placement_total{outcome}`
count the fine-grained probe and attempt reasons that the histogram's
ok/rejected/error outcome folds together; placement durations are exported
only through the histogram. Both use the same owning hooks and exported
collector, with race-safe zero-value initialization. No pod, process, Session
or request labels enter these families.
`TestPostgreSQLRuntimePlacementDiagnosticReasons` exercises actual registry and
HTTP probe boundaries and compares completed histogram populations with the
distinguishing reason counters; the concurrent collector test separately checks
initialization and retention. `TestPostgreSQLRuntimePlacementReadsOnlyThePlacementPage`
places a Pod whose `/metrics` page exceeds 256 KiB, and
`TestPostgreSQLRuntimePlacementRefusalCountsAtItsPressurePoint` counts each
refusal cause and its episode record. `TestPostgreSQLJobRunnerRunsLeasedJobUnderItsProducerTrace`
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
