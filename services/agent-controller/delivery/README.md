# delivery

`delivery` finds what each Session is owed and delivers it to a Runtime. It is
a part of [Agent Controller](../README.md); what is owed, and the columns that
carry it, are in that README's section "What is owed, and where it is stored".
The PostgreSQL code is `internal/deliverystore`.

## The rule

```
scan     read which Sessions may be owed something (no lock held)
decide   under the Session's lock: read the rows again, build the command from
         them, commit the decision (the try, the status, the binding, the call's
         identity)
send     with no lock and no transaction: call the Runtime
store    in a later transaction: store the answer, only if it still matches
         what was decided
```

No lock and no transaction is held across a call to a Runtime. A decision is
committed before the call, so a controller that stops between the two leaves a
row that says exactly how far it came; the next look decides again from the
row.

| Step | Code |
| --- | --- |
| scan | `Controller.scan` → `deliverystore.DiscoverOwedSessions` (the SQL function `tetral_delivery_due_sessions`, read in pages of 256 in workspace and Session order) |
| what one Session is owed, in order | `Controller.work` → `deliverystore.ReadOwedWorkTx` |
| decide | `Controller.step` → `RuntimeDirectDeliverer.Deliver` → `PostgreSQLStore.PrepareRuntimeCommand` (for a recovery, then `ActivateRuntimeRecovery`) |
| send | `sendPlan` → `runtimes.CommandClient` |
| store | `MarkRuntimeInputAccepted`, `FinalizeRuntimeDelivery`, `FinalizeSessionDeleteCleanup`, `SettleOwedWork` |

### The one entry of a write

`internal/deliverystore` holds no database client. It holds
`incharge.CheckedDatabase`, whose only writing method takes a check, and its
one implementation of that check is `check.HeldTx` in `transactions.go`. So
no transaction of this package can write before these are true, and what each
kind of write requires is read in that one function:

| Kind of write | Still the controller in charge | Still owed | Next in order | Tries | This call's identity |
| --- | --- | --- | --- | --- | --- |
| a decision (`aDecision`) | yes | yes | yes | not used up | |
| an answer stored (`anAnswer`) | yes | yes | | | yes |
| an ending with nothing sent (`anEnding`) | yes | yes | yes | used up | |
| a write that is the same done twice (`aRepeat`) | yes | yes | | | |
| a stored outcome read under its row lock (`aLook`) | yes | | | | |

"Still the controller in charge" is checked by `incharge.Database` at the
start of every writing transaction. "Next in order" and the tries are read
again under the lock with `ReadOwedWorkTx`, the function the loop reads a
Session's owed work with, so a decision and an ending follow the same order
as the loop.

| Transaction | Kind |
| --- | --- |
| `PrepareRuntimeCommand`, `ActivateRuntimeRecovery` | a decision |
| `MarkRuntimeInputAccepted`, `PrepareRuntimeInputRejection`, `SettleOwedWork`, `FinalizeSessionDeleteCleanup` and its attachment deletions | an answer |
| `FinalizeRuntimeDelivery`, the recovery's storing | an answer; an ending when the tries are used up, and always for an interrupt, whose only storing here is its ending |
| `ReplayRuntimeDeliveryFinalization` of an interrupt or a mail | the same done twice |
| `ReplayRuntimeDeliveryFinalization` of another input | a stored outcome read |

What follows from the table: a message read as owed before an interrupt of
its thread arrived is not sent ahead of it, and a recovery, whose decision is
two transactions, is checked in both. A configuration change is owed for one
generation exactly, the Session's latest: a decision that read an earlier
generation is refused once a later one is stored, and the answer of an
earlier generation's call that is still out moves neither the binding's
generation, nor the call the binding names, nor the Session's place for the
change; only the answer of the latest generation's call does. An ending for used-up tries is stored only if the rows read again under
the lock still list the work with its tries used up: a row handed back since
it was read is left as it is, and an input, a recovery or an interrupt is not
ended while a configuration change is owed before it. An answer that arrives
for a call the row no longer names changes nothing, whatever the answer says:
a Runtime's late answer that an interrupt came first is held to the same
check. An interrupt read before its Runtime committed it, and found committed
by its decision while the run it stopped is still open, is paused as work
whose authority is gone: it is owed again as the committed interrupt it now
is, sent to its Runtime until that run is closed, and is not taken as
settled. A replaced controller stores neither an answer nor an ending.

## The loop

`Controller.Run` scans at each wake and at least every scan interval (2 s). A
wake is a PostgreSQL notification on the delivery channel
(`dbnotify.NotifyDeliveryTx`, sent in the transaction that makes something
owed), heard by one reconnecting listener; while the listener is disconnected
the periodic scan alone finds the work.

At most `TETRAL_AGENT_CONTROLLER_DELIVERY_MAX_SESSIONS` Sessions have calls
out at once, and a Session is never worked on twice at the same time. Each
Session found has a worker of its own, up to
`TETRAL_AGENT_CONTROLLER_DELIVERY_MAX_WORKERS` (1024, never below the
places); the scan never waits, so it goes on waking the Sessions already at
work. Past that number a Session waits for a later scan, and each scan starts
the waiting Session of the Workspace with the fewest at work first, so a
Workspace with thousands owed leaves the others their share. A Session that
owes an interrupt (`urgent` in the discovery's answer) is started past that
number, by as many as there are places and no further, in the scan's order;
one left past that starts as soon as any worker ends, since that end starts
the next scan at once, even an end before the scan that left it is done or
after that scan failed, and while it waits no Session without an interrupt is
started. Such a Session whose worker ended with every piece of
work it read paused (below) rests until the earliest of those pauses ends: a
scan starts it only after every interrupt that can go, when a worker is to
spare, and only if a wake or the scan interval started that scan, which finds
any new work it was given: a wake was heard since the scan before it began,
or a scan interval has passed since the last such scan ended. Any other scan
was started by a worker's end alone and starts only work that can go. The
periodic scan comes a scan interval after the last scan a wake or the
interval started, however many a worker's end started in between. So
interrupts that keep failing at the head of the order take no worker from a
later Workspace's interrupt, and no scan a worker's end started reads them
again while they pause. A worker takes a place
when it has something to send and gives it up when none of its calls is out
(`places`):

- a freed place goes to a worker with an interrupt to send first, then to
  the Workspaces in turn, one Session each, and within a Workspace in the
  order the places were asked for; so a Session whose messages keep coming
  goes behind the Sessions that waited while its call was out, and a
  Workspace with many waiting does not hold back another's one;
- a worker that leaves while it waits takes no place, and one granted at
  that moment is passed on;
- while another Session waits for a place, a Session holding one starts
  nothing new but an interrupt; its calls that are out return, and it gives
  the place up;
- an interrupt of a Session with a call out is sent at once, whoever waits.

Within a Session (`Controller.work`):

- each thread has at most one call out, and the threads do not wait for each
  other: when one thread's call returns, the Session's owed work is read
  again and that thread's next piece goes, while another thread's call is
  still out;
- a configuration change goes in its place (below): the inputs accepted
  before it first, then its one call with nothing beside it but interrupts;
  an interrupt goes also while the configuration's call is out, and a
  recovery does not;
- a deletion's cleanup goes alone;
- a scan that finds the Session owed again while its worker waits for a call
  makes the worker read again.

A piece of work that did not finish is not looked at again before a pause that
doubles from 1 s to at most 1 min, with jitter, and is kept in memory only: a
restarted controller starts without pauses. A pause uses no try.

## The order of a Session's work

`ReadOwedWorkTx` returns, for one Session:

1. nothing for a terminated Session; for a deleted one only its cleanup;
2. a configuration change, when the Session is bound and its configuration is
   later than the binding's. The inputs that may go (not refused, not behind
   a recovery of their thread, not held by a run with their tries used up)
   and were accepted up to `sessions.config_after_accept_order` are listed
   first, each in its thread's order, and the change is not listed with them.
   When none is left the change is listed, with interrupts only; the inputs
   accepted after it wait for its answer. From the moment the binding names
   the change's call until that call's answer is stored, the change is listed
   with interrupts only, whatever input has become ready again in the
   meantime. While it is owed no recovery is listed;
3. for each thread, a recovery before anything else of that thread;
4. then that thread's interrupts, before its other inputs;
5. then the first other input of the thread in the order it was accepted.

Left out of the list: an input marked refused under the present binding; an
input a run holds whose tries are used up (the run's commit or its interrupt
ends it); an input that starts no run while the Session has no binding and
none of its tries is spent (a Session is not placed for a notice, except a
computer's addition or removal).

A delivered input carries its row's `accept_order` as `input_order`, and an
interrupt carries its own as `accept_order`: the Runtime orders both by the
order the interrupt's commit cancels by. An input whose delivery reaches the
Runtime after it accepted a later-placed interrupt of the same thread is
answered `SESSION_INTERRUPT_BARRIER_STALE`; its row goes back to `queued`
with its try given back and is cancelled with the interrupt's commit. A
request's messages are cut into rows with the command measured at the widest
order, since a row's order is not known before the row is written.

## A deletion's cleanup

The Runtime that holds the deleted Session is told (`CleanupSession`); then
the binding is cleared and the Session's stored images are released
(`FinalizeSessionDeleteCleanup`); then the finish mark is written. A refusal
for good in the Runtime's answer does not hold the deletion: the Runtime was
told, so the record `delivery.refused_for_good` is written and the same
clearing follows. A refusal that says to try again leaves the cleanup owed.
So does a call that ends in a gRPC error, whatever its code: such an error can
arise before the request is sent, and a Runtime that was never told still
holds the Session's place. The cleanup is then sent again, until the Runtime
answers or is retired.
The statement that writes the finish mark writes it
only for a Session with no binding and no stored image.

## Tries and the limit

Each committed decision to send is one try, counted on the row. The limit is
10 (`runtimeinput.MaxDeliveryTries`).

- A look that finds no Runtime for the Session (`runtime_placement_unavailable`,
  `runtime_binding_not_available`, `runtime_binding_retired`) commits no
  decision, uses no try and waits; it is recorded as `waiting`. An input with
  no Runtime is kept for as long as it takes
  (`TestEngineChainAMessageWithNoRuntimeUsesNoTryAndReachesTheFirstRuntime`).
- When the limit is reached with nothing sent, the outcome is applied at the
  next look (`OwedWork.TriesUsedUp`): the input ends with its public outcome,
  an `internal error` with `retry_status`, and the cause is recorded as
  `delivery_exhausted`, `interrupt_exhausted`, `recovery_exhausted` or
  `subagent_mail_exhausted`.
- Mail to a sub-agent that the Runtime refuses for good (an invalid command,
  the transport fuse, a broken invariant) is not tried again, since the same
  command meets the same answer: it is settled at once as at the limit, the
  child ending `failed` with `internal error` and its parent sent the mail of
  that end, and the cause is recorded as `subagent_mail_refused`.
- An interrupt's limit is one below, so that its last opportunity ends the
  thread instead of leaving a run open for ever.
- A hand-back (a Runtime retired, released or quiesced) returns a row to
  `queued` and clears its refused mark (`requeueInputUnboundTx` in
  `internal/runtimecontrol`, the one statement that does it). The count
  starts again at zero for a row that was `accepted` or marked refused; a
  row that was `delivering` keeps its count, or gets the try of the lost
  call back, as the caller of the hand-back states.
- Mail between threads is decided as any input: the decision names its call
  on the row and counts a try (`claimAgentMailInboxDeliveryTx`); a row a
  Runtime's own producer moved to `delivering` names no call and has no try
  spent until the controller decides it.
- A notice (a machine message that is not an addition or removal, a drive
  report) waits while its Session has no binding. One with tries spent that
  the scan finds while its Session has no binding is settled there, once: its
  count starts again at zero (`ReturnUnboundInputTx`; such work is marked
  `OwedWork.StartsAgain` and is never ended for its count). One whose Session
  is bound before any scan reads it keeps its count: a notice behind an
  earlier input of its thread, which binds the Session first.
- An input a Runtime refuses for good that can be told to the model becomes a
  rejection: the same row with the kind `rejection`, its try given back, and
  it is delivered as that (`RejectDeliveringInputTx`).

## An input's row

| Status | Meaning | Written by |
| --- | --- | --- |
| `queued` | owed; no call names it | the input's producer; a hand-back |
| `delivering` | a decision to send is committed; the row names the call and the binding | the decision (`claimRuntimeInboxDeliveryTx`) |
| `accepted` | the Runtime answered that it holds the input | `MarkRuntimeInputAccepted` |
| `parked` | a task notification kept while its thread, or an ancestor, is closing | the decision, for that case; the close's end returns it to `queued` |
| `committed` | the run that took it committed it | `runtimeapi` (`CommitInputs`, `CommitTaskNotificationResult`) |
| `cancelled` | an interrupt overtook it, or its Session ended | the interrupt's fence |
| `dead_lettered` | ended at the limit or by a refusal for good | the storing |

An `accepted` row is not owed: the Runtime holds it. Only the loss, release or
quiescing of that Runtime hands it back. An input the present binding already
accepted is settled without another call.

## What an answer does

`Controller.apply`, after the storing:

| Answer | Result |
| --- | --- |
| accepted, or a repeat of an accepted call | the work is settled |
| refused, and the Runtime says to try again | paused; the try stands |
| refused for good | for an input or a recovery the refusal is stored (an input becomes a rejection the model reads, or ends); the record `delivery.refused_for_good` is written and the work settled |
| the call's authority is gone (the binding changed, another call is named) | paused; nothing stored |
| a command larger than one message can carry | refused before it is sent, ended under its own code (`deliverystore.CommandPayloadTooLarge`) and never tried again |

A piece of work that is read as owed again right after its settlement was
stored is a fault of the code, not a state of the system: it is recorded as
`delivery.settled_work_still_owed` and paused. An input read as queued is
the exception: no settlement leaves an input queued, so it was given back to
delivery in between (the Runtime that took it was lost or handed its Session
over, a report moved to the main thread, a notification is no longer parked)
and is delivered again as new work.

## Records

`delivery.step` (one for each look, with the kind, the tries, what the
decision found and what was stored), `delivery.scan.failed`,
`delivery.session.failed`, `delivery.step.failed`,
`delivery.settled_work_still_owed`, `delivery.refused_for_good`, and the
placement record `runtime_placement` with the Runtime, its incarnation and the
outcome. The counter is
`tetral_agent_controller_delivery_steps_total{outcome}`.

Each complete scan sets `tetral_agent_controller_owed_sessions`, the Sessions
it found owing work. A Session that every scan has found owing work for
`TETRAL_AGENT_CONTROLLER_STALLED_AFTER_MS` (10 minutes) is stalled: the
record `delivery.session.stalled` (`WARN`) names it once, with `duration_ms`,
and it counts in `tetral_agent_controller_stalled_sessions` until a scan no
longer finds it, which writes `delivery.session.resumed` with the whole time
it owed. A Session waits stalled while no Runtime takes it, while its calls
keep failing or pausing, or while it waits for a place. A Session that waits
for its developer's answer (`requires_action`), or whose Runtime holds its
inputs while a long call runs, owes nothing and is never counted. The times
are this process's: a restarted controller counts from its first scan. The
count follows the Session, not one input: a Session given new work faster than
it finishes owes work at every scan and is counted while it moves, so the
signal is a persistent backlog and the operator confirms in
[bootstrap](../../../docs/bootstrap.md) whether the Session still moves.

Each step of an input whose row holds a `trace_context` is the span
`delivery.deliver`, a child of that trace context, with the input's id and
kind; the call to the Runtime carries it as its `traceparent`. The writer of
a row that waits to be delivered stores the traceparent of the request that
wrote it, so a client's message, a computer's report or a thread's mail keeps
its trace across the queue.

## Not yet proven

`paths-not-yet-proven.json` lists the commands whose paths no test has driven,
because the Runtime answers them `unimplemented`; it is empty. The table with the check
that proves each is in [Agent Controller's README](../README.md#paths-not-yet-proven).
