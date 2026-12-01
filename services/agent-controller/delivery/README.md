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

The decision and the storing are told apart by two guards in
`internal/deliverystore`: a decision requires that the work is still owed
(`requireOwedTx`), a storing requires that the row still carries this call's
identity (`requireCallTx`). An answer that arrives for a call the row no
longer names changes nothing.

## The loop

`Controller.Run` scans at each wake and at least every scan interval (2 s). A
wake is a PostgreSQL notification on the delivery channel
(`dbnotify.NotifyDeliveryTx`, sent in the transaction that makes something
owed), heard by one reconnecting listener; while the listener is disconnected
the periodic scan alone finds the work.

At most `TETRAL_AGENT_CONTROLLER_DELIVERY_MAX_SESSIONS` Sessions are worked on
at once, one goroutine for each, and a Session is never worked on twice at
the same time. Within a Session:

- work of the whole Session (a configuration change, a deletion's cleanup)
  goes alone;
- otherwise one piece of work for each thread goes at once, the threads side
  by side.

A piece of work that did not finish is not looked at again before a pause that
doubles from 1 s to at most 1 min, with jitter, and is kept in memory only: a
restarted controller starts without pauses. A pause uses no try.

## The order of a Session's work

`ReadOwedWorkTx` returns, for one Session:

1. nothing for a terminated Session; for a deleted one only its cleanup;
2. a configuration change, when the Session is bound and its configuration is
   later than the binding's; while it is owed, no input of the Session except
   an interrupt goes;
3. for each thread, a recovery before anything else of that thread;
4. then that thread's interrupts, before its other inputs;
5. then the first other input of the thread in the order it was accepted.

Left out of the list: an input marked refused under the present binding; an
input a run holds whose tries are used up (the run's commit or its interrupt
ends it); an input that starts no run while the Session has no binding (a
Session is not placed for a notice, except a computer's addition or removal).

## Tries and the limit

Each committed decision to send is one try, counted on the row. The limit is
10 (`runtimeinput.MaxDeliveryTries`).

- A look that finds no Runtime for the Session (`runtime_placement_unavailable`,
  `runtime_binding_not_available`, `runtime_binding_retired`) commits no
  decision, uses no try and waits; it is recorded as `waiting`. An input with
  no Runtime is kept for as long as it takes
  (`TestEngineChainK6AMessageWithNoRuntimeUsesNoTryAndReachesTheFirstRuntime`).
- When the limit is reached with nothing sent, the outcome is applied at the
  next look (`OwedWork.TriesUsedUp`): the input ends with its public outcome,
  an `internal error` with `retry_status`, and the cause is recorded as
  `delivery_exhausted`, `interrupt_exhausted`, `recovery_exhausted` or
  `subagent_mail_exhausted`.
- An interrupt's limit is one below, so that its last opportunity ends the
  thread instead of leaving a run open for ever.
- A hand-back (a Runtime retired, released or quiesced) returns a row to
  `queued` and clears its refused mark (`requeueInputUnboundTx` in
  `internal/runtimecontrol`, the one statement that does it). The count
  starts again at zero for a row that was `accepted` or marked refused; a
  row that was `delivering` keeps its count, or gets the try of the lost
  call back, as the caller of the hand-back states.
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
`delivery.settled_work_still_owed` and paused.

## Records

`delivery.step` (one for each look, with the kind, the tries, what the
decision found and what was stored), `delivery.scan.failed`,
`delivery.session.failed`, `delivery.step.failed`,
`delivery.settled_work_still_owed`, `delivery.refused_for_good`, and the
placement record `runtime_placement` with the Runtime, its incarnation and the
outcome. The counter is
`tetral_agent_controller_delivery_steps_total{outcome}`.

## Not yet proven

`paths-not-yet-proven.json` lists the commands whose paths no test has driven,
because the Runtime answers them `unimplemented`. The table with the check
that proves each is in [Agent Controller's README](../README.md#paths-not-yet-proven).
