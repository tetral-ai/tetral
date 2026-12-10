# runtimes

The part of [Agent Controller](../README.md) that faces the Runtime
processes: the client that sends them commands (`client.go`,
`command_policy.go`) and the observer that retires one that stopped reporting
(`observer.go`). The rules of a Runtime's authority, placement and repair are
written in `internal/runtimecontrol`, because `runtimeapi` and `delivery`
decide by them too; this README is where they are described.

## A Runtime's authority

A Runtime identity has incarnations, one per start: each registers its
address and capacity (`RegisterRuntimeProcess`, in `runtimeapi`), and becomes
current at its first committed accepting report if its registration is later
than the last promoted one; the previous current incarnation is retired in
that transaction. Every report moves `runtime_process_liveness.reported_at`.
`runtimecontrol.ProcessStandingTx` decides, under the process row's lock and
by the database clock read after it, whether an incarnation may still act: one
whose last report is older than the freshness limit (10 s by default, equal
still in time) is overdue. A report, a write by the Runtime, a placement and
the observer all decide this way. The limit is an `incharge.Limit`: its value
can be read only inside a transaction, after the check that the deciding
controller is the one in charge, so a replaced controller, whose freshness
limit may differ, neither renews nor retires an incarnation and takes no
write, on the report's quick path and its slower one alike. A report that finds its incarnation overdue
retires it and is refused in one transaction (`dbconnect.CommitThenRefuse`); a
write, a delivery or a placement that finds one overdue rolls back, retires it
in a transaction of its own and is refused only after that commits
(`runtimecontrol.RetireThenRefuse`), so a placement leaves its input owed for
the next look. A late report never renews an incarnation, and a retired one
stays retired.

`runtimecontrol.RetireProcessTx` hands back in the retiring transaction, for
every Session bound to the incarnation at once: under each Session's lock it
repairs the Session's threads (below), returns every input the binding held to
`queued`, deletes the binding and clears the Session's runtime status binding
and release time. Another Runtime's Sessions are untouched. A delivery answer
that arrives later finds no binding and stores nothing.

Proven on the whole system by
`TestEngineChainASilentRuntimeIsRetiredAndItsSessionsAndInputsHandedBack`,
`TestEngineChainARuntimeStartedAgainAsksItsOpenTurnAgainAndTakesItsOwedInputsOnce`
and
`TestEngineChainANewIncarnationWhileTheOldLivesTakesTheRuntimeAtItsFirstAcceptingReport`.

## The observer

`Observer` runs every report interval (2 s): it lists the current
incarnations whose last report is overdue (`OverdueProcesses`) and retires
each in its own transaction (`RetireOverdueProcess`), so a silent Runtime is
retired with no traffic and no successor, an idle one included. Each
retirement writes `runtimes.process.retired` with the Runtime, the incarnation
and the numbers of Sessions and inputs handed back; a failed look writes
`runtimes.observer.failed`. An incarnation in time is never retired by it.
The look and each retiring transaction read the freshness limit through the
check of the controller in charge: a replaced controller lists nothing,
retires nothing by its own freshness setting and ends.

## Placement

A Session with no binding is bound when `delivery` decides its next owed input
(`deliverystore`'s `resolveRuntimeTarget`, through `runtimecontrol`'s
placement). Under each candidate's process row lock, in
`(runtime_id, runtime_process_id)` order, the candidate must be current,
accepting, in time by the database clock, and hold fewer bound Sessions than
its registered capacity; the first that qualifies gets the binding, whose ID
and generation the same transaction writes to `session_runtime_status`. A
candidate found overdue is retired on the way, and that retirement commits
even when nothing is placed. Two placements contending for the last place
serialize on the process row lock, so only one gets it. A bound Session whose
incarnation is draining or not in time keeps its binding and gets no new one.

When no Runtime qualifies, an input (other than an interrupt) or a recovery
waits: no decision is committed and no try is used, however long it takes.
Nothing ends the input and no `session.error` is written for want of a
Runtime. Each placement writes one `runtime_placement` record with the
Runtime, the incarnation and the outcome.

An interrupt of an idle thread in an idle Session with no binding is settled
in the database; no Runtime is placed just to interrupt it. Bound Sessions and
threads waiting for an approval keep the ordinary interrupt closeout.

## Thread repair at retirement

Under the Session's lock and the binding's fence, durable evidence is
reconstructed per thread. Threads already owned by an exact interrupt keep
their open request and control custody for the replacement interrupt owner;
unaffected threads with unfinished work are repaired independently. For each
included repair scope, unfinished request spans close as errors
(`runtime_lost`, original `model_request_id` reused). Nonterminal `pending` or
`resolving` tool routes remain durable, including reconstructible `resolving`
/ `allow` routes, with the old Runtime scope fenced. The replacement continues
the same tool identity and eventually commits exactly one terminal result;
repair does not synthesize a result for these retained routes. Other orphaned
public tool uses receive exactly one terminal result (`spawn_agent` /
`send_message` settle delivery-aware by their `delivery_id`, keyed on the
durable inter-agent delivery state); a delivered-but-uncommitted input replays
from the inbox; pending waits owned by the lost binding are cancelled; every
included scope the loss left unsettled resolves to idle with its
`session.error` — **except** a scope whose committed Request End already owns
provider reschedule, where repair retires only the lost residency row and
preserves the accepted retry facts, and an interrupted-then-lost scope, which
settles quietly as `end_turn` with no error because the user's own processed
`user.interrupt` (the thread's highest-sequence committed input) is the
durable proof the stop was requested; the retry budget resets. A recovery is
owed only for the work a thread still owes a Runtime once its repair is
written: a thread whose turn the repair ended rests idle with no recovery, so
nothing is delivered for it that could fail and end an idle Session. The
`session.error` a developer reads says `internal error`; the cause
`runtime_lost` is in the operator's record.

It sets one recovery (`session_threads.recovery_id`) for each thread whose
stored facts (`runtimecontrol.ThreadFactsTx`) owe work: an open request, an
owed error, a due closing or continuation, a run whose calls are out, an
interrupted run, a rescheduling thread, or an idle thread with an open model
request. A later recovery of a thread replaces an earlier one. A Session with
nothing owed gets no recovery and no thread row change; its next input binds
it to another Runtime through placement. Provider text is never
reconstructed — only ledgers are repaired.

For each closed request whose thread is not interrupt-owned, repair then
appends to that request's assistant message only the tool facts its immutable
tool events prove and its parts lack. Candidates are scalar event identities
in event order: a tool use yields its call, an ordinary or MCP result yields a
result keyed by the call ID of the tool use it references, and a synthetic
invalid-tool repair yields its call then its result. Each candidate is
anti-joined on the message's part-identity index; at most 128 missing
candidates are selected per page, with keyset continuation under the held
fence, and only those are projected from their event projections (numbers
decoded without a float64 round trip) and appended through the shared
`runtimecontrol` primitive. Existing parts are never read, validated or
rewritten, a repeated repair writes nothing, and a request without an
assistant message stays without one. Repair adds no reasoning, so the admitted
reasoning counters are unchanged.

Repair selects each thread by its own running or rescheduling state or open
model or tool work. Aggregate Session activity alone does not make a finished
main turn eligible for another error or idle event. Its repair of an open
request counts one attempt through `runtimecontrol.CountRetryAttemptTx`
against `TETRAL_PROVIDER_RESCHEDULE_BUDGET` (default 3), or against
`TETRAL_COMPACTION_RESCHEDULE_BUDGET` (default 2) for a summary request
(`internal/runtimecontrol/loss_repair.go`).

Every settlement that puts a thread idle or running again (retirement repair,
a failed delivery, recovery activation) ends by calling
`runtimecontrol.RefreshSessionStatusTx`, the one writer of the Session's
change between `running` and `idle`.

## Commands to a Runtime

`CommandClient` dials the address the incarnation registered, without
encryption (the processes are on one machine or a private network), and sends
its role token on every call; the Runtime serves its command methods to the
role `agent-controller` only. A channel to an address is kept until the
process stops.

Each command is sent once; a later send is a new decision of `delivery`. The
commands: `AcceptInput`, `RecoverThread`, `AcceptAgentMail`,
`AcceptTaskNotification`, `AcceptNonStartingInput`, `Interrupt`,
`ResolveToolConfirmation`, `ResolveCustomToolResult`, `ApplyRuntimeConfig`,
`CleanupSession`. Each has a
time limit of 30000 ms, changed with
`TETRAL_RUNTIME_<COMMAND_IN_SNAKE_CASE>_TIMEOUT_MS`
(`TETRAL_RUNTIME_ACCEPT_INPUT_TIMEOUT_MS`, and so on).

A command that the client's own send limit refuses before transmission ends
its input under its own code and is never retried; only a
`RESOURCE_EXHAUSTED` that the Runtime returns, reporting itself at capacity,
is tried again.
