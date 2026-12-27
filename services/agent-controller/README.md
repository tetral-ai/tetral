# agent-controller

Agent Controller (`cmd/tetral-agent-controller`) is the one process between
the database and the Runtimes. Everything a Runtime stores goes through it,
and everything a Runtime is told comes from it. It has no public address: a
developer never reaches it, and nothing it says reaches a developer (see
[What a developer is told](../../docs/architecture.md#what-a-developer-is-told)).

It has four parts, each a package:

```
                       PostgreSQL (the only source of truth)
                          ▲                 ▲              ▲
             writes for   │        reads rows, commits     │ periodic
             the Runtime  │        decisions and answers   │ passes
                    ┌─────┴─────┐   ┌───────┴───────┐  ┌───┴────┐
 Runtime ──gRPC──▶  │ runtimeapi │   │   delivery    │  │ upkeep │
 TS services ─────▶ │            │   │ scan→decide→  │  │        │
                    └───────────┘   │ send→store    │  └────────┘
                                    └───────┬───────┘
                                            │ gRPC commands
                                            ▼
                                         Runtime
                    ┌──────────────────────────────────────────┐
                    │ runtimes: commands to a Runtime, and the │
                    │ retirement of a silent one               │
                    └──────────────────────────────────────────┘
```

| Part | What it does | Its README |
| --- | --- | --- |
| `runtimeapi` | the gRPC service (`AgentControllerService`, 45 calls) that the Runtime and the gateway call: load a context, commit inputs, write events, settle tools, resolve attachments | [runtimeapi](runtimeapi/README.md) |
| `delivery` | finds what a Session is owed from its rows and delivers it to a Runtime | [delivery](delivery/README.md) |
| `upkeep` | the periodic work: idle Sessions released, computer requests timed out, retention, drive cleanup | [upkeep](upkeep/README.md) |
| `runtimes` | the client that sends a command to a Runtime, with a time limit for each command, and the observer that retires a Runtime that stopped reporting | [runtimes](runtimes/README.md) |

No Go file under `services/agent-controller` holds SQL or opens a transaction.
Each part works through a store whose methods are whole operations; the
PostgreSQL implementation of each is a shared package:

| Part | Store package |
| --- | --- |
| `runtimeapi` | `internal/runtimeapistore` |
| `delivery` | `internal/deliverystore` |
| `upkeep` | `internal/upkeepstore` |
| all three, and the public entry | `internal/runtimecontrol`: the writes of the control side that more than one store needs (binding, placement, retirement, hand-back, a thread's repair), each taking the caller's transaction |

## One controller

Each start registers a later number in the one-row table
`agent_controller_incarnation` (`incharge.Register`). An earlier controller
that is still running changes no stored field: it finds the later number in
its next writing transaction (`incharge.ErrReplaced`), writes
`agent_controller.replaced` and exits. So two controllers can overlap for a
moment at a restart and only the later one writes.

The check is not left to each transaction. `internal/incharge` is the only
way the parts below reach it, and the compiler holds them to it:

| What | Reaches the database or the limit through | So that |
| --- | --- | --- |
| `delivery` (`internal/deliverystore`) | `incharge.CheckedDatabase`: every write names a check ([delivery](delivery/README.md#the-one-entry-of-a-write)) | no write is made by a replaced controller, or without the checks of its kind |
| `upkeep` (`internal/upkeepstore`, the drive cleaner) | `incharge.Database`: every writing transaction starts with the check | idle release, the computer phase, retention and drive cleanup write nothing once replaced |
| the limits a controller decides by: a Runtime's freshness limit, a request's claim timeout and pending expiry, an image attachment's lifetime at its collection | `incharge.Limit`: the value is read with `Limit.Tx`, inside a transaction, after the check | a Runtime is retired, renewed or refused, a request timed out and an attachment collected, by the settings of the controller in charge alone |

The freshness limit is read in four transactions: a Runtime's report in time
(`renew_process`), its slower report that promotes or retires
(`report_process`), every write and placement that asks whether a Runtime may
still act (`ProcessStandingTx`), and the observer's look and retirement
(`OverdueProcesses`, `RetireOverdueProcess`). The observer looks every 2 s, so
a replaced controller exits also when nothing is owed
(`TestEngineChainAReplacedControllerExitsAndRetiresNoRuntimeByItsOwnSettings`,
`TestEngineChainAReplacedControllerRenewsNoRuntimeByItsOwnSettings`).

Outside this: a Runtime's registration, which decides nothing, and the
reads that only answer whether an image attachment is still live.

## Start and stop

Start, in order: read the settings (any bad value ends the start); open the
database and verify the schema and the account; open the object store;
register the incarnation; build the three stores and the command client; start
four loops (the listener for PostgreSQL notifications that wakes `delivery`,
the delivery controller with its observer, the upkeep resident, the listener
for tool execution results that `runtimeapi`'s waits use) and the two
attachment collections; then serve gRPC and the health, readiness and metrics
routes.

Stop (SIGINT or SIGTERM): readiness goes down, the open `AwaitToolCall` and
`AwaitChildInterrupt` calls end `UNAVAILABLE` so that each Runtime waits again
at the controller that follows, gRPC drains within
`TETRAL_DRAIN_TIMEOUT_MS`, the loops are cancelled and joined, then the command
channels, the object store and the database close. A call to a Runtime that is
in flight at the stop has its decision committed already; the next controller
reads the row as owed and decides again.

## What is owed, and where it is stored

Nothing is stored twice. There is no queue, no job row and no lease; the row
that describes a thing is also the record that it is owed.

| Owed work (`deliverystore.OwedWork.Kind`) | Read from | Is owed while |
| --- | --- | --- |
| `runtime_input`: a message, an interrupt, a tool confirmation, mail, a task notification, a notice | `session_runtime_inbox` | its status is `queued` or `delivering`, it is not marked refused, and (when a run holds it) its tries are below the limit; a task notification only once its command holds a session number, which the result of the call that started it assigns; an interrupt also while it is `accepted`, or committed and still the mark of an open run |
| `runtime_recovery`: a thread whose Runtime was lost or released with work that a Runtime must still do; a thread whose turn the loss repair itself ended owes none, and a reviewer thread never owes one: the repair cancels its uncommitted review input, ends its open requests as `runtime_lost` and closes out each call that has no result, and the idle release does the same before it clears the binding | `session_threads.recovery_id` | the column is set |
| `runtime_config_update` | `sessions.config_generation` against `session_runtime_bindings.config_generation` | the Session is bound and its generation is the later one |
| `session_delete_cleanup` | `sessions.delete_cleanup_id` | the Session is deleted and `delete_cleanup_finished_at` is empty |

The columns of `session_runtime_inbox` that carry a delivery:
`delivery_tries` (one for each committed decision to send), `delivery_call_id`
(the identity of the call the decision made; an answer is stored only if it
carries it and the row is still `delivering`), `delivery_refused` (a Runtime
refused the input for good under the present binding; cleared by a hand-back),
`trace_context` (the traceparent of the request that wrote the row, which the
delivery continues).
On `session_threads`: `recovery_tries`, and `run_interrupted_by` (the
interrupt that marked the open run; cleared by the statements that end a run).

The limit is `runtimeinput.MaxDeliveryTries`, 10. An interrupt's limit is one
below, so its last opportunity is left for ending the thread.

A configuration change takes its place in the order the Session's work
arrived. The change that makes a bound Session owe one records, in its own
transaction, the latest `accept_order` of the Session's inputs in
`sessions.config_after_accept_order` (0 when it has none); a further change
before the binding has caught up leaves that number as it is. The inputs
accepted up to that number go first, then the one call that carries the
latest generation, then everything accepted after it; only an interrupt
passes ([delivery](delivery/README.md#the-order-of-a-sessions-work)). The
number returns to 0 when the binding catches up and when the binding is
removed. A change of a Session with no binding records none and owes
nothing: the Session's next load reads the latest configuration.

## Settings

`tetral-server start` sets them all. Durations ending in `_MS` are positive
milliseconds.

| Setting | Default | Meaning |
| --- | ---: | --- |
| `TETRAL_AGENT_CONTROLLER_GRPC_ADDR` | `:9090` | the gRPC address of `runtimeapi` |
| `TETRAL_AGENT_CONTROLLER_HTTP_ADDR` | `:8080` | `/ready`, `/health`, `/metrics` |
| `TETRAL_DATABASE_URL` | | the one database account |
| `TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY` | | signs the per-thread token a Runtime shows the gateway |
| `TETRAL_AGENT_CONTROLLER_SESSION_IDLE_CLEANUP_MS` | 1800000 | how long a Session stays bound after it goes idle |
| `TETRAL_AGENT_CONTROLLER_DELIVERY_MAX_SESSIONS` | 8 (at most 256) | Sessions with calls out at once; a place is given up between a Session's turns and goes to an interrupt first, then to the Workspaces in turn |
| `TETRAL_AGENT_CONTROLLER_DELIVERY_MAX_WORKERS` | 1024 (at most 65536, never below the places) | Sessions with a worker at once, each reading its owed work before it waits for a place; past it a Session waits for a later scan, the Workspace with the fewest at work first, and a scan holds no more waiting Sessions than there are workers. A Session that owes an interrupt may go past the limit by the number of places and no further; one left past that starts when any worker ends, which starts the next scan at once, and one whose worker ended with all its work paused waits behind the others until that pause ends ([delivery](delivery/README.md#the-loop)) |
| `TETRAL_AGENT_CONTROLLER_MAX_OPEN_SUBAGENTS` | 3 | the sub-agents of one Session that are open at once (`running`, `rescheduling` or `idle`); a creation or the reopening of a closed sub-agent at the limit is refused |
| `TETRAL_AGENT_CONTROLLER_DELIVERY_SCAN_INTERVAL_MS` | 2000 | the periodic scan, beside the wake by notification |
| `TETRAL_AGENT_CONTROLLER_STALLED_AFTER_MS` | 600000 | how long a Session found owing work at every scan waits before it counts as stalled ([delivery](delivery/README.md#records)) |
| `TETRAL_AGENT_CONTROLLER_ADMISSION_TIMEOUT_MS` | 3000 | the commit of a tool call's admission |
| `TETRAL_AGENT_CONTROLLER_RELEASE_RUNTIME_BINDING_TIMEOUT_MS` | 5000 | one `ReleaseRuntimeBinding` |
| `TETRAL_AGENT_CONTROLLER_ATTACHMENT_LIFETIME_SECONDS` | 3600 | how long an image store attachment stays live |
| `TETRAL_AGENT_CONTROLLER_UPKEEP_INTERVAL`, `TETRAL_AGENT_CONTROLLER_UPKEEP_DRIVES_INTERVAL`, `TETRAL_AGENT_CONTROLLER_REQUEST_CLAIM_TIMEOUT`, `TETRAL_AGENT_CONTROLLER_REQUEST_PENDING_EXPIRY` | see [upkeep](upkeep/README.md) | the passes of `upkeep` |
| `TETRAL_RUNTIME_REGISTER_TIMEOUT_MS`, `TETRAL_RUNTIME_REPORT_TIMEOUT_MS`, `TETRAL_RUNTIME_REPORT_INTERVAL_MS`, `TETRAL_RUNTIME_PROCESS_FRESHNESS_MS` | 5000, 1000, 2000, 10000 | a Runtime's registration and reports; one silent for the freshness time is retired |
| `TETRAL_RUNTIME_<COMMAND>_TIMEOUT_MS` | 30000 each | the time limit of one command to a Runtime ([runtimes](runtimes/README.md)) |
| `TETRAL_PROVIDER_RESCHEDULE_BUDGET`, `TETRAL_COMPACTION_RESCHEDULE_BUDGET` | 3, 2 | how often a failed model request is asked again (0 to 10): the first for each reply of a turn, the second for all the summaries of a turn together |
| `TETRAL_DRAIN_TIMEOUT_MS`, `TETRAL_CANCEL_JOIN_TIMEOUT_MS` | 40000, 5000 | shutdown |
| `TETRAL_ROLE_PUBLIC_KEY`, `TETRAL_ROLE_TOKEN` | | the role token it checks on every call and sends on every command |

The object store's and the database pool's settings are those of
`internal/blob` and `internal/dbconnect`.

## Who may call it

Every call carries a role token, signed with the key `tetral-server init`
made and checked by `runtimeapi` (`runtimeapi.MethodAuthorizer`):

| Role | Calls |
| --- | --- |
| `runtime` | the 40 calls of a Runtime |
| `gateway` | `ResolveAttachment` (its part provider-gateway); `ClaimMcpToolResult`, `CommitMcpToolResult`, `RelinquishMcpToolResult` (its part mcp-connector) |

Agent Controller itself calls a Runtime with the role `agent-controller`.

## Records and metrics

One table declares every record the process may write
(`observability.json`); a record that is not declared fails the test that
writes it. A failure is written through `workload.WriteFailure` with a code
declared under its event.

**An internal failure that ends something for a developer** is recorded
once, after the transaction that stores its outcome has committed
(`runtimecontrol.RecordInternalErrorTx`, which hands
`workload.RecordInternalError` to the transaction's `AfterCommit`): a
transaction that rolls back records and counts nothing. The record is
`session.internal_error` with the workspace, Session and thread, the cause as
a fixed code, and as fields of their own the input (`runtime.input.id`) and
its tries (`delivery.tries`, `delivery.max_tries`) where there is one; the
counter is `tetral_session_internal_errors_total{cause}`. The developer
receives `internal error` and nothing else. The codes: `delivery_exhausted`,
`input_rejected`, `interrupt_exhausted`, `recovery_exhausted`,
`released_before_continuation`, `runtime_lost`, `runtime_terminated`,
`subagent_mail_exhausted`, `subagent_mail_refused`, and, written by the public entry for a request it
answers with a `5xx` other than a refusal while its disk is below its floor,
`request_failed` (with `request.id` and `http.route`).

`delivery` writes one `delivery.step` record for each look at owed work and
counts `tetral_agent_controller_delivery_steps_total{outcome}`
(`done`, `failed`, `paused`, `refused_for_good`); `upkeep` and `runtimes`
write the records their READMEs name.

## Paths not yet proven

The control side of every path is written. A path is **proven** when one test
on the whole-system fixture ([integration](../../integration/README.md))
drives it through the five real processes and reads the rows. The Runtime
serves every command of its service.

`delivery/paths-not-yet-proven.json` is the table of the commands the Runtime
does not serve, and it is empty.
`integration/static/delivery_paths_not_yet_proven_test.go` compares it with
the commands the Runtime's handlers answer `unimplemented`: a handler that
answers so fails the check until its command has a line in the table, and the
line leaves it together with the test that proves the path.

| Path | The Runtime's command | State | The check that proves it |
| --- | --- | --- | --- |
| an ordinary message; an input that starts no run | `AcceptInput`, `AcceptNonStartingInput` | proven | `TestAMessageIsAnsweredByTheModelThroughTheFourProcessesAndTheSessionRestsIdle`: a message is delivered once under the binding the database names, committed by the run that took it and answered by the model. `TestEngineChainConfigurationUpdateQueuesInArrivalOrder`: an input that starts no run is accepted, starts none, and the next run commits it and tells it to the model once. A refusal turned into a rejection: with tool calls |
| a configuration change | `ApplyRuntimeConfig` | proven | `TestEngineChainConfigurationUpdateQueuesInArrivalOrder`: two changes of an unbound Session owe nothing and its first load is under the latest generation; with Agent Controller stopped, a notice, a change, a notice and a change are stored, and the Runtime is then sent the first notice, one `ApplyRuntimeConfig` of the latest generation and the second notice, in that order; a message, a notice, a change and a message arrive in that order. The two moments at which a later generation is stored around an earlier one's call are read in `internal/deliverystore`, and what the Runtime installs from a load and from an update in its own tests (`session_level.rs`) |
| idle release | `CleanupSession` | proven | `TestEngineChainArchivedSessionIdleReleaseFreesCapacityForNextSession`: on a Runtime with one place, the archive of the Session that holds it is followed by the release and the Runtime's `CleanupSession`, and the same process accepts the next Session. `TestASessionIdlePastItsTimeIsReleasedAndTakenUpAgainWithItsHistoryWhileOneThatOwesAnInputIsPostponed`: a Session idle past its time is released and its Runtime told once, `EXPIRED`, and its next message loads the thread with its history; a Session whose input is out keeps its binding and its time is pushed forward by the idle time. A release whose `CleanupSession` is lost is repaired by the Runtime's `CheckRuntimeBindings`, read in the Runtime's tests (`session_level.rs`) and in `internal/runtimeapistore`, not on the whole system |
| deletion cleanup | `CleanupSession` | proven | `TestEngineChainDeletedSessionCleansBindingAttachmentsAndFreesCapacity`: a bound Session that holds an image is deleted; its binding, its attachment row and the stored object are gone, `sessions.delete_cleanup_finished_at` is set, and the same process accepts the next Session. `TestADeletionWhoseCleanupCallIsLostStaysOwedAndIsSentAgainUnderTheSameOperationUntilTheRuntimeAnswers`: a cleanup call lost before the Runtime saw it, and one lost after the Runtime completed it, leave the cleanup owed with the binding and the image kept; the same call is sent again, and the cleanup finishes with both gone only after the Runtime's answer |
| a silent Runtime retired, its Sessions and inputs handed back | none | proven | `TestEngineChainASilentRuntimeIsRetiredAndItsSessionsAndInputsHandedBack` |
| Agent Controller killed with a delivery out, another started in its place | none | proven | `TestAControllerKilledWhileItDeliversAMessageIsReplacedByOneThatDeliversItAgainAndTheMessageIsAnsweredOnce`: the delivery the killed one left open, before the Runtime saw it and after the Runtime accepted it unanswered, is sent again by the new one, taken or answered as a duplicate, and the message is answered once |
| a Runtime started again; a new incarnation while the old lives | none | proven | `TestEngineChainARuntimeStartedAgainAsksItsOpenTurnAgainAndTakesItsOwedInputsOnce`, `TestEngineChainANewIncarnationWhileTheOldLivesTakesTheRuntimeAtItsFirstAcceptingReport` |
| a message with no Runtime uses no try | none | proven | `TestEngineChainAMessageWithNoRuntimeUsesNoTryAndReachesTheFirstRuntime` |
| Runtimes of different capacities | none | proven | `TestEngineChainRuntimesOfDifferentCapacitiesOnOneHost` |
| an interrupt of a running thread | `Interrupt` | proven | `TestAnInterruptInTheMiddleOfAReplyKeepsItsFinishedPartEndsTheRequestOnceAndTheNextMessageGoesOn`: two interrupts at once end the open request once and cancel the message that waited. `TestAnInterruptBeforeARunCommittedItsMessageCommitsThatMessageOnceAndCancelsTheMessageThatWaited`: the interrupt's commit, asked again after its answer was lost, answers the same receipt. `TestAnInputDeliveredLateToARuntimeThatAcceptedAnInterruptIsRefusedWhenItCameBeforeTheInterruptAndTakenWhenItCameAfter`. `TestARuntimeKilledWithAnInterruptNotYetCommittedLeavesTheRequestToTheInterruptDeliveredAgain`: the interrupt handed back from a killed Runtime is delivered to the next one, which ends the request with it. `TestAnInterruptCancelsTheCallThatRunsAndStartsNoCallThatWaitedBehindIt`: an interrupt while a command runs and an edit waits behind it sends the computer one cancel, gives the command the unknown outcome text and the edit the no-effect text, sends no instruction for the edit, and the next turn's command starts without a wait |
| the recovery of a thread | `RecoverThread` | proven | `TestAThreadWhoseRuntimeIsKilledWithAModelRequestOpenIsAskedAgainOnceUnderTheIdentityOfTheLoss`: the recovery reaches the next Runtime under its own identity and the lost binding's, the request is asked again once, and the same recovery delivered again is a duplicate. `TestAThreadWhoseRuntimeIsKilledDuringItsLastRetryEndsItsTurnWithAnErrorAndIsNotAskedAgain`, `TestARuntimeKilledAfterAnInterruptWasCommittedAndBeforeItsRunEndedHasTheRunEndedByTheRepair`, `TestARuntimeKilledAfterAReplyWasStoredGetsOnlyTheRunsEndAndARunWithNoRequestOfItsOwnIsAsked`, and under a handoff `TestARuntimeToldToStopHandsAThreadThatWaitsToAskAgainToTheNextRuntimeUnderItsHandoff`. A later recovery that replaces an earlier one has no whole-system test |
| mail between agents | `AcceptAgentMail` | proven; mail whose tries are used up has no whole-system test | `TestChildrenOpenUpToTheLimitAndACallThatCannotTakeEffectIsAnsweredInItsOwnWordsAndWritesNoRow`: the mail of each child's ended run, a failed one included, reaches the main thread once. `TestACallThatOpenedOrWroteToASubAgentIsFollowedByTheSameModelRequestFromTheRuntimeThatHeldItsThreadAndFromOneThatLoadsItAndItsEffectIsStoredOnce`: the mail of a `send_message` whose Runtime was lost after the mail was stored is delivered once, to a Runtime that held the Session and to one that loads it. `TestMailAndACommandsEndThatReachAChildReopenedBeforeItsRuntimeHeardThatItsCloseIsStoredAreReadOnceWithNoFurtherDelivery`: mail for a reopened child is read once. `TestTwoInterruptsCancelTheMessageThatWaitedBehindAnOpenCallAndKeepTheMailOfAChildAndTheEndOfACommandWhichTheNextRequestReadsOnce`: an interrupt keeps the mail that waited. What the Runtime answers a mail is read in its own tests (`thread_level.rs`, `thread_load/tests.rs`), and that the command carries the mailbox row's place and content in `internal/runtimeapistore` |
| a task notification | `AcceptTaskNotification` | proven | `TestTheEndOfACommandThatKeptRunningStartsATurnThatReadsItOnce`: the end of a command whose thread has left memory loads the thread and starts a turn whose first model request holds the end's entry, a second report of the end adds no notification, the command's number is then unknown to `write_stdin`, and the end of the machine's connection tells the thread of the command still running there that its outcome is unknown. `TestACommandThatEndsBeforeItsCallHasAResultIsToldByThatResultAndByNoNotification`: a command that ends before its call has a result is told by that result, and its notification is cancelled undelivered. `TestTheEndOfAChildsCommandThatComesBeforeDuringOrAfterItsCloseIsParkedWhileTheChildIsClosedAndReadOnceWhenItIsReopened`: the end of a child's command that comes before, during or after the child's close is parked while the child is closed and read once when it is reopened |
| a tool confirmation | `ResolveToolConfirmation` | proven | `TestCallsThatWaitForTheDevelopersAnswerRunOnceWhenAllowedAndGetTheDevelopersWordsWhenDenied`: of three calls that wait, the allowed one reaches the computer once under the sandbox its escalation asked for and gets its result, each denied one gets the developer's words or the fixed text and reaches no computer, the Session waits for exactly the calls not yet answered, and the next model request holds the three results and the three answers. `TestACallThatMayRunStartsWhileAnEarlierCallOfItsReplyWaitsForTheDevelopersAnswer`: a command behind an edit that waits reaches the computer while the edit still waits. `TestCallsAllowedWhileNoRuntimeHoldsTheirThreadRunInTheModelsOrderWhenARuntimeLoadsIt`: an edit and a command, allowed command first while no Runtime runs, start edit first on the Runtime that loads the thread, the command waiting at the gate until the edit has its result. `TestACallThatWaitedWhileItsToolWasDisabledRunsOnceWhenAllowedAndTheNextCallOfTheToolIsRefused`: a call that waited while a change disabled its tool runs once under its first decision, in memory and after a load by the next Runtime, the model is told of the change once and its next call of the tool is refused. `TestAnArchiveGivesEachCallThatWaitsOrWasAnsweredAndNotStartedItsResultAndNoMachineAnInstruction`: an archive gives a call nobody answered and a call allowed and not started the archive's text, a denied call the developer's words, cancels both stored answers and sends no computer an instruction |
| a custom tool result | `ResolveCustomToolResult` | proven | `TestAScriptCallsACustomToolTheClientAnswersAndReadsAnAnswerOfThreeMillionEncodedBytesAsItsDataAfterAnAnswerTooLargeToDeliverIsRefusedWithNothingWritten`: a script calls a custom tool, the Session rests with `requires_action` at once, the client's answer is delivered and committed with no history entry, and the script reads it as the call's data and ends with it in its text |
| an approval review | `EnsureApprovalReviewerTrunk`, `EnsureApprovalReviewerSidecar`, `AdmitApprovalReviewInput`, `CloseOutApprovalReviewerCall`, `CloseApprovalReviewer` | proven | the `engine_chain_review*_test.go` and `engine_chain_storm_reviews_test.go` tests in `integration/`: a review's opening, its answer, its loss, its recovery and its release beside a stop, on the whole system; what only a direct call can bring about (a record outside its reviewer thread, a review of an offline ephemeral computer) is read in `internal/runtimeapistore` |
| the calls of `runtimeapi` nobody calls yet (the results of MCP tools) | | moved unchanged | with the units that make the Runtime call them |

The decisions below are written and are held by the one entry of a write
([delivery](delivery/README.md#the-one-entry-of-a-write)); none has a
whole-system test: each needs a Runtime that can be made to hold or refuse a
call, or its test is not written.
No test plays a Runtime or a controller in their place.

Two decisions of the same entry are proven by
`TestOfTwoSessionsOnOneDeliveryPlaceTheWaitingOneGoesBeforeTheLaterWorkOfTheOneThatHeldIt`,
with Agent Controller limited to one Session with calls out and a Runtime
that has room for four: an interrupt is sent while the Session's
configuration call is out, whoever waits for the place; and a Session with
more to send gives its place to the Session that waited before its later
message is sent. That a thread's next input is sent while another thread's
call is out is proven by
`TestAThreadsNextInputIsSentWhileAnotherThreadsCallIsOutAndEachIsTakenOnce`:
the main thread's next message is taken and answered while a worker's mail
is held on its way to the Runtime, and the mail is sent once when let go.

| Decision | What the Runtime must do first | The check that proves it |
| --- | --- | --- |
| a message overtaken by an interrupt after it was read is not sent ahead of it | nothing more; the test is not written | post a message, then an interrupt of its thread before the message's decision: the interrupt arrives first |
| a recovery is not sent while the Session's configuration call is out | nothing more; the test is not written | lose the Runtime of a Session whose configuration call is out: the recovery is sent after the configuration's answer |
| a recovery, an input or an interrupt whose tries are used up is not ended while a configuration change is owed before it, or after its row was handed back | fail a delivery ten times | use up a recovery's tries during a configuration call: the Session is not terminated |
| an earlier controller's late answer or ending changes nothing of a later controller's call | hold a call open across a controller's restart | start a second controller while the first one's call is out: the row keeps the later call's identity |
| mail's decision names its call and can be decided again | nothing more; the test is not written | the mail row of the table above |
| an unbound notice with spent tries starts its count again at the scan and keeps it when its Session is bound first | refuse a delivery, so a notice has tries spent | a notice refused nine times, then handed back, is delivered after its Session is bound again |
| an outcome whose transaction rolls back leaves no record and no count | fail at the commit of an ending | none planned: the record is written by `RecordInternalErrorTx` only after commit |

Configuration changes queue in the order they arrived among the Session's
inputs, and only an interrupt passes one
([what is owed](#what-is-owed-and-where-it-is-stored)).
