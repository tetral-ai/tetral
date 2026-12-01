# integration

Tests that cross more than one component. The main one is the **whole-system
fixture**: a test starts the four real processes through `tetral-server` on a
real PostgreSQL, calls the public address as a developer does, and reads the
rows. A path of the product is proven by one such test.

| In this folder | What it is |
| --- | --- |
| `engine_chain_*_test.go` | the whole-system fixture and its tests (this README) |
| `static/` | rules of the repository checked without running it: which package may hold what, the census of `runtimeapi`'s calls, the table of unproven delivery paths against the Runtime's handlers |
| `enginetest/` | test clients of the public API and of the machine protocol, which check every answer against the API file ([its README](enginetest/README.md)) |
| `transporttest/`, `transport_probe_*`, `protected_*` | connections under faults and with TLS to PostgreSQL and the object store ([its README](transporttest/README.md)) |
| `public_process_fixture_test.go` | the public entry started alone |

## Run the whole-system tests

You need Go, Rust and Bun as the [front page](../README.md#getting-started)
says, Docker for the PostgreSQL below (or a PostgreSQL 18 of your own), and
`bun` on `PATH`.

**1. A PostgreSQL the tests may create databases on.** Each test makes its own
database and removes it, so it needs an account that can create databases and
roles. The repository's compose file gives one:

```bash
docker compose up -d --wait
export TETRAL_TEST_DATABASE_URL='postgres://postgres:postgres@127.0.0.1:7799/postgres?sslmode=disable'
```

**2. The programs.** The tests start built programs; they do not build them.

```bash
make build
export TETRAL_TEST_ENGINE_BIN="$PWD/bin"
```

`make build` puts `tetral-server`, `tetral-entry`, `tetral-agent-controller`,
`tetral-auth-policy`, `tetral-agent-runtime` and `gateway.js` there. After a change, build again: a test runs what is in
that folder, not the source.

**3. The tests.**

```bash
go test ./integration -count=1 -timeout 20m -run 'TestEngineChain' -v
```

All of them take about four and a half minutes; the ten of the public side
(`K1`, `K2`, `K3`, `K8`, `K9`, `K11`) and the gateway's about half a minute. Without
`TETRAL_TEST_ENGINE_BIN` the tests skip. The two database tests of `K1` start
a PostgreSQL of their own in Docker, the second with `docker compose` under a
project name of its own.

Each test uses a home folder of its own under the test's temporary directory
and a free block of 50 ports between 10000 and 32049, below the ports the
system gives to outgoing connections, so tests of one run do not meet, and nothing
touches `.tetral-server/` or the ports 7700 to 7799 of a system you run
yourself.

## The tests

| Test | File | What it proves |
| --- | --- | --- |
| `TestEngineChainSmoke` | `engine_chain_smoke_test.go` | a message sent through the public address is accepted by the Runtime the database names |
| `TestEngineChainK1InitWorkspacesStartStopAndRepeat` | `engine_chain_k1_test.go` | `init`, two workspaces, `start`, `stop`, and each of them repeated |
| `TestEngineChainK1InterruptedInitFinishesOnItsRetry` | `engine_chain_k1_test.go` | an `init` stopped half way is finished by the next |
| `TestEngineChainK1AFailedChildFailsTheStartAndLeavesNoProcess` | `engine_chain_k1_test.go` | a process that cannot start fails `start`, and nothing is left running |
| `TestEngineChainK1OnAGivenDatabaseThatDemandsTLSWithNoDockerForTheLauncher` | `engine_chain_k1_databases_test.go` | a database of the person's own that demands TLS |
| `TestEngineChainK1OnTheComposeFilesDatabaseWithItsOwnAccount` | `engine_chain_k1_databases_test.go` | the compose file's database and its ordinary account |
| `TestEngineChainK2EachCredentialOnItsOwnPathsThroughTheEntry` | `engine_chain_k2_test.go` | an API key, an exchanged token and a connection key each open their own routes and no other |
| `TestEngineChainK3ARoleTokenAndAUserCredentialAreNeverTakenForEachOther` | `engine_chain_k3_test.go` | a process's role token opens no public route, and a developer's credential opens no call between processes |
| `TestEngineChainK4ASilentRuntimeIsRetiredAndItsSessionsAndInputsHandedBack` | `engine_chain_k4_test.go` | a killed Runtime is retired within the freshness time; its Sessions and inputs go to another Runtime; its late writes change nothing |
| `TestEngineChainK5ARuntimeStartedAgainTakesItsOwedInputsOnce` | `engine_chain_k5_k6_k7_test.go` | a Runtime started again takes what it owed, once |
| `TestEngineChainK5ANewIncarnationWhileTheOldLivesTakesTheRuntimeAtItsFirstAcceptingReport` | `engine_chain_k5_k6_k7_test.go` | a second start of the same Runtime retires the first at its first report |
| `TestEngineChainK6AMessageWithNoRuntimeUsesNoTryAndReachesTheFirstRuntime` | `engine_chain_k5_k6_k7_test.go` | with no Runtime a message stays owed and uses no try; the first Runtime gets it |
| `TestEngineChainK7RuntimesOfDifferentCapacitiesOnOneHost` | `engine_chain_k5_k6_k7_test.go` | Sessions are placed up to each Runtime's capacity; one more waits until a place is free |
| `TestEngineChainK8AnImageStoredThroughTheAPIIsReadBackThroughTheEventList` | `engine_chain_k8_test.go` | an image goes into the object store and comes back through the event list |
| `TestEngineChainK9AProviderKeyFromStandardInputIsRecoveredByTheGatewaysPoolAfterARestart` | `engine_chain_k9_test.go` | a model key given on standard input is in no file of the home and is found again after a restart |
| `TestEngineChainK11ACrossingOperationLeavesOrdinaryReadsInTheirWorkspace` | `engine_chain_k11_test.go` | one workspace's reads are untouched by another workspace's work |
| `TestEngineChainAnIdleSessionIsArchivedWhileItsMessageWaitsAndTheMessageIsVoided` | `engine_chain_archive_test.go` | a Session that shows idle is archived though no Runtime has taken its message; the message is voided and no Runtime gets it later |
| `TestEngineChainAnIdleThreadIsArchivedWhileItsMessageWaitsAndTheMessageIsVoided` | `engine_chain_archive_test.go` | the same for a thread's archive |
| `TestEngineChainAnIdleSessionIsArchivedWhileARuntimeHoldsItsMessageAndTheRuntimesCommitIsRefused` | `engine_chain_archive_test.go` | the same while a Runtime holds the message: the Runtime's commit of it is refused and the Session's binding is released (about a minute, the release's cycle) |
| `TestEngineChainAThreadArchiveAndARuntimesCommitAtTheSameTimeBothEndWithNoInternalError` | `engine_chain_archive_test.go` | a thread's archive and the Runtime's commit of that thread's message, held until both wait for a lock: the commit is stored, the archive answers 200 or 409, and no internal error is recorded |
| `TestEngineChainAReplacedControllerExitsAndRetiresNoRuntimeByItsOwnSettings` | `engine_chain_controller_test.go` | a second Agent Controller started beside the first: the first exits, and a silent Runtime is not retired by the first's shorter freshness time |
| `TestEngineChainAReplacedControllerRenewsNoRuntimeByItsOwnSettings` | `engine_chain_controller_test.go` | a replaced Agent Controller with a longer freshness time, still running: a Runtime's report to it is refused and moves no time, and the Agent Controller in charge retires the Runtime by its own shorter time |
| `TestEngineChainAnUnboundNoticesSpentCountStartsAgainAtTheScanAndIsKeptWhenItsSessionIsBoundFirst` | `engine_chain_notice_test.go` | *(controller played)* at nine and at ten of ten tries spent: a notice the scan finds with no binding starts again at zero and is accepted under the next binding with no error; one whose Session was bound before any scan keeps its count and ends at the limit |
| `TestEngineChainANoticeHandedBackAfterItsLimitWasReadIsNotEndedAndStartsAgain` | `engine_chain_notice_test.go` | *(controller played)* a notice read at its limit, then handed back by its Runtime's retirement, is not ended by the earlier reading; the scan starts its count again |
| `TestEngineChainAnInternalFailureOfARequestIsRecordedAndCountedOnceForTheOperator` | `engine_chain_operator_signal_test.go` | a request that fails inside answers `internal error` and leaves one operator's record and one count |
| `TestEngineChainAnErrorWhoseTransactionRolledBackIsNotCountedAndACommittedOneIsCountedOnce` | `engine_chain_operator_signal_test.go` | *(controller played)* an ending whose transaction rolls back is neither recorded nor counted; the committed one once, with the input and its tries as fields |
| `TestEngineChainAQuietRoutesInternalFailureIsRecordedAndCountedAndItsSuccessLeavesNoRecord` | `engine_chain_operator_signal_test.go` | a machine's heartbeat that fails inside answers 500 and leaves one operator's record and one count; one that succeeds leaves no record |
| `TestEngineChainAMessageWhoseTurnPassedBeforeItsDecisionIsNotSent` | `engine_chain_decisions_test.go` | *(controller played)* a message read as owed, then overtaken by an interrupt or a configuration change, is refused at its decision and its row is untouched |
| `TestEngineChainADeletionWhoseRuntimeRefusesItsCleanupIsFinishedOnlyWithItsBindingAndImageGone` | `engine_chain_decisions_test.go` | *(controller played)* a cleanup the Runtime refuses for good is finished only after the binding and the image are gone |
| `TestEngineChainACleanupWhoseCallNeverReachedTheRuntimeStaysOwedAndTheRuntimesPlaceIsFreedByItsAnswer` | `engine_chain_decisions_test.go` | *(controller played, real Runtime of capacity one)* a cleanup call that ends in a gRPC error before it is sent leaves the cleanup owed and the binding kept; the next call reaches the Runtime, its answer finishes the cleanup, and the Runtime accepts another Session's message |
| `TestEngineChainALateAnswerOfAReplacedControllerLeavesTheLaterDecisionsCall` | `engine_chain_decisions_test.go` | *(controller played)* an earlier controller's late answer changes nothing of the call a later controller decided |
| `TestEngineChainMailDecidedByTheControllerNamesItsCallAndIsDecidedAgainAndAccepted` | `engine_chain_decisions_test.go` | *(controller played)* a mail's decision names its call and counts a try; it can be decided again and accepted |
| `TestEngineChainAnInterruptIsSentWhileAConfigurationCallIsOut` | `engine_chain_decisions_test.go` | *(controller played)* an interrupt is sent while the Session's configuration call has not returned |
| `TestEngineChainAThreadsNextInputIsSentWhileAnotherThreadsCallIsOut` | `engine_chain_decisions_test.go` | *(controller played)* a thread's next message is sent while another thread's call has not returned |
| `TestEngineChainARecoveryReadBeforeAConfigurationChangeIsNotSentWhileTheConfigurationCallIsOut` | `engine_chain_decisions_test.go` | *(controller played)* a recovery read as owed before a configuration change is not listed while the configuration is owed, and its decision made while the configuration call is out sends nothing and uses no try |
| `TestEngineChainAnInterruptReachesItsSessionWhileEveryPlaceIsTakenAndAnotherSessionWaitsForOne` | `engine_chain_decisions_test.go` | *(controller played, one Session at a time)* with the one place taken by a Session whose configuration call is out and another Session waiting for it, an interrupt of the first is sent before the configuration returns |
| `TestEachSessionsMachineTableCarriesItsOwnComputersFacts` | `engine_chain_vectors_test.go` | each Session's machine table and machine messages hold its own computers' facts; pins `machine-table/two-sessions-one-device.json` for the Runtime's tests |
| `TestAMessageWhoseCommandCannotFitOneDeliveryEndsUndeliveredAndTheMessagesAroundItArriveInOrder` | `engine_chain_queued_input_vectors_test.go` | *(Runtime played)* a message whose command is exactly one delivery is sent, one byte more ends undelivered with no error, its row read as ended at the moment the next message's command arrives, and the messages around it arrive in order; pins the three `queued-input` vectors for the Runtime's tests |
| `TestEngineChainOneGatewayProcessServesItsTwoPartsAndStopsClean` | `engine_chain_gateway_test.go` | one gateway process serves each part at its own address to a Runtime's token only, gives one metrics text, and stops at once while a caller still holds its channels |

The paths no test drives yet, and the check that would prove each, are listed
in [Agent Controller's README](../services/agent-controller/README.md#paths-not-yet-proven).

## A test that plays the controller

Some orders of events cannot be made with real processes: a request that
arrives between the controller's read and its decision, a Runtime that answers
what the real Runtime does not answer yet, a transaction that rolls back. For
these, a test builds the state through the public address with the four
processes, then ends the Agent Controller process and takes its place
(`c.playController()`): it registers the next incarnation and calls the real
`deliverystore` and the real `delivery.Controller` on the same database, step
by step, with a Runtime of its own behind `delivery.RuntimeCommandSender`
where an answer has to be held or chosen. Nothing of the store or of the
controller is replaced. Such a test has about ten seconds after it ended the
controller: the real Runtime's reports are no longer taken, and it is retired
for silence after that.

| What a test does | With |
| --- | --- |
| end the Agent Controller and take its place | `controller := c.playController()` |
| read what a Session is owed | `controller.owed(session)` |
| one decision, one storing | `controller.store.PrepareRuntimeCommand(…)`, `MarkRuntimeInputAccepted(…)`, `FinalizeRuntimeDelivery(…)` |
| run the real controller loop against a Runtime of the test | `controller.run(sender)` |
| a second controller of real processes | `c.startController(grpcOffset, httpOffset, settings…)` |
| one input's row | `c.inputRow(session, input)`: `status/call/tries` |

## A test that plays a Runtime

A test that needs every command Agent Controller sends, byte for byte, starts
the system with no Runtime (`c.removeRuntime("runtime-1")`) and plays one
(`runtime := c.playRuntime()`): it registers with the real Agent Controller,
reports every second, serves the Runtime's command service on a port of its
own, loads the thread's context at the first command of a binding as the
Runtime does, and answers each `AcceptInput` accepted. The test reads the
commands in the order they came (`runtime.next(…)`) and writes a run's events
as a Runtime would (`runtime.runAndIdle(session, inputs…)`,
`runtime.drain()`, `runtime.release(session)`). The entry, Agent Controller
and the gateway are the real processes.

The two tests above that pin vectors write files under
`services/agent-runtime/testdata`, which the Runtime's tests read
([their README](../services/agent-runtime/testdata/README.md)). They compare
their output with the file; `TETRAL_UPDATE_VECTORS=1` rewrites it, and the
Runtime's readers are run after a rewrite:

```bash
cd services/agent-runtime
cargo test --locked -p tetral-runtime-testkit --test thread_level --test session_level
```

`go test ./integration` with no `-run` ends with a check that every vector in
`testdata/pinned-vectors.json` was written by the test it names.

## The fixture

`engine_chain_fixture_test.go` holds it; `engine_chain_k4_test.go` and
`engine_chain_k5_k6_k7_test.go` add the helpers for Runtimes and rows.

| What a test does | With |
| --- | --- |
| a system of its own: home, database, ports | `c := newEngineChain(t)`; it is stopped when the test ends |
| the launcher's commands | `c.init()`, `c.start()`, `c.stop()`, `c.run("provider-key", "add", …)` |
| a workspace and its API key | `key := c.createWorkspace("name")` |
| a call on the public address | `c.call(method, path, apiKey(key), body)` returns the status, the headers and the body; `c.createAgent`, `c.createSession`, `c.sendMessage` are the common ones |
| wait for a state | `c.eventually("what is awaited", limit, func() (bool, string) {…})`; the string is what the failure prints |
| read the rows | `c.admin`, a connection that sees every workspace (`c.admin.QueryRow(…)`); `c.inputs(session)`, `c.binding(session)`, `c.rowsOf(session)` |
| read a process's records | `c.logRecords("agent-controller")`, one map for each JSON line of `logs/<name>.log` |
| kill or find a process | `c.kill("runtime-1")`, `c.pid("entry")` |
| more Runtimes, or none | `c.writeRuntime(id, grpcOffset, httpOffset, capacity)` before `start`; `c.removeRuntime("runtime-1")`; `c.startRuntime(…)` starts one by hand so that the test owns its process |
| call `runtimeapi` as a Runtime would | `c.runtimeAPIAs("runtime-1")` with `c.scopeOf(session, binding)` |

When a launcher command fails, the failure prints the command's output and the
last lines of each process's log.

## Add a test

A new path gets a file `engine_chain_<name>_test.go` in this package. It acts
through the public address and then reads the rows:

```go
package integration

import (
	"testing"
	"time"
)

func TestEngineChainAMessageIsAcceptedOnce(t *testing.T) {
	c := newEngineChain(t)
	c.init()
	key := c.createWorkspace("first")
	c.start()
	session := c.createSession(key, c.createAgent(key, "agent"))
	c.sendMessage(key, session, "a long task")
	c.eventually("the message accepted once", time.Minute, func() (bool, string) {
		state := c.inputs(session)
		return state == "inbox=accepted owed=0 errors=0 messages=1", state
	})
}
```

This one passes as it stands: the Runtime accepts the message. A test of a
path the Runtime does not serve yet reads further rows the same way.

Rules that keep these tests worth having:

1. **Through the public address and the rows.** A test sends what a developer
   sends and reads what the database holds. It does not call a package's
   function to put the system into a state, and it does not assert on a text
   meant for a person. The exception is a state only a Runtime's run can
   make and the Runtime does not make yet (a child thread, mail between
   threads): a test that plays the controller writes it with the producer's
   own function.
2. **One path, named by what it proves.** The name is a sentence; the test
   fails for one reason.
3. **Real processes.** Nothing is replaced by a double. A fault is made the
   way it happens: a process is killed, stopped or started again. Where the
   order of two events must be exact, the test plays the controller (above)
   and nothing else.
4. **Wait for a state, never for a time.** `c.eventually` with a limit; no
   sleep.
5. **When the path was in the table of unproven paths**, remove its line from
   `services/agent-controller/delivery/paths-not-yet-proven.json` in the same
   change; `static/delivery_paths_not_yet_proven_test.go` fails until the
   table and the Runtime agree.

No unit test is asked for beside it. A rule that a whole-system test cannot
reach (a rule of the repository's layout, a table that must match a list) goes
to `static/`.
