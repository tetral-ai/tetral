# integration

Tests that cross more than one component. The main one is the **whole-system
fixture**: a test starts the four real processes through `tetral-server` on a
real PostgreSQL, calls the public address as a developer does, and reads the
rows. A path of the product is proven by one such test.

| In this folder | What it is |
| --- | --- |
| `engine_chain_*_test.go` | the whole-system fixture and its tests (this README) |
| `static/` | rules of the repository checked without running it: which package may hold what, the census of `runtimeapi`'s calls, the table of unproven delivery paths against the Runtime's handlers |
| `fakeprovider/` | the model provider of these tests and the Gateway's test bundle that reaches it ([its README](fakeprovider/README.md)) |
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
`tetral-auth-policy`, `tetral-agent-runtime` and `gateway.js` there, and installs
the fake provider's packages. After a change, build again: a test runs what is in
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
| `TestEngineChainConfigurationUpdateQueuesInArrivalOrder` | `engine_chain_configuration_queue_test.go` | two changes of an unbound Session owe nothing and its first load is under the latest generation; work stored while Agent Controller is stopped reaches the Runtime in the order it arrived: a notice, one configuration call of the latest of two changes, a notice; then a message, a notice, a change, a message |
| `TestEngineChainArchivedSessionIdleReleaseFreesCapacityForNextSession` | `engine_chain_release_test.go` | on a Runtime with one place, the archive of the Session that holds it is followed by its release and the Runtime's cleanup, and the same process accepts the next Session |
| `TestEngineChainDeletedSessionCleansBindingAttachmentsAndFreesCapacity` | `engine_chain_release_test.go` | a deleted Session's binding, attachment row and stored object are gone, its cleanup is marked finished, the same process accepts the next Session, and no answer about it holds an internal word |
| `TestEngineChainAReplacedControllerExitsAndRetiresNoRuntimeByItsOwnSettings` | `engine_chain_controller_test.go` | a second Agent Controller started beside the first: the first exits, and a silent Runtime is not retired by the first's shorter freshness time |
| `TestEngineChainAReplacedControllerRenewsNoRuntimeByItsOwnSettings` | `engine_chain_controller_test.go` | a replaced Agent Controller with a longer freshness time, still running: a Runtime's report to it is refused and moves no time, and the Agent Controller in charge retires the Runtime by its own shorter time |
| `TestEngineChainAnInternalFailureOfARequestIsRecordedAndCountedOnceForTheOperator` | `engine_chain_operator_signal_test.go` | a request that fails inside answers `internal error` and leaves one operator's record and one count |
| `TestEngineChainAQuietRoutesInternalFailureIsRecordedAndCountedAndItsSuccessLeavesNoRecord` | `engine_chain_operator_signal_test.go` | a machine's heartbeat that fails inside answers 500 and leaves one operator's record and one count; one that succeeds leaves no record |
| `TestEachSessionsMachineTableCarriesItsOwnComputersFacts` | `engine_chain_vectors_test.go` | each Session's machine table and machine messages hold its own computers' facts; pins `machine-table/two-sessions-one-device.json` for the Runtime's tests |
| `TestAMessageWhoseCommandCannotFitOneDeliveryEndsUndeliveredAndTheMessagesAroundItArriveInOrder` | `engine_chain_queued_input_vectors_test.go` | *(Runtime played)* a message whose command is exactly one delivery is sent, one byte more ends undelivered with no error, its row read as ended at the moment the next message's command arrives, and the messages around it arrive in order; pins the three `queued-input` vectors for the Runtime's tests |
| `TestAMessageIsAnsweredByTheModelThroughTheFourProcessesAndTheSessionRestsIdle` | `engine_chain_conversation_test.go` | a message is answered by one model request under the platform key, its reply is the agent's message, and the Session ends idle |
| `TestEngineChainOneGatewayProcessServesItsTwoPartsAndStopsClean` | `engine_chain_gateway_test.go` | one gateway process serves each part at its own address to a Runtime's token only, gives one metrics text, and stops at once while a caller still holds its channels |

## A test that talks to a model

A test that needs a model's reply calls `newConversation(t)`. It starts the
[fake provider](fakeprovider/README.md) on two ports of the test's block and
gives the launcher a bin directory of the test's own: the real
`tetral-server`, `tetral-entry`, `tetral-agent-controller` and
`tetral-agent-runtime`, and a `gateway.js` built for the test from the
production entry, whose provider requests go to the fake provider. The test
says what each request is answered (`provider.expect(…)`), waits for a
request (`provider.reached(id, "arrived" | "finished" | "disconnected", limit)`)
and lets a held one go on (`provider.release(id)`). A request no expectation
matches, or an expectation no request met, fails the test.

The paths no test drives yet, and the check that would prove each, are listed
in [Agent Controller's README](../services/agent-controller/README.md#paths-not-yet-proven).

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
| a call on the public address | `c.call(method, path, apiKey(key), body)` returns the status, the headers and the body; `c.createAgent`, `c.createSession`, `c.sendMessage` are the common ones. With `c.developer = enginetest.NewDeveloper(t)` set after `newEngineChain`, each request and answer is held to the OpenAPI file |
| wait for a state | `c.eventually("what is awaited", limit, func() (bool, string) {…})`; the string is what the failure prints |
| read the rows | `c.admin`, a connection that sees every workspace (`c.admin.QueryRow(…)`); `c.inputs(session)`, `c.binding(session)`, `c.rowsOf(session)` |
| read a process's records | `c.logRecords("agent-controller")`, one map for each JSON line of `logs/<name>.log` |
| kill or find a process | `c.kill("runtime-1")`, `c.pid("entry")` |
| more Runtimes, or none | `c.writeRuntime(id, grpcOffset, httpOffset, capacity)` before `start`; `c.removeRuntime("runtime-1")`; `c.startRuntime(…)` starts one by hand so that the test owns its process |
| call `runtimeapi` as a Runtime would | `c.runtimeAPIAs("runtime-1")` with `c.scopeOf(session, binding)` |
| a setting of a process | `c.env = append(c.env, "NAME=value")` before `c.start()`, for the settings the launcher passes on ([its README](../internal/launcher/README.md#commands)) |
| an Agent Controller of the test's own, beside the first or after it ended | `c.startController(grpcOffset, httpOffset, settings…)` returns its PID |
| the commands a Runtime served, in order | `c.awaitServed("runtime-1", want)` waits until the log holds as many and compares them all; `c.runtimeCalls("runtime-1")` reads them once. Both need `TETRAL_LOG_LEVEL=debug` |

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
   meant for a person.
2. **One path, named by what it proves.** The name is a sentence; the test
   fails for one reason.
3. **Real processes.** Nothing is replaced by a double. A fault is made the
   way it happens: a process is killed, stopped or started again. Where the
   order of Agent Controller's work must be exact, the test ends the real
   Agent Controller, stores the work through the public address and starts
   one again (`c.startController`).
4. **Wait for a state, never for a time.** `c.eventually` with a limit; no
   sleep. An answer on the wire, the row's commit and a process's log record
   are three moments: wait until every row and every record the path must
   leave is there, then compare the whole sequence.
5. **When the path was in the table of unproven paths**, remove its line from
   `services/agent-controller/delivery/paths-not-yet-proven.json` in the same
   change; `static/delivery_paths_not_yet_proven_test.go` fails until the
   table and the Runtime agree.

No unit test is asked for beside it. A rule that a whole-system test cannot
reach (a rule of the repository's layout, a table that must match a list) goes
to `static/`.
