# integration

Tests that cross more than one component. The main one is the **whole-system
fixture**: a test starts the five real processes through `tetral-server` on a
real PostgreSQL, calls the public address as a developer does, and reads the
rows. A path of the product is proven by one such test.

| In this folder | What it is |
| --- | --- |
| `engine_chain_*_test.go` | the whole-system fixture and its tests (this README) |
| `static/` | rules of the repository checked without running it: which package may hold what, the census of `runtimeapi`'s calls, the table of unproven delivery paths against the Runtime's handlers; `doc.go` is its one file outside the tests, since `go build` with named packages refuses a package of tests alone |
| `fakeprovider/` | the model provider of these tests and the Gateway's test bundle that reaches it ([its README](fakeprovider/README.md)) |
| `enginetest/` | test clients of the public API and of the machine protocol, which check every answer against the API file ([its README](enginetest/README.md)) |
| `transporttest/`, `transport_probe_*`, `protected_*` | connections under faults and with TLS to PostgreSQL and the object store ([its README](transporttest/README.md)) |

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
`tetral-auth-policy`, `tetral-agent-runtime`, `tetral-script-host`,
`codex-code-mode-host` and `gateway.js` there, and installs
the fake provider's packages. After a change, build again: a test runs what is in
that folder, not the source.

The tests of a command under review run the production Runtime with its
approval reviewer. The reviewer's requests reach the fake provider on the
Responses route under the OpenAI platform key of the test, and the test
scripts each review's answer: see "A reviewer's request" in the
[fake provider's README](fakeprovider/README.md).

**3. The tests.**

```bash
go test ./integration -count=1 -timeout 20m -run 'TestEngineChain' -v
```

[Find a test and run it](#find-a-test-and-run-it) runs a few of them as CI
does.

Without `TETRAL_TEST_ENGINE_BIN` the tests skip. The two database tests of
the launcher (`engine_chain_launcher_databases_test.go`) start a PostgreSQL of
their own in Docker, the second with `docker compose` under a project name of
its own.

Each test uses a home folder of its own under the test's temporary directory
and a free block of 50 ports between 10000 and 31999, below the ports the
system gives to outgoing connections. The blocks are given in turn and a
block returns when its test has ended, so no two tests that run at once hold
the same one, and nothing
touches `.tetral-server/` or the ports 7700 to 7799 of a system you run
yourself.

The two largest-message cases run in the serial phase. Each commits over
60,000 parts in one RPC. Running independent stacks alongside that write on
a busy runner can force a reload and change the captured replay. Both cases
use the normal RPC deadline and compare the full replay with its pinned vector.

## Find a test and run it

Each test's name says what it proves, and
[`scripts/journeys.json`](../scripts/journeys.json) holds its contract in
full. [`scripts/chain.py`](../scripts/chain.py) searches both from the
repository root:

```bash
python3 scripts/chain.py find interrupt closeout call is stale
python3 scripts/chain.py run TestName 'TestOther/one case'
```

`find` takes a log line, an error or a subject. It answers with the tests that
record that symptom, or else with those whose name and contract hold its words.
For each it prints the contract, the file, the command, and the peers the test
starts, which it reads from the test's source. A test without an entry is found
by its name.

`run` runs every named test in one `-race` process with at most two Engine
stacks at once, as a CI shard does. `--max-engine-stacks N` raises that. First
it checks the Go version against `go.mod`, reads `max_connections` from the
PostgreSQL server and prints what it is about to run. It builds the Go programs
and `gateway.js` aside, in a few seconds, and runs nothing when that build fails
or when one of yours differs from it.
The revision a Go program records of itself is no proof: in a worktree inside
another checkout Go records that other checkout's. For the Runtime and the
script host it has file times only, which are a hint. The Gateway source that
the tests bundle is reported apart. Rebuild what is not shown to be this
checkout's. `make engine-programs` builds neither the Runtime nor the script
host.

`--artifact-only` runs programs that were built elsewhere, such as a baseline or
a release, without comparing them. Its receipts say `ARTIFACT-ONLY`: they prove
nothing about this checkout. The tests, and the Gateway of a test with the fake
provider, are still this checkout's.

It ends with a receipt for each named test and fails when one of them, or any
of its cases, failed, skipped or has no result. `--driver FILE` compiles a
`*_test.go` from outside the checkout into the package.

One test is in no CI shard because it waits for the Gateway's real connection
age of five minutes. It has the build tag `default_age`, which `run` sets:

```bash
python3 scripts/chain.py run TestRepliesThatOverlapTheDefaultGreatestAgeOfAGatewayConnectionAreEachAskedOnceAndAnswered
```

## A test that talks to a model

A test that sends a message to a Runtime needs a model's reply: the Runtime
runs the turn. `provider := c.withModel()`, called after `c.init()` and before
`c.start()`, starts the [fake provider](fakeprovider/README.md) on two ports
of the test's block, stores a platform key for it and gives the launcher a bin
directory of the test's own: the real `tetral-server`, `tetral-entry`,
`tetral-agent-controller`, `tetral-agent-runtime`, `tetral-script-host` and
`codex-code-mode-host`, and a `gateway.js` built
for the test from the production entry, whose provider requests go to the fake
provider. `newConversation(t)` is the same with one workspace and one agent
made. `c.createAgent` makes an agent of the model the key is for.

The test says what each request is answered (`provider.answers(id, text, reply)`
for a request that holds `text`, `provider.holds(…)` for one kept until
`provider.release(id)`, `provider.expect(…)` for every other script: a reply
that calls a tool holds `callOf(tool, arguments)`, and
`PauseAfterToolCalls` keeps it open after the call until `provider.release(id)`
or `provider.cut(id)`), waits for
a request (`provider.reached(id, "arrived" | "finished" | "disconnected", limit)`)
and reads what the model was asked (`arrival.asked(t)`: the system segments,
the offered tools and the history, one line for each block, a tool call and
its result among them). A request no expectation matches,
or an expectation no request met, fails the test. `c.awaitTranscript(key,
session, limit, lines…)` waits for the Session's events and compares them all;
`c.awaitAnswered(key, session, message, reply, …)` does so for turns that were
each answered once.

The Gateway gives a provider 30 seconds to its first event, so a held request is
released, or its caller ended, before that; a request held longer fails as a
provider's timeout would and is asked again.

A test of many turns tells the fake provider a model instead of scripting each
request: see "The model" in the [fake provider](fakeprovider/README.md). The
storm does so. A run given no `TETRAL_CHAOS_SEED` runs the storm's own three
seeds, the second of which once lost a Runtime in the last retry of a turn:
the same seeds in every run, as the check of a pull request runs them. A run
given `TETRAL_CHAOS_SEED`, whole numbers set apart by commas or spaces, runs
those seeds beside its own three, as a nightly run or a reviewer gives new
ones. Each seed
is a subtest with a chain of its own, the seeds side by side, and the storm
logs the seeds it ran with what they reached:

```bash
TETRAL_CHAOS_SEED=918273645,7 go test ./integration -count=1 -timeout 15m -v \
  -run 'TestAStormOfMessagesAnswersInterruptsRefusedRequestsAndLostRuntimesLeavesEveryCallWithOneResultAndNothingHeld'
```

Every seed must end with no rule broken and nothing left, and with what the
store, the Gateway, the provider, the machines and the public surfaces saw
reconciled. Each Session's stream is followed from its creation and opened
again after each loss of the entry. Each stream delivers exactly the Session's
public change rows after the point it opened, in their order, a revision bump
as a second delivery of its event and the `agent.message` events of a model
request at the request's end, as
[the stream's contract](../services/entry/eventstream/README.md#two-cursor-sources)
gives; only the last stream stays open, and its last delivery of each event
shows the `processed_at` and `delivery_status` the list shows. The list shows
exactly the stored public events in their order, and no event of another
Session. No input is left `queued`, `delivering` or `accepted`. Every model
request the Gateway was asked is stored and finished there at most once, the
provider answers no more requests of a Session than its Runtimes asked the
Gateway, each request the provider received holds, value for value and in
order (each text whole in its role, each call's name, arguments and role, each
result's parts, role and error flag, each image or file by its type and the
bytes of the attachment it names, or the Gateway's exact note in its place,
and the reasoning the Gateway sent, which may be left out but not changed),
the input of a model request of its Session and route at the Gateway as the
Gateway lowers it, and every call a machine ran is a stored call of the
Session it ran for. The first own seed's reconciliation is then doctored once
for each of these rules and once for each kind of received value on each
route that carries it, and each doctored copy must be found wrong. In the storm of
scripts every call the remote MCP server received is a stored call of its
Session. A seed that fails
still has what it reached counted and logged with the seeds of the run; the
counts over all seeds and the verifier of the reviews are then not judged.
A turn that ran out of retries is logged with all its thread shows, and a
Session left at such a turn is sent one more message before the storm rests.
On the storm's own three seeds the results it must reach are counted over
the three, and one that none reached fails the run: a call sent to a machine, a reply of the model with
calls and one that finishes a turn, an answer taken, an interrupt, a Runtime
killed and one stopped, a refused request, a Session read from what is
stored, an ephemeral machine claimed, one made ready and one failed, a call
sent to an ephemeral machine, a call of each of the seven tools of sub-agents, an answer
taken for a call of a sub-agent, a message sent right after an interrupt,
two interrupts in a row, a request answered through each of the five
providers, a gateway, an entry and an Agent Controller each killed and
stopped, a gateway lost with a request of the model on its way, and an entry
and an Agent Controller each lost with a call open at a machine. These count the Sessions' own traffic only: a
reviewer's request at the model and a reviewer's command at a machine are in
none of them. The seeds a run is given are held to every rule and log what
they did not reach, but judge neither these counts nor the verifier of the reviews:
whether one seed reaches each of them is decided by the model and by the
timing of its run, and the storm's own seeds prove each of them on every pull
request. The first machine a run claims for an ephemeral Session always
fails, and the other ephemeral Session's first machine fails by its seed, so a
seed whose model sends a command to an ephemeral computer fails at least one
machine; a seed
that failed a machine whose failure the Engine did not take fails.

Fifteen more are of reviews, and each is counted only where the stored rows,
the Runtime's request to the Gateway, the request at the provider and what the
machine received agree about one review of one call. A request at the provider
is taken for the last request of its Session, commands and action that a
Runtime began before it arrived and that no earlier arrival was taken for. How
long after that request's close it arrived is not judged: the fake provider
notes an arrival only after it has read the request, which under load is later
than the Runtime's close of a request it gave up.

| Counted | When |
| --- | --- |
| `reviews allowed` | the provider answered an allow, the allow is recorded, the call is stored as allowed by its review |
| `reviews denied (high_risk)` | the provider answered a denial, a denial of high risk is recorded, the call is stored as denied and reached no machine |
| `reviews timed out` | a timeout is recorded, the provider had answered nothing and was left by its asker, and the Gateway reported no timeout of its own |
| `reviews parse-failed` | the provider answered JSON cut short and a parse failure is recorded |
| `reviews provider-failed` | the provider answered a failure, the request is stored as failed by its provider before the review's deadline, and the record says the verdict is unavailable |
| `reviewer read-only exec calls` | a reviewer's command reached the machine of the call read-only and the reviewer's next request holds one command more |
| `reviewer calls cancelled` | the machine received a cancel for a reviewer's command it had not answered |
| `reviews invalidated by hot approval` | a review ended with no record while an answer to another call of its thread was taken, and the same call was reviewed again |
| `reviews aborted by interrupt` | a review ended with no record while an interrupt was taken, and its command reached no machine |
| `reviews with concurrent parent-child mail` | while a review was asked, its thread sent or was sent a message of a main thread to its child, or a child's final answer to its main thread; both kinds must occur |
| `reviews after cancelled user message` | the first review of a thread whose call came in a reply the model was asked for after the Runtime had taken the interrupt that took a message back; its reviewer was given none of that message |
| `turn breaker trips` | a review was refused at the limit of denials with no request to its reviewer, after three denied calls of its run |
| `policy file hot reloads` | a review was asked under a policy the storm wrote while it ran, and under that one policy to its end |
| `reviews across Runtime SIGKILL` | a reviewer's request was open when a Runtime was killed, and is ended with its call holding one result |
| `reviews across Runtime SIGTERM` | the same for a Runtime that was stopped |

The reviews have a deadline of 2.5 seconds in the storm, far below the
Gateway's 30 seconds to a first event, so a silent reviewer is a timeout of the
review and never of the transport; the storm counts the Gateway's own timeouts
apart.

Its Runtime has a place for each of its Sessions: a Session that rests keeps
its place until Agent Controller's idle release, and a Session without a
place would wait for longer than the storm runs.

Its machines answer every input they are sent: one for a command that runs
within that command's case, and one that comes after the command ended or was
cancelled as a CLI does, with `stdin_closed` for a write and
`result_unavailable` for a read.

A Session whose every message an interrupt cancelled before any turn began
shows no status event; the storm takes it as at rest when all its messages
are stored as cancelled and nothing is owed.

It logs its trace whether it passes or fails: each step with its target, each
instruction in the order a machine received it, where the Sessions and the
machines stood when a Runtime was lost, and at the end how often each kind of
step happened, what was reached and what the model decided for each Session's
requests, thread by thread, in the order they arrived, with the requests it
limited or cut. A seed that fails is kept: add it as a test of its own beside
the storm.

The storm of mixed computers scripts every request of its model instead, so
it keeps its own model of the Session and judges each call against it: the
machine, the whole policy, the input, who was asked and the result. It always
runs its own three seeds and one more, taken from `TETRAL_CHAOS_SEED` when it
is set and from the clock when it is not; that one is held to every rule of a
call and to no count. Over the own three seeds each cell must be reached by
at least one call whose every check passed, and a cell none reached fails the
run and is named: each kind with `exec_command` plain and escalated (on the
persistent machine with the reviewer's allow and its denial), `edit` with the
developer's allow and denial and `view_image`; a call on a removed computer,
on one the Session never had and on an offline persistent machine; a `wake`
and a `new` machine after one was gone; a call on a computer added with the
Runtime living on and on one added before a cold load; a call after a removal
the living Runtime was told and after one a cold load read; a call after a
compaction; two commands on computers of different kinds that overlap; a call
on another computer while a command kept running; and `write_stdin` to that
command. It logs each seed's steps and a table of what each seed reached,
and a seed that fails prints its steps with the seed to run it again.

On an unexpected `tool.dispatch_fault` the script storm uses `tool.use.event.id`
to print the call's Session, thread, script, related model requests and
available relay observations. Times run from the start of that seed. Compare
the script end acknowledgement with the start of forwarding admission.
Overlapping calls leave the order at the Controller unknown. The stored
result ID, dispatch row count and machine observation give separate evidence
of the outcome. The trace omits call arguments and result bodies.

The storm of scripts tells the model its Sessions with `scripts`, so every
reply is an `execute` or a `wait`, and it judges what it sees against a model
of its own: from the events of a thread it follows each script from its
`execute` (its first call is open), through a result that says it still runs
(it yielded) and a `wait` for its cell, to the result that ends it, and it
finds the script of a call by the step mark the call was given. A reply
without a call ends its turn, and with the turn every script of the thread,
also where the Session goes on at once with a message that waited. When the
storm lets its Sessions come to rest, it interrupts a Session whose main
thread still waits for a script that never ends, which reaches its waiting
children too, and otherwise each waiting child by its `session_thread_id`,
which reaches that child alone. Before it
kills the Runtime or the script host it notes each script that cannot end on
its own in that moment (it holds a call at the machine, its client, its
developer, the remote server or a reviewer, or the result of its call is held
on its way, or it stays for ten minutes), with its state, and after the storm
it holds each of them to the end that state demands. A script a fault or an
interrupt already ended is noted no second time. A lost script whose row was
still open when a later interrupt of its Session was accepted may end as
interrupted, since a loss leaves a script to an accepted interrupt. Whatever ended it, a script
a thread's model was told runs must be told ended, by the result of a `wait`
or by one text, before a later turn of that thread is asked, a main thread's
after a message and a child's after its parent's, and before the model is told
that another script runs as the same cell. Some faults wait until a
script stands as they need it, and closing rounds send messages to the
Sessions that can still bring what a seed lacks. A script in its first part
whose call waits for its client or its developer stands for as long as its
Session rests for that call, whatever its yield time: the result that would
tell the model it runs is held until nothing waits for the client. The
Session whose calls a reviewer judges is told a `sure_every` of two, so
every second review is answered at once, with a denial, an answer that is no
JSON and an allow in turn, and the first Session a `pairs_every` of three, so
every third script of it stays and yields and the next one keeps its first
part open on a call at the machine: a script that has yielded then stands
until the storm ends that call. It runs its own three seeds,
and those of `TETRAL_CHAOS_SEED` beside them; on its own seeds each of these must be
reached by one of them: a script host stopped, a script lost in each of the three states, with a
call at each of the six places, a script an interrupt ended right before a
kill, a script that did not parse and one that threw, a call the client
answered, one the developer allowed and one it denied, a call at a local and
at a remote MCP server, the remote server gone for a while, a review that
allowed, one that denied, one with no verdict and one that got no answer, a
child that ran scripts, a script the end of its turn stopped, a lost
request for the end of a call, a machine given to an ephemeral computer and a
call of a script sent to it, a summary the model was asked for, a history a
summary replaced, a summary that kept what a request had shown, and a script
lost in the Session whose history summaries replace, a summary asked with the
history of the request before it, one asked of a history without its kept
part, one asked of nothing but the prompt, and a background summary on each
side of the request it was asked beside.

One of its Sessions has an ephemeral computer in place of the laptop, a
window of 32,000 tokens and replies that report 15,000 input tokens, and
every second message to it carries a long text: the storm claims the machine
that is asked for and connects it, a summary is asked for beside most of that
Session's requests, and one before the first request of a turn the long text
began. The Session with the remote and the local MCP server has the same
window and replies that report 16,000 input tokens, its ceiling: from its
second request on, each run of it waits for a summary first, the first of
them asked of nothing but the prompt, since all of its short history is
kept, and the later ones of the history without its kept part. The storm
reads both Sessions' histories through their summaries. A request for a
summary that the fake provider received is the last request for a summary of
its thread that a Runtime sent the Gateway before it arrived and that has no
arrival yet, and that request's name tells what it is: a background summary
carries the name of the request it was asked beside, a synchronous one does
not. Each holds, in order, one block for every text, tool call and tool
result of the history the Runtime sent. A background summary holds, block
for block, the history that the request it was asked beside holds at the
provider, whichever of the two arrived first, and the Runtime sent both the
same entries; when no request with those entries reached the provider, the
order of its blocks is all it is held to. A synchronous summary may leave out
only what the checkpoint of the next request keeps as its recent part, block
for block. The storm's own seeds must reach a background summary that arrived
before its request and one that arrived after it. A
request either begins with the blocks of the request before it or with a
checkpoint that names the Session; of a checkpoint it reads the kept part as
the entries the Runtime rendered, one for each line that opens with `[User]: `,
`[Platform notice]: `, `[Assistant]: `, `[Assistant tool call]: `,
`[Tool result]: ` or `[Tool error]: `, and counts the ones a request had
already shown once. A result the kept part holds belongs to the oldest call
that has none.

A request a test means to be refused goes through
`c.callMeantToBeRefused(…)`: the developer client then accepts a body outside
the API file and fails the test if the request is not refused.

A test that needs a call between the Runtime and Agent Controller or the
gateway held, lost or read calls `newRelayedConversation(t)`: the launcher
starts the three other processes, and the test starts the real Runtime behind
two relays (`v.controller`, `v.gateway`). `relay.hold(method, beforeTheCall |
beforeItsAnswer, matches)` keeps the first such call until the test releases or
loses it, and `relay.callsOf(method)` returns each call's request, answers and
status, decoded with `decoded(t, bytes, &message)`.
`relay.callsNaming(text)` lists the calls whose request holds a text.
`relay.holdEvery(method, matches)` keeps every such call, also the ones a
later Runtime sends, until the test releases the hold.

Such a relay ends the Runtime's connections itself and hides what a server does
to them. A test that needs a server to retire a connection, as each does with
one of its greatest age, calls `newConversationThatRetires(t)`, whose peers
pass the HTTP/2 frames on: `retires()` announces the end of the open
connections and returns once the Runtime has taken it in, with no wait for the
clock, and `connectionsOf(method, matches)` tells which connection carried each
call.

A test that needs a call from Agent Controller to the Runtime held calls
`v.reachTheRuntimeThroughARelay()`: a third relay stands before the Runtime,
the Runtime is started again, and the address in its registration is replaced
on the way by that relay's, so Agent Controller reaches the Runtime through
it while the Runtime itself runs.

`v.runtime.signal(…)` and `v.runtime.awaitExit(limit)` end that Runtime and
`v.startRuntime()` starts it again behind the same relays; `v.restartRuntime()`
does both, and `v.killRuntime()` ends it with no chance to stop. `c.deliveryTo(address)` is a client of the Runtime's own service
under Agent Controller's role, for a test that delivers a command late or
twice in Agent Controller's place.

A test that needs a user's machine calls `c.connectMachine(key, name)`: it
registers an instance and connects it with the protocol client of
`enginetest`, which reports each Session it is asked to prepare, close or
apply drives for. `machine.reportDriveSync(session, messageID, outcome)` sends
a drive sync report under the binding the machine was prepared with. The
machine declares the three tools it runs and both controls;
`machine.nextTool(limit)` gives the next tool instruction it was sent, with
its payload, `machine.ends(instruction, exitCode, stdout, stderr)` reports a
command that ended as the real CLI does, and `machine.wasSentNoOtherTool()`
fails when a further instruction arrived. A command that outlives its call
is played step by step against its behaviour case: `machine.plays(caseName,
instruction)` starts the case with the `tool.execute` the machine was sent,
`command.keepsRunning(stdout)` sends its running report,
`command.answers(control, status, stdout, more, fault)` takes a `tool.stdin`
and sends its reply, and `command.ends(seq, exitCode, stdout)` sends its
terminal report and ends the case, and `command.isCancelled(control, seq)`
takes a `tool.cancel`, sends its reply and the cancelled command's terminal
report. `c.awaitAtTheGates(running, waiting)` waits until the Runtime's gates
hold that many running and waiting calls. `machine.nextTools(count, limit)` gives the
instructions of calls that run side by side, and `theOne` picks one of them
by what it is. `c.awaitNoThreadInMemory()` waits until the Runtime's
`runtime_active_threads` is zero and `c.contextLoads()` counts the loads that
Agent Controller served, so a test proves that a turn began with a thread
loaded again. `c.createAgentWithTools(key, name,
policy)` makes an agent with the built-in tools under one permission policy,
and `c.createSessionOn(key, agent, computers…)` a Session on those computers.
`c.toolUses(key, session)` lists the Session's tool calls in order,
`c.answerCall(key, session, toolUse, result, denyMessage)` sends the
developer's answer to a call that waits, and `c.callsThatWait(key, session)`
gives the calls the Session's last idle state waits for. `toolset(policy,
tools)` builds the built-in toolset with one policy and the settings of single
tools, and `c.createAgentWithToolset(key, name, toolset)` an agent with it.
`c.allow(key, session, toolUse)` allows a call, `c.callRows(session,
toolUses)` reads each call's stored state, decision and whether it has a
result, `machine.isSent(instruction, toolUse, input)` holds an instruction to
the call, the input and the sandbox of a persistent machine's working
directory,
and `machine.edits(instruction)` reports an edit as the real CLI does.
`machine.withholdsPreparation()` keeps the machine's reports of prepared
Sessions back until `machine.prepares()`, `machine.disconnects()` ends its
connection at once, and `c.callState(session, toolUse)` reads one call's
stored rows in one line: the call, its machine row, its instructions and its
command. `machine.resumesItsStream()` closes the machine's stream and opens it
again as the same connection.

A test that needs an ephemeral computer's machine plays the Computer
Controller through the public API: `c.awaitInstanceRequest(key)` gives the one
request that waits, `c.claim(key, request, worker)` claims it and returns the
instance's bootstrap, `c.connectMachineAs(name, instance, credential,
connectionKey)` connects a machine under it, `c.endInstanceRequest(key,
request, "fail")` ends a claimed request, and `machine.losesItsLease()` closes
the machine's stream, moves the stored end of its connection's lease into the
past and waits until Agent Controller's upkeep has ended the connection; a
test that calls it starts its processes with `upkeepRunsEverySecond`.

`c.connectMachineThatRuns(key, name, tools…)` connects a machine whose CLI
provides only the named tools. `machine.failsPreparations(code, message)`
makes the machine report each preparation as failed, and
`machine.failedPreparations()` counts those reports;
`machine.cannotIsolate(instruction, message)` rejects a command as the CLI
does when it cannot provide its isolation. `machine.views(instruction, image,
driveSync)` reports the image a `view_image` read, and `picture(t, shade)`
makes one. `c.follow(key, session)` opens the Session's event stream, which
gives the events after it was opened, and `followed.await(kind, count)` waits
for that many events of a kind.

`machine.closedSessions()` lists the Sessions the machine was told to close.
A `sharedMachine` keeps every tool instruction a machine was sent:
`shared.next(count)` takes the next ones, `shared.theOneOf(sent, session,
kind)` picks one Session's, and `shared.sentTo(session)` lists what went to a
Session and marks an instruction that went under another Session's
preparation. `c.attachmentOf(session)` reads a Session's stored attachment,
and an `attachmentSwap` given to `relay.rewrite` hands the Gateway a model
request that names another attachment in its place.

The paths no test drives yet, and the check that would prove each, are listed
in [Agent Controller's README](../services/agent-controller/README.md#paths-not-yet-proven).

## A test that reads every command sent to the Runtime

A test that needs every command Agent Controller sends, byte for byte, puts a
relay in front of the real Runtime (`toRuntime := v.reachTheRuntimeThroughARelay()`)
and gives the relay a door (`toRuntime.passesWhenOpened("AcceptInput", door)`):
the door is asked for each command and the command waits at it until the
channel it returned is closed, so a command sent again after Agent
Controller's own time limit waits at the same door. The test reads the
command where it waits, opens the door, reads the loads and pages the Runtime
then asks Agent Controller for from `v.controller`, and waits until the turn
that takes the message rests idle before it opens the next. All four
processes are the real ones.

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

## A loss of the Runtime held at each write

`engine_chain_rpc_census_test.go` counts every method of
`AgentControllerService` once. Twelve only read. Three are writes of the
Gateway (an MCP result's claim, commit and release), stopped in the call of a
remote MCP tool by `engine_chain_gateway_losses_test.go`, whose Gateway
reaches Agent Controller through a relay of its own. Each of the Runtime's 32
writes is stopped in one place: thirteen in the storm of messages and the
rest in the tests of `engine_chain_held_losses_test.go`, one test for each
place.

In each place `targetedLosses` arms four losses for each of its writes: the
call held before it reaches Agent Controller, or after its write and before
its answer, under SIGTERM or under SIGKILL. The relay `v.controller` holds
the next call of the method for the test's Session at the armed point, and
the loss is judged before the Runtime is signalled:

| Held | Struck when | Let go when |
| --- | --- | --- |
| before the call | Agent Controller has not seen the call | the call ended |
| after the write, before its answer | its answer is not one that writes nothing (`stale`, `duplicate`, `conflict`, `barrier_stale`, `exists`, `summary_exists`), and the Session's rows (for the Runtime's own process, the process tables) differ from those read before the call went on; for an MCP result, its claim moved instead | the call ended, its answer writes nothing or the rows are unchanged |

Two seeds of the message storm first send a message to a fresh thread for
`StoreThreadPrompt`, then ask a lead in a different Session to spawn a child
for `CreateSubagentThread`. The second message goes out after the restart so
a draining Runtime cannot consume the spawn request. One seed targets SIGKILL
and the other SIGTERM after each write, before its reply. A loss reached by
another seed counts once.

If `AdmitChildInterrupt` is still missing when the storm settles, the next
follow-up message targets a lead with an open child. If that lead has none,
it first spawns one. Each follow-up arms the remaining holds before sending
the message. The shuffled workload, follow-up limits and all 52 checks still
apply.

A call held before it that Agent Controller saw, or one made under another
binding than the Session held when it went on, fails the test. So does an MCP
claim that is not, before the call, where its write starts, or, held after
the write, where its answer says it went: none, then in flight under the
call's claim; that claim, then `stored` holding the result answered; that
claim, then none. So does a `ReleaseRuntimeBinding` or a main thread's
`CommitRuntimeTermination` whose answer finds the Session still bound as the
call named. A write that moves a row it does not create is held to that move:
its row is read by the call's IDs before the call goes on and again at its
answer, and when the row stood where the write starts, an answer that says it
wrote must find it where it says it went, or the hold is let go and the test
fails naming both states. These are a lost script `running`, then `lost` or
`ended` by its cause; a summary voided, or swapped at the message answered; a
reviewer's thread closed for the Runtime; a closed child `idle` when its
answer says it was resumed; a cancelled machine call `pending`, then
`terminal_unconsumed`; a call's result linked to an event stored
(`SettleToolResult`, `SettleMachineCallResult`, `CloseOutApprovalReviewerCall`,
`SettleSubAgentCall`); an input committed (`CommitInputs`,
`CommitTaskNotificationResult`); a model request ended; a thread out of the
run `FinishIdle` named; a prompt one past the version a notice expected; and
the thread of a `CommitRuntimeTermination` failed, of a main thread in a
terminated Session. The census test fails when a key such a row is read by is
not in the method's request. What the answers of the other writes say they
wrote are rows they insert, which hold the call's IDs, so that one that wrote
nothing leaves no such row and is let go; the Runtime stores a thread's prompt
only when none is stored, so `StoreThreadPrompt` is one of them.
`ReportRuntimeProcess` is held to no row of its own: its answer names the
process current only as its row reads in the same transaction, the database
refuses a current process still `starting`, and the Runtime refuses to start
on an answer that is not current. A call let go
is answered and the next call is held. A struck call is lost
with its Runtime, and a new Runtime is started. A held-loss test then waits
until the Session rests `end_turn` with no model request, call, input or
script left open, and has its next message answered; at the end of a Session
the Session instead ends once and refuses the next message. A loss that never
comes about fails its test, naming the calls of its method the relay saw and
the holds it let go.

`SettleSubAgentCall` and `LoadContext` write only when a thread is loaded
again inside the Runtime. Their tests lose eight calls in a row to
`MarkChildThreadActive` or `SettleLostScript`, the Runtime's tries of that
call, so that the thread is loaded again.

## The fixture

`engine_chain_fixture_test.go` holds it; `engine_chain_runtime_loss_test.go`
and `engine_chain_runtime_placement_test.go` add the helpers for Runtimes and
rows.

| What a test does | With |
| --- | --- |
| a system of its own: home, database, ports | `c := newEngineChain(t)`; it is stopped when the test ends |
| the launcher's commands | `c.init()`, `c.start()`, `c.stop()`, `c.run("provider-key", "add", …)` |
| a workspace and its API key | `key := c.createWorkspace("name")` |
| a call on the public address | `c.call(method, path, apiKey(key), body)` returns the status, the headers and the body; `c.createAgent`, `c.createSession`, `c.sendMessage` are the common ones. Each request and answer is held to the OpenAPI file by the Developer client the fixture starts with (`c.developer`) |
| wait for a state | `c.eventually("what is awaited", limit, func() (bool, string) {…})`; the string is what the failure prints |
| read the rows | `c.admin`, a connection that sees every workspace (`c.admin.QueryRow(…)`); `c.inputs(session)`, `c.binding(session)`, `c.rowsOf(session)` |
| read a process's records | `c.logRecords("agent-controller")`, one map for each JSON line of `logs/<name>.log` |
| end a process and start the next in its place | `c.replaces("gateway", syscall.SIGTERM)` ends it and the processes it started, starts the next with `tetral-server exec`, waits until it is ready and, but for the script host, requires its start record in its log; it returns the new PID |
| kill or find a process | `c.kill("runtime-1")` returns once every thread of the process has ended, so its ports can be listened on again; `c.pid("entry")`. A process whose first thread has ended can still have others that hold its ports for a moment: wait on `anyThreadRuns(pid)` before a process is started on the ports of one the test killed |
| more Runtimes, or none | `c.writeRuntime(id, grpcOffset, httpOffset, capacity)` before `start`; `c.removeRuntime("runtime-1")`; `c.startRuntime(…)` starts one by hand so that the test owns its process |
| call `runtimeapi` as a Runtime would | `c.runtimeAPIAs("runtime-1")` with `c.scopeOf(session, binding)` |
| run beside other tests | Call `besideOtherTests(t)` once per stack, including each storm seed. After the serial tests, up to two stacks run per core, with a budget of 50 PostgreSQL connections per stack and a minimum of one stack. CI also caps each shard at two stacks with `-max-engine-stacks=2`. A test whose two writes are sent at the same time asserts no order between them. |
| a setting of a process | `c.env = append(c.env, "NAME=value")` before `c.start()`, for the settings the launcher passes on ([its README](../internal/launcher/README.md#commands)) |
| an Agent Controller of the test's own, beside the first or after it ended | `c.startController(grpcOffset, httpOffset, settings…)` returns its PID |
| the commands a Runtime served, in order | `c.awaitServed("runtime-1", want)` waits until the log holds as many and compares them all; `c.runtimeCalls("runtime-1")` reads them once. Both need `TETRAL_LOG_LEVEL=debug` |

When a launcher command fails, the failure prints the command's output and the
last lines of each process's log. When a test fails, it prints the last
warnings and errors each process recorded. When a test ends, a record that a
process wrote and its table does not declare (`diagnostic.invalid_event`)
fails it, and so does a life of a process whose log is missing or holds no
record of its PID, and an `ERROR` record in the log of any life of any of its
processes that the test does not expect. The lives are the ones the test
started and the ones each launcher command printed as `NAME started as process
PID`, a start that failed included; a life that a failed start stopped before
it printed `NAME ready` may have been stopped before it wrote anything, so its
log must be there but need hold no record. A test names the errors it causes on
purpose with `c.expectsErrors(event, …)`. A failure of the model backend
(`provider_request_streamed_failed`) is always expected: the fake provider
returns one only when a test asks for it, and a request that met no
expectation fails its test. `c.expectsTheServerAway(server)` expects the
Gateway life of that moment to fail its discovery of that server as
unreachable (`mcp.failure.kind` `server_unavailable`), until `.end()`. A test
that kills or signals a process (`c.kill`, `c.signal`, `c.replaces`, a
Runtime's `signal`), or starts a Runtime under the id of one that is still
current (`c.startRuntime`), or `c.loses(process)` for a process it replaces
otherwise, expects what a lost peer leaves. A release refused or left
incomplete, a write of a Runtime refused, a report that failed and a script
whose session ended are expected of the life it lost for as long as that life
runs, with an end with a failure and a drain that ran out; the life started in
its place gets none of them. Of the other lives that were started before the
loss, only what that loss causes is expected, each from the service that
writes it and for its cause, until the loss settles. After a loss of a
Runtime, Agent Controller refuses a write as stale (`rejection.kind`
`authorization` or `lineage`, `rpc.grpc.status_name` `FailedPrecondition`, a
message that says `is stale`) and refuses a release (`grpc.code`
`FailedPrecondition`) whose `runtime.process.id` is the one the lost life
announced in its `runtime_process_accepting`. After a loss of Agent
Controller, a Runtime's report fails on an Agent Controller call that ended
`Unavailable`, `Unknown` or `DeadlineExceeded`, and its command ends on one
that ended `Unavailable`. A loss of the Gateway or of the entry expects
nothing of the other lives. The loss settles one default Runtime process
freshness (10 s, the time within which Agent Controller retires a Runtime the
loss left behind) after the test sees a life started after the loss serve, or
after the loss if none does. A Runtime paused by `c.signal(name, SIGSTOP)` is
lost from the pause and does not settle while it is paused; its `SIGCONT` ends
what the pause expects one freshness later. A life serves once a start printed
it `ready`, or once `c.replaces`, a Runtime's `awaitReady`, `c.startController`
or `c.startScriptHost` returns. A thread
learns that its session on the script host ended only when it next acts, so
after a loss of the script host a script whose session ended is expected of
each life started before the loss for as long as that life runs; a cut of the
link to the script host (`c.cutsTheScriptHostLinkOf(process)`) expects it of
the life of that process at the cut alone, until the test's `.end()`. A later
failure of such a life that the test causes on purpose, such as a refusal of a
call it held past that time, is named with `c.expectsErrors` and its `.end()`.
Agent Controller refuses a run's start of a model request while an interrupt
of its thread is delivered and not committed, answers it `refused_by_interrupt`
and records the refusal as an error; a test whose interrupts reach runs at no
fixed point, as the storms' do, names that refusal once per interrupt it sends,
from the send on, with `c.expectsAStartToCrossTheInterruptOf(session, thread)`:
of that Session, and of that child alone when the interrupt is a child's.
Between its steps the test calls `c.followsTheInterruptCrossings()`, which
names the same refusal of the child of each interrupt or close a model asked
for, from the time that call's interrupt row was stored, and ends what each
Session names once that Session holds no interrupt row that is neither
committed nor cancelled.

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
   leave is there, then compare the whole sequence. A script's call runs
   while the reply that brought it still arrives, so the events the script
   leaves and that reply's `span.model_request_end` are stored in either
   order. The script chains compare a Session's events with
   `sameButForALaterEndOfARequest`: a request's end may stand later than
   written, before the next request starts or the Session rests, and nothing
   else may differ. A chain that needs one order holds the reply open
   (`PauseAfterToolCalls`) until the event it waits for is stored.
5. **When the path was in the table of unproven paths**, remove its line from
   `services/agent-controller/delivery/paths-not-yet-proven.json` in the same
   change; `static/delivery_paths_not_yet_proven_test.go` fails until the
   table and the Runtime agree.

6. **Its contract, when the name is not enough.** Add an entry to
   `scripts/journeys.json` with what the name leaves out, and as `symptoms` the
   log lines and errors that should lead to it. `make test-scripts` fails when
   an entry names a test that is gone.

Before a pull request, run all new and changed tests together with
`scripts/chain.py run`. A parent and its subtests that each take an Engine
stack pass alone on a large machine and wait for each other forever in a CI
shard.

No unit test is asked for beside it. A rule that a whole-system test cannot
reach (a rule of the repository's layout, a table that must match a list) goes
to `static/`.
