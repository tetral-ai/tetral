# Runtime core

`tetral-runtime-core` holds the Runtime's types and the traits of its ports.
It does no I/O and names no wire format: it depends on neither `prost` nor
`crates/protocol`. The ports are implemented in `crates/ports`, which alone
turns the protocols' messages into the types of this crate, and the kernel's
primitives come from `crates/kernel`.

## Ports

Each port states what the Runtime asks for in the types of this crate. None
names a gRPC method, a proto message or a field of one.

| Trait | Operations | Error |
| --- | --- | --- |
| `ContextPort` | `load_session`, `load_thread`, `commit_input`, `commit_task_notification`, `commit_interrupt`, `read_developer_messages`, `store_prompt`, `append_notice`, `read_drive_settings` | `RuntimeFailure` |
| `TurnPort` | `start_run`, `start_request`, `write_block`, `end_request`, `finish_idle`, `write_tool_result`, `terminate` | `TurnWriteError` |
| `ModelPort` | `request`, which answers a `ModelStream` whose `next` gives one `ModelEvent` at a time | `ModelFailure` |
| `MachineToolPort` | `admit`, `control`, `await_call`, `settle`, `cancel` | `RuntimeFailure` |
| `SubAgentPort` | `children`, `create`, `mail`, `latest_mail_of`, `admit_command`, `await_command`, `resume`, `settle_sub_agent_call` | `RuntimeFailure` |
| `ReviewerPort` | `review`, given a `ReviewInput` and the mark that ends it, answers what it staged and what it still holds; `record` writes a staged review's record on the reviewer thread; `clean` settles what the review left, given the word of what was recorded | `review`: none, a review that cannot be staged says why (`CustodyLost`, `Unwritable`, `Cut`); `record`: `TurnWriteError` |
| `ReviewPort` | `ensure_trunk`, `ensure_sidecar`, `admit_review`, `open_review`, `write_record`, `close_out_call`, `close_reviewer` | `RuntimeFailure`; `write_record` answers as a turn write |
| `ReviewPolicyPort` | `read`, at the start of a review of a Session without `reviewer_instructions`: the operator's review policy, or the word that the built-in text stands | none: an operator's text that cannot be used answers as the built-in one |
| `ProcessPort` | `register`, `report`, `check_bindings`, `release_binding` | `RuntimeFailure` |
| `TokenPort` | `outbound_token`, `runtime_id`, `role_of` | none: `role_of` answers the role a token verifies with, or none |

`load_session` reads a Session's facts and hands the rest of the same answer
on as the load of the thread that asked: when the Session is installed the
assembly of that thread starts at once with it as `first` and asks Agent
Controller nothing, so the first delivery to a Session costs one load. The
answer lives only inside that one assembly, which drops it when it ends or is
cancelled; the Session keeps none of it, and every other thread, and a later
assembly of the same thread, asks for its own load. A thread is loaded as a
`ThreadSnapshot`: its facts, its requests, its
history, its stored prompt, its inputs, its open tool calls and the commands
it left running.

The history is a `Context`, a trait the thread reaches through two calls:
`view` gives the entries a request reads, each a shared `Arc<ContextEntry>`
that is never changed, and `place` puts in an entry whose write Agent
Controller has answered, at its sequence. The turn names no implementation.
The port that loads a thread chooses it, and `MemoryContext`, the entries in
one vector ordered by sequence, is the one in use.

The assembly only reads. It hands the snapshot to the Session, and the
Session starts the thread: with the configuration and the machine table it
holds at that moment, and with every notice it accepted for that thread while
the read was open added to the snapshot's inputs. A thread therefore takes
its first step with all that reached its Session during its load, and an
assembly that is no longer the one its slot waits for starts nothing.

A thread that a delivery loaded takes its first turn after an input, an
interrupt or a recovery has reached it (`FirstTurn::AfterItsDelivery`), so an
interrupt that loads a thread closes the stored run and its open request
itself, and the thread does not first end that request as lost and count a
retry. A thread that its Session loads again by itself, after a write whose
outcome stayed unknown, takes its turn at once (`FirstTurn::Unheld`). A
thread that waits for its delivery and holds only rows no delivery has handed
to it leaves memory at its idle time like any thread with nothing pending;
the delivery, when it comes, loads it again.

A write of `TurnPort` runs as an attempt of a durable write on the Spawner it
takes as its owner, so that a stop does not cut the attempt. It answers
`Committed`, `Duplicate`, `BarrierStale` or `Stale`. A commit of an input and
of an interrupt answers `BarrierStale` as an answer of its own, and a
committed interrupt answers its `InterruptReceipt`: the inputs it cancelled,
the entries it committed, and whether its commit closed the thread
(`InterruptedThread`).

A `ModelRequest` borrows the thread's frozen prompt and its history as shared
entries, and carries no credential: the port's implementation asks for what it
sends with. A `ModelFailure` names where it came from and one of three
classes. `Retryable` is a provider failure that says so, a Gateway that could
not be reached, and a stream that ended before its last event. `Terminates`
is a provider failure that no retry mends and whose code starts with
`provider_`, except `provider_key_unavailable`, `provider_rate_limited`,
`provider_timeout`, `provider_stream_error`, `provider_unavailable` and
`provider_cancelled`. Every other failure is `EndsTurn`.

## Thread level

A thread in memory is one task (`thread/task.rs`) that owns its
`ThreadSnapshot` and takes its messages from one queue. While it has a
delivered input, an open run or a held interrupt it runs a turn
(`thread/turn.rs`), one `async fn` from the run's start to its idle. A thread
that rests for its client (`requires_action`) starts its next run only for an
answer about a call, the end of a command or an interrupt: a message, a mail
or a rejection it holds waits for the model request that run makes
([Inputs that join an open run](#inputs-that-join-an-open-run)). A wait
for a durable write serves the queue and is cut by nothing; the wait for the
model and the wait before a retry also end when an interrupt is delivered or
the stop signal fires. A delivered message cuts neither.

An input and an interrupt each carry their row's place in the mailbox, the
`accept_order` of Agent Controller's inbox, and the thread decides at receipt
by that one order (`thread/inputs.rs`):

| Delivered | Answer |
| --- | --- |
| an input the thread has committed, or holds as delivered | `Duplicate` |
| an input it holds with other content | `IdentityConflict` |
| a message, a rejection or a client's answer not yet delivered to it whose place is before an interrupt the thread accepted | `BehindInterrupt`: `SESSION_INTERRUPT_BARRIER_STALE`, not retryable, at every later delivery of this residency too |
| any other input | `Accepted`; one placed after a held interrupt waits in the queue and is taken after that interrupt's closing |
| an interrupt the thread holds | `Duplicate`; the later delivery's call replaces the held one's |
| an interrupt whose receipt the thread has applied, or one placed before such an interrupt | `Duplicate`, and nothing more happens |
| any other interrupt | `Accepted`; the thread holds it until its closing |

A loaded row of an interrupt is no input. One that Agent Controller had sent
(`delivering` or `accepted`) sets the same order for the inputs of its thread,
so a thread loaded between an interrupt's acceptance and its closing refuses
the same late inputs. Mail from another thread, a task notification, a
machine message and a drive report are left where they are by an interrupt
and are never refused for one. Mail is held as its stored content, the same
from a load and from a delivery, so the mail a load took is a `Duplicate` at
its next delivery and another content under its ID an `IdentityConflict`.

A recovery is delivered like an input and carries its identity into the load
of a thread that is not in memory. The thread answers a recovery ID it has
not seen `Accepted` and the same one again `Duplicate`. Nothing else is
needed to recover: a turn always goes on from what is stored. A model
request left open is ended as failed by a lost Runtime, which counts one try
and is asked again while the budget lasts; while an interrupt of the thread is
delivered and not committed, the request is instead left to that interrupt,
whose delivery the turn waits for, as after Agent Controller refused a
closeout whose call a later delivery of the interrupt had replaced; a stored
wait before a retry is
waited; an owed error or an interrupted run is only closed; and a run that
holds nothing the model has not seen is only closed with `idle`. A run asks
the model when it took an input it has not committed yet, when an input waits
to join it, when its latest request failed and is owed its retry, or when the
history holds, after what the latest ended request read, a tool result, the
`internal error` that stands for a rejected input of the run, or an entry
other than a developer's answer to a call.

A thread asked to yield rests at the end of its step. A wait before a retry
and the wait for the delivery of an interrupt that refused a write end at
once; a model reply in flight, a write that is out and the closing of a run
are finished first. A yielded thread takes no turn again: it starts no run,
no model request and no retry, and what was queued behind the step stays
queued. A thread that is asked to yield while the cleanup of one of its
reviews is out rests only once that cleanup has ended. The registry hands
its Sessions over with it (`hand_over`): from
then on no Session is loaded, each Session is asked to yield its threads
(a thread still loading is dropped and none is loaded after), then its
binding is released under an operation ID made of the binding and its
generation, and a released Session leaves the registry. A release that fails
leaves its Session and is recorded as `runtime_binding_handoff_incomplete`;
the answer (`HandedOver`) names the handoffs that committed and the Sessions
that were kept.

A held interrupt closes the turn: an open model request is ended as
interrupted with the interrupt's identity, otherwise the interrupt is
committed alone. Its receipt is applied once: the inputs it names as
cancelled leave the queue and are not held as committed, so one of them
delivered again is refused as behind the interrupt by the thread that applied
the receipt as by a thread loaded later; the entries it committed for the inputs the run
had taken are placed in the history, the entry that says a reply was cut is
placed after the stored part of that reply, and a part of a reply that was
not stored is dropped. An open run is then closed with `end_turn`. With no
open run, the turn rests `end_turn` as Agent Controller's commit leaves it:
an error the turn owed and its tries are dropped, so a turn that a lost
Runtime left out of retries and waiting on a call does not fail the next
message.

A receipt that says its commit closed the thread, as the commit of a
`close_agent` does for a sub-agent, is applied the same way and then ends the
thread's stay: the thread writes no `FinishIdle`, is not loaded again for a
call the receipt left open, and leaves memory (`ThreadExit::Closed`).

An interrupt belongs to the run it was accepted in. A load names the order of
the thread's latest committed interrupt (`settled_interrupt_order`), and the
loaded thread holds it as already applied: that interrupt, or an earlier one,
delivered again is a `duplicate` that reaches no run, and an input placed
before it is refused as behind the interrupt.

A turn starts its run and stores the prompt once per thread
(`thread/prompt_build.rs`): the platform text, the agent's `system`, the
bound drives with the settings read through `read_drive_settings`, and the
computers. For a Session with no computer the computers part says `none` and
that a tool that runs on a computer is refused until the platform tells of an
added one; the tools offered are the same, since a thread's tool list only
ever loses tools. With the prompt it stores the announced state: the configuration
generation, the drives, the computers and the built-in tools the model has
been told. Before each
model request the turn appends what the thread still owes the model
(`thread/notices.rs`), one notice at a time under the prompt version it
expects: first what changed between the stored announced state and the state
at load (computers removed, computers added, tools, drives, under
`notice:catchup:<prompt version>:<kind>`), then each queued notice under
`input:<runtime input>`, then a change of the enabled tools under
`notice:<generation>:tools` and of the installed drives under
`notice:<generation>:drives`. The tools are read from the config in force
when the notice is written, after a load as on a config change: tools that
left are named once (`Your tools changed. Built-in tools removed: <names>; do
not call them.`), and a tool that came back writes no entry and only replaces
the announced state. A committed append places its entry, advances
the version and replaces the announced state; `duplicate` or `conflict` means
the store is ahead of the thread, which leaves memory and is loaded again.
Then the turn commits, in order, the inputs its run took at its start and
the ones that join it
([Inputs that join an open run](#inputs-that-join-an-open-run)), and
places the entries that the commit answers, so a notice stands ahead of the
input that started the run. An interrupt that arrives between two commits
stops at the next one. A run that closes while
an input it took is still uncommitted in memory, as a turn that failed before
its commit does, has had that input committed by Agent Controller's closing
write; the thread leaves memory and is loaded again, so the next run is
named after its own first input and reads the history that is stored. Drive settings that cannot be read, or an answer that lacks an asked
drive, fail the model request as `runtime_persistence_error` without a call to
the Gateway; the request is retried within the provider retry budget. The
turn then starts a model request. A task of its own reads the stream to its
end (`thread/reply_reader.rs`) and hands each block on, in the order it
arrived, to the thread's task, which stores them one at a time
(`thread/reply.rs`): a thinking block's start, a text block and a tool call
are written in the order the model said them; a reasoning block is written
with the text or the tool call that follows it, and one that nothing follows
with the request's end. A write that is out, the settlement of a call and a
review hold back the storing and never the reading. The thread's stream
limit bounds the asking and the reading up to the stream's last event or
its failure, and nothing after them; a stream that passes it is dropped and
counts as a stream that ended early.

The reader never waits for the storing. The Gateway gives each text, each
thought and each tool call of a request one identity and fails the request
as `provider_stream_limit_exceeded` when it would name more than 4096
(`maxIdentities`, `services/gateway/packages/provider-gateway/src/providers/resource-policy.ts`).
`BLOCKS_OF_A_REPLY` (`ports/model_port.rs`) is that number, and
`crates/testkit/tests/crate_graph.rs` holds the two equal. The reader's
queue has room for that many blocks and for the stream's end, so the end or
the failure of every stream the Gateway may send is read while a write, a
settlement or a review holds back the storing. A stream with one block or
one thought more is none the Gateway may send: the reader reads no further
and ends the request as the Gateway would have, with
`provider_stream_limit_exceeded`, which ends the thread. The blocks that
wait are the reply's own text, which the thread's history keeps once they
are stored; the queue holds no copy.

| The reply meets | What is stored |
| --- | --- |
| its last event, or a failure that does not end the thread | every block that was read, and then the one end of the request; a failed reply keeps no reasoning that nothing followed |
| a failure that ends the thread, or one block or thought more than a request may hold | the block whose write is out, and no block after it; a review that is awaited is ended at once |
| an interrupt | the block whose write is out as Agent Controller answers it, and no block after it; a review that is awaited is ended |
| a thread that leaves memory, by a lost custody, a load that is owed or a stop | nothing more; a review that is awaited is ended, and the thread is not terminated for it |

Each write's identity is derived from what is stored, so a turn that runs
again after a reload names the same writes: `run:<first input>` for a run,
`mreq_<run>_<last sequence>_<attempt>` for a model request,
with `_s<step>` after it when an earlier request of the run already ended
under that sequence and stored nothing the next one could be named after, and
`<request>:start`, `<request>:block:<event>`, `<request>:end` and
`terminate:<request, run or thread>` for the writes under them.

| A request ends | The turn |
| --- | --- |
| with its last event | ends the request as completed; a reply that named no tool goes idle `end_turn`, or asks the model again in the same run when an input waits to join it, and one that named a tool goes on as [Tool calls](#tool-calls) says |
| `Retryable`, attempts left | ends the request with a retry, waits the time that the answer gives, and asks again with the next attempt; the wait is the provider's retry-after, or 1 s doubled per earlier attempt up to 64 s, and never more than 120 s |
| `Retryable`, no attempt left | ends the request as failed with one error and goes idle `retries_exhausted` |
| `EndsTurn` | ends the request as failed with one error after the one attempt and goes idle `end_turn`; the next input runs its own turn |
| `Terminates` | commits one termination of the thread and leaves memory |

The error that a developer reads carries the provider's message for a provider
failure and `internal error` for every other.

| A write is answered | The thread |
| --- | --- |
| committed or duplicate | applies the fact and goes on |
| as of a stale binding, or of an input the database voided | makes no further call and leaves memory |
| refused by the thread's interrupt | writes nothing more, waits for that interrupt's delivery and closes the run with it |
| with an outcome that stays unknown | leaves memory and is loaded again from what is stored |
| with a refusal | commits one termination that names an input commit that was exhausted, or an invalid sequence for every other write, and leaves memory; a termination that cannot be stored is not tried again |

### Inputs that join an open run

A user's message, a mail and a rejection that reach a thread while its run is
open are read by that run. They are held as delivered until the run is about to
make its next model request, are then committed in the order of the mailbox,
after the results and notices the request brings, and the request holds them. A
reply that is on its way is never cut for one, and a retry keeps its wait and
its count of tries. A reviewer's thread takes none.

| An input is delivered | It is read |
| --- | --- |
| before the turn decides what its next request commits | by that request |
| later, or while a request is open | by the request after it, in the same run |
| when it is a mail to a sub-agent, after the reply in text alone that ends the run was asked for | by the next run, so the parent is sent the answer of each run |
| while a message or a mail that the run committed has not been read by a completed request | by the request after the one that reads it, so a request that is asked again holds what it held before |
| after the run asked Agent Controller to store its idle | by the next run |
| while calls of the run wait for the client | by the request that follows their results. The run rests `requires_action` without it, no run is started for it, and it stays accepted, also on a Runtime that loads the thread |
| in a run that an interrupt closes | by no run when it is a message or a rejection, which the interrupt cancels, and by the next run when it is a mail |

An entry of a user's message or a mail, and the end of a script that the
Runtime watched, is read by the model before any summary takes its place. While one that the open run committed stands after what the
latest completed request read, the thread neither waits for a summary, nor
swaps one in, nor starts one beside the request: it sends the request as it is.
Only a provider that rejects the request as too long makes the thread summarize
it. Before the commit the estimate of the request counts what is about to join,
a rejection as the text `internal error`, so inputs that would reach the
ceiling wait until the conversation before them is summarized.

A synchronous summary counts the inputs its run took at its start and no other.
A turn that such a summary ends closes with those, and an input that waited
beside it starts the next run.

A user's message also ends what the run only observes, when the thread is not
waiting for its client: a `wait_agent` returns
([Sub-agent calls](#sub-agent-calls)), and each `execute` or `wait` in flight
is asked once to yield (`YieldObservation`,
[Scripts](../../README.md#scripts)). The child and the script go on, and after
a reply in text alone the run stays open to watch the script. A `wait_agent`
that a script calls returns for a message only while an `execute` or a `wait` of
the model observes the script, and once for each of those
(`ObservationEpoch`): a script that calls it again then waits for the child,
and does not turn while the message waits to be read. A mail and
a rejection end neither, and nothing is ended while the run is closed, an
interrupt is held, or a call of the thread or of one of its scripts waits for
the client. A call counts as waiting from before its declaration is
written (`ClientDeclaration`), so no message slips in while that write is out.
The thread tells its waits through one mark (`session/user_steer.rs`): a wait
that begins while a message waits is told at once, and one that begins after
the message was committed is not.

## Tool calls

The tools that act on a computer are `exec_command`, `write_stdin`, `edit` and
`view_image`, and the tools about sub-agents are the seven of
[Sub-agent calls](#sub-agent-calls) (`tools/catalog.rs`). Their names,
descriptions and input properties are read from `assets/tool-definitions.json`,
and which models take an image from the Gateway's `model-media.json`; both
files are compiled in. A model request offers the tools that the config of the
thread's agent enables.

A tool call that a reply names is judged once, when the turn declares it
(`tools/permission.rs`), and the tool-use event stores the judgement. No later
config and no load judges a declared call again.

| The call | Judgement |
| --- | --- |
| names no built-in tool, or one the config disables | denied: `tool not available` |
| names no computer, or one that is not in the machine table (`write_stdin` names none) | denied |
| is a `view_image` under a model that takes no image | denied |
| holds an input that does not fit the tool's properties | denied: `Invalid input for <tool>: <the first misfit>` |
| is a `spawn_agent` whose `prompt`, or a `send_message` whose `message`, is white space only | denied: `Invalid input for <tool>: <prompt or message> must not be empty.` |
| is a `write_stdin` whose `session_id` is no running command of the thread | denied: `Unknown process id <id>` |
| stays within its sandbox, or runs on a computer whose commands run unsandboxed (an ephemeral sandbox or a persistent container), whatever its `sandbox_permissions` | `always_allow` and `auto` run it; `always_ask` waits for the developer's answer |
| asks to leave its sandbox (`sandbox_permissions: "require_escalated"`) on a persistent machine under `always_allow` | denied |
| asks the same under `always_ask` | waits for the developer's answer |
| asks the same under `auto` | is reviewed through `ReviewerPort`, and runs or is denied with the review's message |

A call is judged under the config that its model request was sent with, and
with the machine table and the running commands the thread holds when the
call is declared.

A thread asks for one review at a time (`thread/reviews.rs`), for the first
call of the reply that is not declared yet, and declares nothing after that
call until the review has answered. The review starts when no call of the
thread stands at the gate and every denied call has its result, so its
history holds each of them; calls that need no review and follow a reviewed
call are declared and started beside it. A configuration change the thread
takes while it waits may remove the call's computer: the call is then judged
again, gets `Unknown computer_id <id>: it is not one of this session's
computers.` and is not reviewed. Each review takes a new token of
its thread. A call that starts while a review is awaited, as an `edit` the
developer allows does, ends that review: its answer decides nothing whenever
it comes, and the call is reviewed again, with a new token, after the
started call has its result. A review that was ended writes nothing. While
the thread waits for Agent Controller's answer to a write, a review that is
to be ended goes on until that answer.

A review runs as a task of the reviewed thread's Scope and stages its answer:
it writes no record and changes nothing of the thread. The thread alone
admits a staged answer (`reviewed` in `thread/reply.rs`), in four steps:

1. It checks that the answer is of the review it awaits, that no call of the
   thread is running, and that the thread has no interrupt, no end of the
   thread from its reply and no stop. An answer that fails the check is
   dropped: no record, no declaration, no count.
2. It writes the review's record on the reviewer thread, `approval_review.decision`
   or `approval_review.failure`, and waits for Agent Controller's answer. A
   write with no known end reloads the thread; a refused one terminates it.
3. With the answer in hand it checks the interrupt, the end of the thread and
   the stop again, because each can arrive during the wait. When one has, the
   record stays as written and decides nothing: the thread keeps nothing of
   the review, declares nothing and counts nothing.
4. It keeps what the review read (below), tells the review's task which
   record was written, and declares the call under the answer. A denial that
   a review or its failure gave is counted in the run (`auto_denials`) once
   Agent Controller has answered its declaration.

After step 1 fails, or step 2 or 3 stops, the review's task still settles
what the review left (`clean`). The thread keeps a mark for the cleanup of
every review it began, on its trunk or beside it, and waits for all of them
before it rests for a hand-over and before it leaves memory by any exit: a
load that is owed, a lost custody, a termination, a close. While it waits it
answers its commands and takes no turn; only the stop of its Scope ends the
wait early, as when its Session is cleaned up or the process passes its
drain deadline.

Before it rests for a hand-over, a thread closes its script session and
settles each script it holds, the ones that run, the ones declared and not
yet started and the ones a load named as left to an interrupt
(`Scripts::held`), with the cause `LossCause::Lost` (`scripts.rs`, `drained`;
`SettleLostScript`). A hand-over is no cause of its own: Agent Controller
closes such a script as `lost`, and leaves it `running` when the thread's
interrupt is accepted and not yet committed, for that interrupt's commit to
close.

A script that Agent Controller leaves to an interrupt stays the thread's to
account for. When the settlement of a lost script is answered that way, and
when a thread that takes no turn loses its script session, the thread leaves
with `ThreadExit::Reload` (`lost`), so what is stored decides what it does
next: an archived thread opens no run. The load names each script still
stored `running` with its open calls
(`ThreadSnapshot::scripts_left_to_interrupt`), and the thread holds them
(`Scripts::left_to_interrupt`): their calls count as open (`in_flight`), so
the thread stays in memory, and no turn continues from an answer of its
client until the interrupt is committed (`continuation_is_due`).

A thread that is idle past its time with an open call does not leave memory.
When it holds a script, its next pass reads the scripts Agent Controller
stores as running (`scripts.rs`, `checked`; `ScriptPort::running_scripts`):
if one it holds is not among them, as after the archive of its thread, it
closes its script session and leaves with `ThreadExit::Reload`; a stale
answer or a lost custody is a lost custody, and any other failure leaves the
thread as it was until the next sweep.

A call that runs on a computer carries one `SandboxPolicy` (`tools/sandbox.rs`),
chosen by the `MachineKind` of its computer's row (`machine_table.rs`): the
open one (`/` read_write, the network direct) on an ephemeral sandbox and a
persistent container, whose commands run unsandboxed; on a persistent
machine, a computer of a sandboxed instance, the baseline (its working
directory writable, the network as the computer's networking says) or the
escalated one after an approved escalation; or the reviewer's read-only one,
which no call of a model carries yet. `assets/sandbox-policies.json` lists
the JSON of each (rows `open`, `baseline`, `baseline_with_network`,
`baseline_at_the_root`, `escalated` and `reviewer_read_only`),
and the tests of this crate and of Agent Controller read that one file. A
`write_stdin` carries none: it runs under the policy of its command.

An open call stands as `AwaitsAnswer`, `Denied`, `Runnable` or `Admitted`
(`tools/calls.rs`). Each pass of the thread over its calls
(`thread/tool_calls.rs`) repeats these steps, taking the first that has work
and then starting from the top again, until none has:

1. It joins every open call that does not stand at the thread's gate to the
   end of the gate's queue: first the calls that already run on a computer,
   then the calls that may run, each group in the order the model named
   them.
2. It commits one delivered answer or one delivered end of a command. An
   allow makes its call `Runnable`, a deny `Denied`.
3. It writes the result of one denied call: the stored message of its
   denial.
4. It starts calls in the order of the gate's queue. The first waiting call
   starts when it is shared and no exclusive call runs, or when it is
   exclusive and nothing runs. `edit` is exclusive; the other tools are
   shared.

So a call joins the queue when the Runtime learns that it may run: when its
declaration is stored with a decision to run, or when the answer that allows
it is committed. Calls allowed while their thread is in memory start in the
order their answers are committed, whatever the order the model named them
in, and a call that waits for its answer holds back no call behind it. Only
the calls a load finds already free to run join together, in the model's
order. A thread has
one gate, so a call that is allowed after its reply has ended waits, like any
other, for a call of that reply that still runs.

A thread that is loaded takes each open call's standing from the call's
stored row. An answer that Agent Controller holds makes the call `Runnable`
or `Denied` at the load, whether or not the input that carries the answer is
committed yet, so calls that were answered while no process held their thread
start in the model's order and not in the order of their answers. The inputs
of such answers that still wait in the mailbox are inputs of the run that
resumes the calls, which claims them when it starts and commits them before
any of the calls starts; none is taken while an interrupt is owed to the
thread, nor by a thread loaded with a run still open, which no start claims
them for and which takes them when Agent Controller delivers them. An answer whose delivery is
under way at the load is committed when it arrives and changes no standing,
and a run that it starts after its call has its result ends without asking
the model.

A started call is a task of its own. It sends the admission (`admit`, or
`control` for a `write_stdin`), waits for the call's end (`await_call`), and
reports to the thread, which settles it (`settle`): Agent Controller stores
the result and answers the part that enters the history. A call that was
`Admitted` at a load is only awaited and is never admitted again.

| The admission is answered | The call |
| --- | --- |
| admitted, or a duplicate | waits for its end |
| too large in its input, chars or stdin message | gets an error result that names the part and its limit |
| too large in its metadata | gets `The tool call was not executed.` and one `tool.dispatch_fault` record |
| computer not attached | gets `Unknown computer_id <id>: it is not one of this session's computers.` |
| `INVALID_ARGUMENT` | gets `The tool call was not executed.` and one `tool.dispatch_fault` record |
| `ALREADY_EXISTS` | waits for the end of the stored call, with one `tool.dispatch_fault` record |
| stale | makes the thread leave memory with nothing written |
| with an outcome that stays unknown | makes the thread leave memory, with one `tool.dispatch_fault` record unless its last answer was `UNAVAILABLE` or `DEADLINE_EXCEEDED`; the loaded thread takes each open call from its stored state |

Each `tool.dispatch_fault` carries the committed tool-use event ID in
`tool.use.event.id`. It identifies the failed call even while other calls in
the same thread are in flight.

The call's task writes that record when the call's admission or wait fails,
for a command to a child as for a call on a computer and for a plain call as
for a script's; a write about a child (`spawn_agent`, `send_message`, a child
call's settlement) is recorded by the thread that makes it. One exception:
Agent Controller's `FAILED_PRECONDITION` refusal of a script's call is recorded
by the thread when the call's report reaches it, and only while the script
still holds the call. A call its script no longer holds, because a model's
`wait` with `terminate`, the script's own end or the end of its turn ended the
script while the call's admission was on its way, keeps the result its
script's end gave it; that refusal of its late admission records nothing and
leaves the thread in memory. A script's call that its script still holds makes
the thread leave memory when its report reaches it. The Runtime reads only the
code, so every `FAILED_PRECONDITION` of a call its script no longer holds is
taken for that refusal whatever its cause, and one of a held call is not
recorded if the thread leaves memory before its report reaches it; Agent
Controller records its own refusals of a child's command, and a refusal of a
call on a computer is recorded by neither.

A reply's calls run while the reply still arrives. After the reply's end the
turn waits until no call stands at the gate. Calls that still wait for an
answer then close the run as `requires_action` with their events, and an input
that was to join the run is left waiting; otherwise
the turn asks the model again with the results and with the inputs that waited.
A request that failed after
it named a call is asked again, or ends its run, only after that call has its
result. An interrupt's receipt names the calls it closed with their results,
and the thread places them; a call the receipt left open makes the thread
leave memory and be loaded again. So does a receipt that committed the end
of a command for the run: the receipt does not name the command, and the
loaded thread takes the session numbers of the commands that still run from
what is stored.

A command that outlives its call is known to the model by a session number.
The thread keeps the task of each such number from the settlement that
announced it, and a `write_stdin` reaches the command by it. The command's end
is delivered as an input and committed through `commit_task_notification`,
whose answer is the entry that tells the model and the task that ended; the
number then names nothing, and a later `write_stdin` to it is denied. An end
that owes the model nothing is dropped. An end that arrives while a model
request of the thread is open is kept until that request has ended, so its
entry stands after the reply and not before it. A reply that calls no tool
ends its turn only when nothing but that reply was placed after the entries
its request was built from; an end committed after it makes the turn ask the
model again, in the same run.

### Sub-agent calls

`spawn_agent`, `send_message`, `wait_agent`, `interrupt_agent`, `close_agent`,
`resume_agent` and `list_agents` are offered when the thread's config lists an
agent or allows inline agents, which only the main thread's config does
(`thread/agent_config.rs`). The definition of `spawn_agent` is built from one
template in four forms, by whether agents are listed and whether inline agents
are allowed: `agent` is offered and its values are the listed names only where
agents are listed, `system` and `description` only where inline agents are
allowed, `agent` is required where it is the only way to name the child, and
`fork_turns` then does not take `all`.

A call about a sub-agent is not gated by a permission policy. The main
thread's call is denied when its input does not fit the tool's properties,
when it gives `agent` and `system` together, or `fork_turns` `all` with either;
`fork_turns` is a string, `all`, `none` or a count of turns from `1` to
`1000`. A child's call is declared as it stands and gets the result `Agent
depth limit reached. Solve the task yourself.`.

`tools/sub_agents.rs` reads a call's input and writes each result, and holds no
I/O. A spawn names its child's agent: a listed agent by its name, the main
agent's own configuration when the name is the main agent's or when neither
`agent` nor `system` is given and inline agents are not allowed, and an inline
agent otherwise. Without `fork_turns` a child starts with all of the parent's
entries before the calling reply when neither `agent` nor `system` is given,
and with none otherwise; a count selects the entries from the start of that
many latest turns, a turn starting at a user message or a notice.

`thread/sub_agent_calls.rs` runs a call in a task of its own, which reads the
parent's children and makes every check that needs them. What stores a result
with its change, the creation of a child, a mail and the settlement of a call
that was begun before its thread was read, it hands back to the thread's task,
which sends that write in turn with its other writes.

A wait ends at once only for a child that is neither at work nor owes a turn.
A child that Agent Controller lists as idle but owing a turn, such as a child
just opened whose prompt has not yet begun its first turn, is waited for as one
at work: until that turn ends, the wait's timeout, a user's message, or an
interrupt. A message ends the wait only after a read of the children that began
once the message had arrived, so a child that ended before the message is
reported with its answer and not as running.

| The call | Result |
| --- | --- |
| `spawn_agent` | Agent Controller's stored result; an error when the name is taken or the limit of open children is reached |
| `send_message` | Agent Controller's stored result; an error when no child has the name, the child is being closed, or its status takes no mail |
| `wait_agent` | `task_name`, `session_thread_id`, `status`, `timed_out`, `interrupted_by_new_input: true` only when a user's message ended the wait and, for a child that is not at work and has sent mail, `final_message:` with the whole mail on the lines after it: the tool sets no bound of its own, a script that called it reads the whole mail as its data, and Agent Controller fits the text the model reads to its 512 KiB of result text around one `…<n> tokens truncated…`; the one sentence `Sub-agent <task_name> failed: its model request failed, and its task is not done.` for a child whose status is `failed` or whose latest mail tells a failed run; no mail for a terminated child. A wait reads the children again each time a child of the session ends a turn and each time a thread of the session accepts agent mail: Agent Controller sends the parent mail in the transaction that ends a child on its own, as when the child's mail is refused, and that mail wakes the wait |
| `interrupt_agent` | `interrupted`, and `status` for a child that stays `failed` or `terminated` |
| `close_agent`, `resume_agent` | `status` |
| `list_agents` | `agents`, each with `task_name`, `session_thread_id`, `status` and `agent`, as JSON indented by two spaces |

Every result the Runtime writes is its fields as `<field>: <value>` lines in
their order, and no field whose name, read without case and punctuation, is
`bridgedeliveryid`, `runtimebindingtoken`, `childinternalvisibility` or
`rawchildcontext` is written at any depth.

A wait is woken by `session/child_status.rs`: one task of the Session keeps a
generation that each child thread's task advances when one of its turns ends.
A wait takes the generation's mark before it reads the child and reads again
when the mark has passed, or returns at its time limit. A status that changes
outside this Runtime wakes no wait.

A child's task builds its completion mail when its run ends
(`thread/completion.rs`): the text of its last reply, or the sentence of a
failed run, under the lines `Message Type: FINAL_ANSWER`, `Task name: main`,
`Sender: <task_name>` and `Payload:`. The idle write carries it. A run that an
interrupt ended sends no mail, so an interrupt of a child, by its parent or by
the client, wakes no other thread; the end of the run still wakes its parent's
wait.

### Tools of a script

A script reaches its tools through the names the script host gives it:
a built-in tool as `tools.<name>`, a custom tool as `tools.custom.<name>` and
a tool of an MCP server as `tools.<namespace>.<name>` (`tools/mcp_tools.rs`).
A server's namespace is its name with every character outside `[A-Za-z0-9_]`
replaced by `_`, and `_` before a leading digit. A namespace that is a
built-in tool's name, `custom` or the namespace of another server gets `_`
and the first six lower hex digits of the SHA-256 of the server's name; of
two servers that meet, the one whose name is its own namespace keeps it. A
suffixed namespace that is still a built-in tool's name, `custom` or another
server's namespace takes one more digit of its digest, and again, until no
other server holds it, which the digests of distinct names reach long before
their 64 digits (`namespaces`). Every server the agent declares takes
part, one with no toolset as a toolset with every tool disabled
(`session_config.rs`, `tool_policy_of`), so a namespace depends on the
declared servers and not on which of them leave a tool enabled. A toolset that leaves no tool enabled is offered
nowhere, neither in the declarations of `execute` nor by `tools.tool_search`
(`offered`), and a call of its namespace is still a call of its server,
refused as a disabled tool.

The description of `execute` ends with the declarations of the tools by
source (`tools/script_catalog.rs`, `declared`): `custom` first, then the MCP
servers in the order of the UTF-8 bytes of their namespaces. A source is the
line `## <namespace>` and, for each of its tools in the order of the UTF-8
bytes of their paths, the line `### <path>`, the tool's description and its
signature in a `ts` fence. A fence is one backtick longer than the longest
run of backticks inside it, and a description with a line that opens a fence
with backticks or tildes stands, unchanged, in a `text` fence of its own, so
that no description ends a fence that is not its own. A line ends at a line
feed, a carriage return, U+2028 or U+2029, as it does for a property's
comment.

The whole description is at most 64,000 bytes (`tools/catalog.rs`,
`LARGEST_EXECUTE_DESCRIPTION`), below the 65,536 bytes the Gateway accepts in
one text. The declarations are also at most as many bytes as the ceiling of
the thread's window has tokens (`summary::window_of`), so that a small window
keeps room for its history. A tool is declared whole or not at all: one whose
declaration does not fit in what is left, or whose path leaves no signature
within 16,384 bytes, is left out and counted in its source's line, and the
tools after it are still tried. The Runtime's numbers are written into the template before
any tool is, so a `{search_limit}` in a tool's description stays as written.

What is not declared is named before the shared types under `Not declared
below:`, one line a source, each ending with `use await tools.tool_search({
query: "...", namespace: "<namespace>" })`: `- <namespace>: <n> more tools
omitted` when some of the source's tools are declared, `- <namespace>: <n>
tools omitted` when none is, and `- <namespace>: tools not listed now` for a
server whose read failed. The room of these lines is taken out before any
tool is tried, the longest line each source can get (`reserve`).

The declarations are built again with every prompt, the one after a
compaction included (`thread/scripts.rs`, `listed_sources`): each remote
server and, in one read, the local servers are read at once, each read within
3 seconds, and a server whose read fails or passes its bound is not listed
now. A read that fails holds no request back.

The tools of a local server are what the Session's computers reported
(`ScriptPort::list_local`), merged by `local_tools`. Of a tool that several
computers report, the report with the latest `reported_at` gives its title,
description, schemas and annotations, the lowest computer ID on a tie, and
the tool's computers are those whose report has the same input schema, output
schema and annotations. Its input schema gets the required `computer_id` as
its last property, the IDs of those computers. A tool whose own input schema
has a `computer_id` is left out of the list and of every search.

A script searches with `tools.tool_search(...)`, a call the host sends
without a namespace; the global `search` that earlier descriptions named is
answered as the same search (`thread/scripts.rs`). `tool_search` is not a
reserved namespace: a server of that name keeps it, and
`tools.tool_search.read(...)` is a call of its tool `read`. The search reads
the sources in its scope, the one source its `namespace` names or every
source, and writes no event. When a read fails, the search throws `tools.<namespace> cannot be listed now: <reason>`, the reason being
`the MCP server could not be reached`, `MCP authorization is unavailable`,
`timed out`, `the MCP server returned an invalid tool list` or `the tool list
could not be read`.

A call of a script is named before it is declared (`named`):

| The call names | It is declared as | Its end |
| --- | --- | --- |
| a built-in tool | `agent.tool_use` | as a call of a reply |
| a custom tool of the config | `agent.custom_tool_use` | the client's answer |
| a tool of a remote server, found in the server's list or in the list read again | `agent.mcp_tool_use` with the server's name | below |
| a tool of a local server that a computer reports | `agent.mcp_tool_use` with the server's name and the input as given, `computer_id` included | below |
| a tool of a local server with a `computer_id` of its own | `agent.mcp_tool_use`, denied | thrown: `<path> cannot be called: its own parameter computer_id conflicts with the computer_id that names the call's computer.` |
| a tool of a local server that no computer reports, or that the computer the call names does not report | `agent.mcp_tool_use` with the server's name, denied | thrown: the target error of the call's `computer_id`, or `tool not available on <computer_id>` |
| a tool of a remote server that neither list holds, a tool its toolset disables (a toolset that leaves no tool enabled included), a tool of a server whose list cannot be read | `agent.mcp_tool_use` with the server's name, denied | thrown: `tool not available`, or the text of the failed read |
| a namespace of no source, `custom` with no such tool | `agent.tool_use` named `<namespace>.<name>`, denied | thrown: `tool not available` |

A call of a remote server is judged by its toolset's policy for the tool
(`tools/permission.rs`, `judge_an_mcp_call`): `always_allow` runs it,
`always_ask` waits for the developer, and `auto` runs it when the server
says `readOnlyHint: true`, or `destructiveHint: false` with `openWorldHint:
false`, and has it reviewed otherwise. It runs alone at the script's gate.

The calls of every script of a thread share one gate (`advance_calls`). A call
joins its queue when it may run: when its declaration is stored with a
decision to run, or when the answer that allows it is committed, so calls
allowed one after another start in the order their answers are committed,
whichever script declared them and in whatever order.

A call about a sub-agent runs as a reply's does (`child_call`,
`run_child_call`), in the main thread only: in a sub-agent thread it throws
`Agent depth limit reached. Solve the task yourself.` A child that
`spawn_agent` opens starts with the turns before the reply that called the
script's `execute`, and with none of them once a summary has taken that
reply's place in the thread's history. The script reads the result as an object with the fields
of a direct call's result (`data_for_a_script`), and the call's event shows
the text of a direct call. What a direct call reads as an error result, a
task name that is taken, no such child, the limit of open children and a
child being closed, is thrown. Agent Controller stores the result of
`spawn_agent` and of `send_message` and answers the object `{task_name,
session_thread_id, status: "delivered"}`; an answer that holds a reply's part
for a script's call, or a script's outcome for a reply's call, reloads the
thread.

A call that its judgement leaves to the reviewer, of a built-in tool or of
an MCP tool, is held undeclared (`Scripts::parked`), and it counts among the
script's unanswered calls and among the calls that keep the turn from
resting. One call of a thread's scripts is reviewed at a time, in the order
in which the calls arrived, and only in a run: a call that arrives while the
thread rests for its client is reviewed once the next run begins. When its
turn comes the call is judged again, since the machine table may have
changed, and one that no longer asks a review is declared at once. The
review begins as a direct call's does (`Reviews::begin_of`): under the
request and the model's call of the script's `execute`, with the call's path
as its tool, the call's whole input, the hints of an MCP tool, and the
computer the call names, which a call of a remote server lacks. The verdict
returns as news of the scripts. The thread then writes the review's record,
names in it the tool as the call's declaration does, judges the call with
the review and declares it, allowed or denied with the review's text, and a
denial counts in the run. A verdict that finds an interrupt, or its script
gone, is dropped and declares nothing. A call whose script ends, whose
script cancels it, or whose thread is interrupted leaves the list, and its
review is ended. A declared call that its script cancels before it starts is
never started, not even once its client allows it, and keeps no turn from
resting; when nothing else ends it, the closeout of its script does.

Each call of a script that ran adds one result to the thread's review list
when its result reaches the thread (`returned`), under the call's path: the
text and the images of `entry_of` (`review/entry.rs`) for what the call
returned, or the text it threw. A call that was denied or refused, a call
that was not admitted, and a call that Agent Controller or the MCP Connector
proves was not run add none: `Run::DidNotRun`, which a settled machine call
takes from `not_run` of its outcome. The list lives in the thread's memory
and starts empty when the thread is loaded.
The MCP Connector runs it (`ScriptPort::run_remote`) and stores its result
with Agent Controller, and the Runtime then settles the call with no result
of its own, so the script receives what Agent Controller holds. What a failed
call throws (`thrown`):

| The Connector's answer | Thrown |
| --- | --- |
| the result is too large | `ran; result could not be returned: <message>` |
| a failure before the call was sent | `The tool call was not executed: <message>` |
| a failure after the call was sent | `<message without its final period>: the call may have run; check effects before retrying.` |
| the server refused the input, or the Connector refused it before the send (`tool not available`), which did not run | the Connector's message |
| no authorization | `MCP authorization is unavailable. Reconnect the integration and try again.` |
| the result was not stored | `The MCP tool may have completed, but its result could not be confirmed. Check the external service before retrying.` |
| another run of the call is in flight | `The MCP tool execution is still in progress. Check the external service before retrying.` |
| the call's claim conflicts | `The MCP tool request conflicts with an existing execution. Check the external service before retrying.` |
| any other failure | `The MCP tool outcome could not be confirmed. Check the external service before retrying.` |
| a refusal of the request itself | `The tool call was not executed.` |
| no answer within the call's limit | the result Agent Controller holds, and with none `The tool did not answer: the call may have run; check effects before retrying.` |

A call that got no answer is not sent again. A Connector that reports lost
custody, or a result read that answers `stale`, ends the thread's work in
this process; a binding token that cannot be refreshed before the call loads
the thread again.

A call of a local server's tool names its computer as a machine tool does. A
missing or unknown `computer_id` denies it with the text of a machine tool's
target, and a computer of the Session that is not one of the tool's computers
with `tool not available on <computer_id>`, both before its policy is read.
It is then judged as a remote call is, runs alone at the script's gate, and
is admitted as the tool `mcp` with the input `{server, tool, arguments}`, the
arguments being the call's input without `computer_id`, with no sandbox
policy and no limits. It is awaited and settled as a machine call, and Agent
Controller answers what the script receives. An admission that answers
`too_large` throws `Invalid input: arguments is larger than the limit of
<n> bytes.` or `Invalid input: the instruction is larger than the limit of
<n> bytes.`

## Errors and retries

`TurnWriteError` has the codes `unavailable`, `timeout`, `unknown`,
`schema_mismatch`, `ack_mismatch`, `superseded`, `declaration_conflict` and
`unrepairable`. It is retryable exactly when the outcome of its attempt is
unknown: the attempt passed its deadline, or Agent Controller's transport
answered `UNAVAILABLE`, `DEADLINE_EXCEEDED`, `INTERNAL`, `UNKNOWN` or
`CANCELLED`. A `CANCELLED` write may have been stored before its answer was
lost, and the same write sent again is answered as a duplicate. Its code
is `timeout` for `DEADLINE_EXCEEDED` and for a passed deadline, `unavailable`
for `UNAVAILABLE`, `ABORTED` and `RESOURCE_EXHAUSTED`, and `unknown` for every
other status. `class` reads the same split: `OutcomeUnknown` for a retryable
error and `Refused` for every other.

`session_event_writer_retry_policy` makes 3 attempts, 100 ms before the second
and 300 ms before the third, of a retryable error. `input_commit_retry_policy`
has the same attempts and spacing, for a `RuntimeFailure` whose outcome is
unknown in the same sense. `machine_call_retry_policy` makes 8 attempts of an
admission, a control, a settlement, a cancellation and the wait for a call,
of `UNAVAILABLE` and `DEADLINE_EXCEEDED` only: 250 ms before the second,
500 ms before the third, 1 s before the fourth and 2 s before each later one,
9.75 s of spacing besides each attempt's own time (an admission has 3 s). A
restart of Agent Controller within that time is ridden out by the call; a
longer loss ends the call unproven and its thread is read again, which sends
the call again. Agent Controller answers a second admission of a call as a
duplicate of the first, so a call reaches its computer once however often it
is sent.

## Approval review

### Developer messages

A Session lists the developer messages that a review may be given
(`review/messages.rs`). One task of the Session's Scope owns the list, and a
thread reaches it only by messages to its queue. A row of the list is one
stored row of messages: its input, its accept order, its stored bytes and its
messages, each named `<input>:<place>` with the places counted from zero. The
list keeps whole rows in the order of their accept order: always its newest
row, and before it the rows whose stored bytes fit
`RegistrySettings.developer_message_budget` together with it; the first row
that does not fit is left out with every row before it. The list then holds
the accept order of its first row as the order below which no row is listed,
and says that earlier rows are not listed for as long as it holds one.

| What reaches the list | What the list does |
| --- | --- |
| a load of a thread, with the rows that Agent Controller answered | while the list owes a read, and when the load began no earlier than that debt arose: takes those rows in place of every row that was listed when the load began, keeps the rows delivered since that are later than the first row it was answered, counts the load and owes nothing more. A load that says earlier rows are not listed sets the order below which no row is listed to that of its first row, a row it names that was cancelled included, and a load that says all are listed, an empty one included, clears it; a load that says earlier rows are not listed and names a cancelled row leaves a read owed, because Agent Controller counted that row's bytes. Every other load is ignored: one that arrives while nothing is owed, and one that began before the debt arose |
| a row of messages that the main thread accepts, with its stored bytes | lists it once, at the place of its order, unless its order is below the order under which no row is listed: such a row is older than a row that was left out, and listing it would put it beside rows it does not stand next to. When listing a row leaves out, for its bytes, a row delivered since a debt that is still owed, the debt arises anew |
| the inputs that an interrupt of the main thread cancelled | removes their rows for good: a later delivery or load does not list them again; the order below which no row is listed stands until the next load that is taken; when the list does not list its earlier rows it owes a read, because the cancellation may have changed which rows fit, and a debt that is already owed arises anew |
| an interrupt of the main thread that ended with no receipt | counts it and owes a read: what it cancelled is not known |

The main thread tells the list of an accepted row before it answers the
delivery, and of an interrupt before it applies the receipt or leaves without
one (a write that failed, a refused barrier, an end that carried no receipt),
so they reach the list in the thread's order.

A new list owes its first read. A list that owes a read gives no view. A
thread that is about to be reviewed and is told so reads the rows through
`read_developer_messages` under its own scope, and the list takes them as a
load; only a load that began no earlier than the debt arose repays it, a
thread's own load included. Agent Controller owns which stored rows fit, so
the load decides where the list begins: a row delivered while the read was out
stays listed when it is later than the first row of the load, and an earlier
one is left out as the load left it out. A row that is delivered after the
load, and is older than the first row of a load that left rows out, is left
out in the same way: the row between them is stored and not listed, and the
older row is not listed past it. Of two reads that are out together
the list takes the first that is answered and ignores the other, and the row
delivered since stays in either order. A debt that arises anew makes every
read that is out too old to repay it, and the thread reads again: so it is
when a row delivered during the debt is left out for its bytes, because the
read that is out then holds rows from before a row that is no longer listed.
Leaving a row out for its bytes cancels nothing: only an interrupt's receipt
names a cancelled input. So a list in memory equals the one a load would
build. A read that fails ends the thread's turn as a failed call of the turn
does: no review is asked over a list that owes a read. Otherwise a reader of
the list gets one unchanging view: the rows, whether earlier rows are left
out, the cancelled inputs, the count of loads and the count of interrupts
that ended with no receipt.

The automatic denials of a thread's open run (`OpenRun.auto_denials`) come
with the thread's load, and a run that the thread opens starts with none. A
message that joins the run leaves their count as it is.

### Review material

`material_of` (`review/material.rs`) builds what a review is given. It reads
the reviewed thread's history, its `system` text and its agent, the place
where the open turn's replies begin, one view of the developer messages, the
review list, the action, and the conversation's `Cursors`: the entries it was
given, the last result of the review list it was given, and the keys of the
developer messages it holds. It does no I/O. Its answer is the opening of the
review, at most four parts in this order, with the keys of the developer
messages that the opening carries and the cursors that the conversation has
once the review completes.

| Part | Holds |
| --- | --- |
| the supplement | the line `[Earlier user messages are not listed.]` in a first review when the message list leaves earlier rows out; then, when there is one, the line `[User messages that the transcript does not hold]` and each listed message that the conversation does not hold and whose entry the transcript does not carry, oldest first |
| the transcript | the history's entries after the entries the conversation was given, without reasoning; from the history's start it opens with the `system` line |
| the results | the review list's results after the conversation's cursor (below) |
| the action | the line `[Action under review]` and one compact JSON object with `tool` and `input`, and for an MCP tool `annotations`: `readOnlyHint`, `destructiveHint` and `openWorldHint`, a hint the tool lacks standing as `false`, `true` and `true`; an input that is no JSON stands as a JSON string |

A line of the supplement and of the transcript is `[<place>] <role>: <text>`,
with the places counted from 1 in each part, and a line feed or a carriage
return of the text written as `\n` or `\r`, so no text of the thread starts
a line of its own. The role says who supplied the line and is read from the
entry's kind and source:

| Role | The line |
| --- | --- |
| `user` | a `user` entry with the source `user`, and a message of the supplement |
| `agent_system` | the `system` text of a main thread, a predefined child or a `self` child |
| `spawn_instruction` | the `system` text of an inline child |
| `agent_message`, `tool_confirmation` | a `user` entry with that source |
| `notice` | a notification entry |
| `checkpoint` | a compaction entry |
| `assistant`, `tool_call`, `tool_result` | each text, call and result of a reply |

A media part stands as `[Attachment: <media type>]` in its line. A `user`
entry whose message the conversation holds is left out.

Tokens are the UTF-8 bytes divided by 4, rounded up (`review/text.rs`). A
message is cut to `message_entry` and a call or a result to `tool_entry`: the
half of the limit at each end stays, with `…<n> tokens truncated…` between.
Every `user` line is kept, and the `user` lines count toward `message_total`
first. Then, from the newest line to the oldest, each other line is kept while
fewer than `recent_non_user_entries` of them are kept and its kind's total
stays within `message_total` for a message and `tool_total` for a call or a
result; a line that does not fit is left out and the older ones are still
tried. The supplement's messages count toward no total. The `system` line and
the action are never cut.

The conversation's entries are not given again: the transcript starts after
them while the history still begins with exactly those entries, and at the
history's start otherwise, which is what a compaction of the thread and a part
gained by a given entry come to. When the review completes, the conversation
was given the history up to the first reply of the open turn (`OpenTurn`), so
a second review of the same turn carries that turn's replies again with their
results.

`Material::fits_an_opening` says whether the opening may be admitted: one to
16 parts whose stored texts total at most 2,097,152 bytes. Nothing of an
opening is cut to make it fit.

### Review list

`ReviewList` (`review/list.rs`) holds the results that a review is given
beside the history. A result is added under the next number with its tool's
name, its text cut to the bound of one result, and its images, each with its
attachment, its media type and its size. When the texts and image sizes of
the list pass its size bound, its oldest results are dropped. A review carries
the results after its cursor from the newest back while their texts total at
most 10,000 tokens; the first that does not fit and every older one are left
out, and the line `[<n> earlier script results omitted]` counts them, the
dropped ones included. A result is the line `[<number>] tool_result: <tool>
<text>`. An image whose media type the reviewer model accepts
(`Toolbox::accepts_media`, by the model's row of the shared media table) is
sent as its attachment and stored as `[Image <attachment>, <size> bytes]`;
any other image is the line `[Image <attachment>, <size> bytes: not shown
because the reviewer model does not accept images.]`.

`entry_of` (`review/entry.rs`) reads a result as its text and its images. Of
a built-in tool's object it is the compact JSON of the object; an object
that is an image is taken as the image, and the rest of it is the text. Of an MCP result it is the `text`
blocks in their order, one to a line, or the compact JSON of
`structuredContent` when there is none, and the images of its `image` and
`resource` blocks. Of a custom tool's result it is the same, with each
`document` and `search_result` block as its compact JSON. An image is a
block with `attachment_ref`, `mimeType` and `size_bytes`.

### Review instructions

`instructions_of` (`review/instructions.rs`) joins the review policy and the
material guide with one blank line between them. The policy is the
Session's `reviewer_instructions` (`ReviewPolicy::OfTheSession`, taken from
the config the call was judged under) when the Session has them, else the
operator's text, unchanged, or the built-in
`assets/approval-reviewer-policy.md`; the guide is
`assets/approval-reviewer-material.md`. `answer_schema` is
`assets/approval-reviewer-output-schema.json`, the form of the reviewer's
final text. `Toolbox::reviewer_command` is the one tool a reviewer is
offered: `exec_command` with `cmd`, `workdir`, `yield_time_ms` and
`max_output_tokens` only, each under the text that the main definition gives
it, described as `Runs a read-only command on the computer of the action
under review.`

### Conversation of a reviewer

A reviewed thread holds the conversation of its reviewer in memory
(`Seat` in `review/conversation.rs`, owned by the thread's task): the entries
its reviewer was sent and answered, and the `Cursors` of what those covered.
No load rebuilds it; a thread that leaves memory or is loaded again starts
with a first review.

| Seat when a review starts | The review runs | It reads |
| --- | --- | --- |
| absent, or idle | on the trunk; the seat is busy | the idle conversation, or nothing |
| idle with a developer message that was withdrawn since, or kept from a list read before an interrupt that ended with no receipt | on the trunk; the seat is busy | nothing: that conversation is dropped |
| busy, the review before it settled what it left | on the trunk | the conversation the seat kept |
| busy, the review before it still settling | beside the trunk, on a reviewer thread of its own | the conversation the seat kept; it changes nothing of the seat |

A trunk review that the thread admits with an answer, `allow` or `deny`,
leaves its conversation in the seat, with the list's count of interrupts that
ended with no receipt as the review read it; the seat judges a conversation at
the next review only, so one that a review completes after such an interrupt
is dropped there too. A fuller list alone drops nothing: a row that the budget
leaves out is not a withdrawal. A review that failed, was dropped or was
stopped leaves the seat's conversation as it was, except a trunk review whose
model request the provider rejected as too long: it leaves the conversation
with the estimate of the first request rejected so, unless that review had
compacted it. A conversation also keeps the split usage that its last
completed request reported, with that request and the history it was sent
with; a compaction clears both. The seat is free
again at once when the review left no work on the reviewer thread, and when
its task has settled that work otherwise.

A trunk review whose conversation would reach the ceiling of the reviewer's
model, or holds a rejected estimate, compacts it first, synchronously, with a
summary request of the kind `APPROVAL_REVIEWER_COMPACTION` that asks for no
output schema. The review is estimated as a thread's request is: from the
kept usage and the entries after its history, or whole when nothing is kept.
The summary judges the whole history it would send by the same estimate,
without the material of the review that waits, so a history over the
summary's fit is sent without its kept part and the output limit is what
the window leaves. After a rejection the summary counts the rejected review
as its first refusal, so it starts at 85% of that estimate and is tried at
most four times; every shorter limit is a share of that first estimate. The seat stays busy until that compaction is committed or
ends, past the review's deadline too, so a review that starts meanwhile runs
beside the trunk. A committed
compaction resets the seat's `Cursors` and the rows it held, so the next trunk
review sends again after the checkpoint what the summary may have left out.
A review beside the trunk never compacts: when the conversation it would copy
reaches the ceiling, it starts as a first review. A reviewer's summary request
that is open when its Runtime is lost is ended by the loss repair, with no
recovery queued for the reviewer.

### The reviewer

`ApprovalReviewer` (`review/reviewer.rs`) is the `ReviewerPort` of the
program. One review, top to bottom:

1. The review's deadline is set, `ReviewSettings::timeout` from this moment,
   and `EnsureApprovalReviewerTrunk` gives the reviewed thread's reviewer
   thread.
2. A run that already holds as many automatic denials as
   `ReviewSettings::denials_per_run` fails the review as `DenialLimitReached`
   and asks no model.
3. The policy is read once, and `material_of` builds the opening. An opening
   of no part, of more than 16 parts or of more than 2,097,152 bytes fails
   the review as `Unavailable` before anything is admitted.
4. A review beside the trunk gets its own thread
   (`EnsureApprovalReviewerSidecar`). `AdmitApprovalReviewInput` admits the
   review's input and `CommitInputs` stores the opening's texts as the parts
   of one `user` entry, which the conversation then holds under the one
   sequence the answer gives.
5. Each request of the reviewer is started as `approval_reviewer`, sent with
   the review instructions, the answer schema and the reviewer's one command,
   and ended like a thread's request. A review of an action with no computer
   is sent no command, and a tool use in it fails the review the same way. A
   tool use that is not `exec_command`,
   holds a property outside `cmd`, `workdir`, `yield_time_ms` and
   `max_output_tokens`, or does not fit them ends the request as a protocol
   error and fails the review as `Unavailable`; nothing is declared.
6. A valid command is declared on the reviewer thread as allowed
   (`always_allow`) and runs on the computer of the call under review, under
   `SandboxPolicy::ReviewerReadOnly`, killed when its wait expires. Its
   result is the next request's history.
7. A reply with no tool use is read by `decision_of`.

Every write to Agent Controller is awaited to its end. The reading of a
reply, the write of one of its blocks and the wait for a command are raced
against the review's mark, the thread's stop and the review's deadline: the
stream is dropped at once, and the review fails as `PastItsDeadline` when the
deadline was the cause. A block's write that was begun is still awaited and
its answer kept, so the cleanup knows what it stored. Between writes, before
each request and before the answer is read as a decision, the same three are
checked, so a review that was ended starts no further step and a reviewer
thread that is given late asks no model.

`clean` settles what a review left on its reviewer thread, in this order:

| Left | Settled by |
| --- | --- |
| a request with no end | its end, as unfinished: `runtime_interrupted` after a stop, the failure's kind otherwise |
| a call whose declaration has no known answer | the same declaration again, after its request has ended: an answer names the stored call, and a refusal says that none is stored |
| a call declared but not admitted, or whose admission has no known answer | `CloseOutApprovalReviewerCall` |
| a call admitted and running | `CancelToolCall`, then `SettleMachineCallResult` |
| a call that reported its end | `SettleMachineCallResult` |
| an input admitted, or whose admission has no known answer, with no opening stored | the admission again when unknown, then the opening |
| a reviewer thread beside the trunk | `CloseApprovalReviewer` with the record the thread wrote, or with the end of its last request when no record was written; a thread with neither is not closed |

A `stale` answer ends the cleanup with nothing more written: the binding is
another process's. A step with no known answer (`Unavailable`,
`DeadlineExceeded`, `Internal`, `Unknown`, or an attempt past its deadline)
is asked again, after 100 ms, 300 ms, 1 s, 3 s and then every 10 s, until it
is answered or the thread's Scope stops; a step that is refused is left. A
review that ended because the binding is another process's leaves nothing to
clean, so no step is asked after its `stale` answer. The seat stays busy
until the cleanup of its review ends, and a thread with a cleanup that has
not ended, of the trunk or of a reviewer thread beside it, does not leave
memory at its idle time. A close that Agent Controller refuses
is recorded once as the `ERROR` record `approval_review_lifecycle_failure`
with the code `durable_close_rejected`.

### Answer of a review

`decision_of` (`review/answer.rs`) reads the reviewer's final text. White
space around it is dropped, and one whole code fence around it, opened by a
line ```` ``` ```` or ```` ```json ```` and closed by a line ```` ``` ````, is
taken off; any other fence is left in the text. The text is then one JSON
object with `outcome` (`allow` or `deny`) and, each optional, `risk_level`,
`user_authorization` and `rationale`. A field that is left out takes its
default: `low` risk for `allow` and `high` for `deny`, the authorization
`unknown`, and the fixed rationale of the outcome, also for a rationale of
white space only. An answer of no text is `NoDecision`; a text that is no
JSON is `NotJson`; any other value, a field outside the four, a `null` and a
value outside a field's list are `InvalidFields`.

| `ReviewFailure` | Kind in the record | Message |
| --- | --- | --- |
| `PastItsDeadline` | `timeout` | `approval review did not finish before its deadline` |
| `NoDecision` | `runtime_failure` | `approval reviewer returned no decision` |
| `NotJson` | `parse_failure` | `approval reviewer decision is not JSON` |
| `InvalidFields` | `parse_failure` | `approval reviewer decision fields are invalid` |
| `Unavailable` | `runtime_failure` | `approval reviewer decision is unavailable` |
| `DenialLimitReached` | `runtime_failure` | `approval review turn denial limit reached` |

`ReviewFailure::denial_text` is the error result of the denied call: the fixed
text of the deadline, and for every other failure the text of a denial with
`Automatic approval review failed: <message>` as its rationale. No text of a
provider or of another service enters it.

## Values

Each kind of ID and each quantity with a unit is a type of its own in `ids.rs`.
A token's `Debug` form does not print the token.

## Session config and machine table

`parse_session_config` parses the text that the builder of
`internal/runtimeconfig` writes into one immutable `SessionConfig`:
`generation`, `model`, `system`, `drives`, the policy of the built-in toolset
and the same for each listed Agent, and the Session's
`reviewer_instructions` when it has them. An entry that no code of the Runtime reads
(MCP toolsets, custom tools, `mcpServers`) does not make the text fail: of each
tool entry only `type`, `default_config` and `configs` are read, and every other
key is skipped without its value being interpreted, so a number beyond the
range of `f64` in a custom tool's schema installs. A text
that fails names its `generation` in `ConfigParseFailure` when the text holds
one. `parse_machine_table` parses the cold load's `machineTable` into one
`MachineRow` per computer, whose `MachineKind` is `EphemeralSandbox` (kind
`ephemeral`, isolation `permissive`, with networking), `PersistentMachine`
(`persistent`, `sandboxed`, with networking) or `PersistentContainer`
(`persistent`, `permissive`, without networking); any other row fails the
table. The tests parse the builder's golden files.

## Session level

`SessionRegistry` is the Runtime's registry task. It owns the Session registry and
the table of the control requests in flight, and it is reached only by
messages to its queue. Each load of a Session starts a residency with a number
of its own. The entry of a Session holds that number, the Session Scope, the
binding fence and the config memo, so the fence and the memo end with the
residency. Every message that a load, an operation or a watch sends back
carries the number of the residency that started it, and the registry applies
it only while the entry of that number is there. An entry takes one place of
the capacity. A residency whose entry has left and whose Scope has not
drained yet is counted apart, with its Session and binding, and keeps its
place until the Scope has drained; one that a later binding of its Session
took over has passed its place on and takes none.

A thread that leaves memory to be loaded again (`ThreadExit::Reload`) ends
with the inputs it had answered as accepted and not yet committed
(`ThreadEnd.acknowledged`). So does a thread that its interrupt closed
(`ThreadExit::Closed`) when it still holds such an input, as the end of a
command that the close parked: it is read again once. A load that reads a
thread as `Closed` makes no thread resident, whatever asked for it: the slot
is dropped, the load fails as one that can be asked again, and the parked row
waits in the database for the thread's reopening. A load that reads the
thread as reopened makes it resident with the inputs it had answered. The Session keeps them for that thread until a
load of it answers and passes them with every load of it
(`ThreadLoad.acknowledged`): the load reads a row among them as delivered
whatever its stored status, so the loaded thread runs it with no further
delivery, and its first turn waits for none. A row that no thread answered
stays not yet delivered. A load of such a thread that fails with
`UNAVAILABLE`, `DEADLINE_EXCEEDED`, `RESOURCE_EXHAUSTED`, `ABORTED`,
`INTERNAL`, `UNKNOWN` or `CANCELLED` is asked again after 100 ms, 300 ms, 1 s, 3 s and
then every 10 s (`retry_policies.rs`), until a load answers. A delivery that
arrives during a wait starts the load at once. Any other failure, a stale
binding among them, ends the asking, and a Session that yields starts no
further load.

A request names a binding. Against the entry of its Session it is the held
binding, a later one (a higher generation), or neither; with no entry, or
after a `no_residency`, any binding is free to load.

| Operation | What the registry does |
| --- | --- |
| `ready` | A request whose deadline has passed changes nothing (`DeadlinePassed`), and one whose binding is neither the held one nor a later one is `BindingMismatch`. A later binding ends the held residency as a release does and then goes on as the first request of a Session that is not in memory, without waiting for the earlier Scope. A Session in memory is answered at once; one that is not, with every place taken, is `CapacityExceeded`. The first request for a Session that is not in memory opens the Session Scope, a child of the process Scope, starts the cold load there and adds the request to the entry's waiters; a later request while it loads joins them. A request that is cancelled loses nothing for the others. The load parses the config, the machine table and the two retry budgets once and starts the Session's task. A watch, a task of the registry's Scope, joins the load and then the Session's task and reports both to the registry. When the load ends, the registry answers every waiter. A load that fails or panics removes the entry and closes the Scope; a config that does not parse writes `config.parse_failed`, and a panic writes one `task.defect` with the Session's fields. The next request loads the Session anew. |
| `apply_config` | A binding that is neither the held one nor a later one is `BINDING_MISMATCH`; a later one is `no_residency` and leaves the held residency. Then the table in flight: the same identity waits for the request in flight, another identity is refused `IDENTITY_CONFLICT`. A Session that is not in memory is `no_residency`. Then the memo: the same generation with the same digest is `duplicate`, with another digest `IDENTITY_CONFLICT` and one `config.identity_conflict` record. A Session that is loading takes the request when its load ends, and a load that fails answers it `no_residency`. A generation equal to or below the installed one is `duplicate` and its text is not parsed. Otherwise the text is parsed; a text that does not parse, or names another generation, is refused `CONFIG_INVALID` with one `config.parse_failed` record. A newer generation replaces the installed config whole and is `applied`. `applied` and `duplicate`, of the installed generation or of an older one, set the memo and the fence of the residency that took the request. A `no_residency` ends that residency's memo and fence at once: from then on, until the cleanup's release takes its Scope, a request that matches no operation in flight is `no_residency` under any binding, and no later settlement of that residency sets them again. The table in flight is checked first, so a request that joins an operation in flight still waits for its answer, and one that brings another identity is refused `IDENTITY_CONFLICT`. A request that waited in flight gets `duplicate` when the first was `applied` or `duplicate`, and the first's answer otherwise: `no_residency` or its rejection. |
| `cleanup` | It is addressed by its binding and checked against the table in flight only: the same identity waits for the request in flight, another is `IDENTITY_CONFLICT`. When the entry of the Session holds that binding, the residency ends, loading or resident: the entry leaves the registry, a load's waiters are answered a cancelled load and its waiting config requests `no_residency`, a resident Session is told it was deleted when the reason is `OPERATOR_REQUESTED`, and the Session Scope drains in a task of the registry's Scope. Any other binding ends nothing. The answer is `completed` at once when no residency of that Session and binding is draining, and otherwise when the last of them has drained. A request that waited in flight gets `duplicate` when the first was `completed`. |
| `admit` | An input that starts no load, under the held binding, is given the resident Session, or waits for its load. Under a later binding it finds no Session (`Absent`) and the held residency stays. A binding that is neither the held one nor a later one is refused. |
| `registered`, the binding check | `registered` gives the registry the process ID and the registration receipt. At each sweep after it, with at least one entry and no check out, a task of the registry's Scope asks about every entry's binding, `BINDINGS_PER_CHECK` (1,000) to a `CheckRuntimeBindings` call, one call after the other. An answer is taken only whole: as many standings as the call named, each for the binding at its position, each `present` or `absent`. A call that fails or is answered otherwise ends the round; what the calls before it answered stands. A round that ended so halves the number of bindings to a call for the next round, down to one, and a round that asked about every entry sets it back to `BINDINGS_PER_CHECK`. The round then ends, as a cleanup does, each entry answered `absent` whose residency number is still the one the question named. |

A panic of a resident Session's task is seen by its watch: the registry writes
one `task.defect` with the Session's fields, removes the entry of that
residency and closes the Session Scope, and the next request loads the Session
anew.

The Session's task holds the parsed config of the installed generation, the
machine table and the two retry budgets of its cold load, which no update
changes. It takes its messages in order: the installation of a generation, the
end of the Session, and `thread_context`, which answers the installed config,
the machine table and the retry budgets that a thread loads with.
Every message that waits for an answer, to the registry or to a Session's
task, is sent with the kernel's `ask`, so an operation whose Session's task has
ended, by its end or by a panic, settles `no_residency` and does not hold its
flight. `runtime_active_sessions` counts the Sessions in memory.
