# agent-runtime

The runtime's hot half: the process that runs ThreadLoop.
Everything it holds lives in memory and is disposable by construction —
durable truth stays in the database behind Agent Controller, and the Runtime mutates hot
state only after the matching Agent Controller ACK (one named exception: the interrupt
closeout is hot-first by design and commits its snapshot last). Its wires are
Agent Controller RPCs for persistence, the Provider Gateway service's provider rail (the streaming
provider request) and its tool rail (`RunMcpTool` on the MCP Connector
service), the script host's `codex.code_mode.v1.CodeModeHost` service for
scripts, and its own gRPC command server for Agent Controller commands. It holds no
SQL connection and no provider API key; its only credential is its role token,
which `tetral-server start` signs and passes in its environment. Because
nothing here is the source of truth, anything lost with the process is either
rebuilt from durable state on the next cold load or settled when Agent Controller
retires the lost incarnation.

The binary `tetral-agent-runtime` of the Rust workspace (`Cargo.toml`,
`crates/`) is one Runtime: it reads its settings, serves its gRPC and HTTP
servers, registers its incarnation with Agent Controller and reports it; each command
method answers `FAILED_PRECONDITION` while the Runtime is not ready.
`ApplyRuntimeConfig`, `CleanupSession`, `AcceptInput`,
`AcceptNonStartingInput`, `Interrupt`, `RecoverThread`,
`ResolveToolConfirmation`, `AcceptTaskNotification` and `AcceptAgentMail`
are served. The files other services read stand beside the workspace: the
observability table `observability.json`, the Agent Controller method policy
`agent-controller-method-policy.json`, the shared test vectors under `testdata/` and the
built-in tools' definitions (`assets/tool-definitions.json`), the JSON of
each sandbox policy (`assets/sandbox-policies.json`) and the reviewer's
prompt assets under `assets/`.

What a crate of the Rust workspace may reach is what it depends on, so the
compiler holds the layers:

| Crate | Holds | Depends on |
| --- | --- | --- |
| `crates/protocol` | the message types generated from the Runtime's, Agent Controller's and the Gateway's proto files | none of the others |
| `crates/grpc` | the gRPC clients and servers generated from the same files | `protocol` |
| `crates/kernel` | Scopes, the stop signal, the durable write, shared work, retries, the clock, the bounded queue and the process runner | `rs-observability` |
| `crates/core` | the loop, the Session, thread and turn levels, the tools and the port traits; no gRPC, HTTP, network or wire format crate | `kernel`, `rs-observability` |
| `crates/ports` | the port traits' implementations over gRPC and HTTP, and every conversion between a protocol's messages and the types of `core` | `kernel`, `protocol`, `grpc`, `core`, `rs-observability` |
| `crates/server` | the binary `tetral-agent-runtime`, its config, its servers and the construction of the levels; the server builds the approval reviewer over the same Agent Controller and Gateway ports as the threads, with the review settings and the policy file of its config | all of the above |
| `crates/testkit` | fakes of the ports, in-process servers, test runtimes, and the transport probe that Go tests drive through its standard input and output; a dev-dependency only | all of the above |
| `internal/rs-observability` | the Rust observability library | none of the others |

## States & lifecycle

### Session residencies and thread tasks

The registry task (`SessionRegistry`, `crates/core`) owns every Session this
process holds in memory. One load of a Session is one residency: a number of
its own, the binding it was loaded under, its Session Scope and its Session
task. Each thread of a resident Session is a task of that Scope with a queue
of its own:

```text
registry task
  -> residency (binding, Session Scope) -> Session task: installed config, machine table
       -> thread task A -> queue A
       -> thread task B -> queue B
```

A residency takes one of the process's places (`TETRAL_RUNTIME_CAPACITY`)
from the start of its load until its Scope has drained: one that has left the
registry and still drains keeps its place, so no other Session loads beside
work that has not stopped. The one exception is a later binding of the same
Session, which takes the place over at once. A residency ends
by a `CleanupSession` for its binding, by a delivery under a later binding of
its Session, by an `absent` answer of the binding check, or by a failed load
or a defect of its task. `ApplyRuntimeConfig` is taken by the Session task in
the order of its messages and replaces the installed configuration whole. The
order of deliveries is Agent Controller's (`delivery`).

A thread task runs one turn at a time (`crates/core/README.md`, Thread
level): it starts the run, stores the prompt once, tells the model what
changed since the prompt was stored, commits the inputs that started the run,
asks the model through the Gateway and stores the reply as it arrives, ends the request
and goes idle. A message, a mail or a rejection that arrives meanwhile is
committed before the run's next model request and read by it; a reply is never
cut for one, and a run whose reply named no tool asks once more when one waits,
except in a sub-agent's thread, where a mail alone starts the next run
([Inputs that join an open run](crates/core/README.md#inputs-that-join-an-open-run)).
Each of those steps is a durable write that
Agent Controller answers before the task changes what it holds, and each
write's identity is derived from stored facts, so the same turn run again
names the same writes. A thread that cannot tell whether a write landed leaves
memory and is loaded again; nothing it held is the truth but the inputs it
had answered as accepted, which the loaded thread reads, in its open run or
in the next, with no further delivery. A load that fails for a cause that may
pass is asked again by the Runtime itself, so the turn goes on with no further
input.

```text
delivered input
  -> run start -> prompt (once per thread) -> notices -> input commits
  -> model request start -> binding token -> Gateway stream
       -> thinking / text blocks, written as they arrive
  -> request end: completed | retry (wait, ask again) | failed
       -> results of calls, inputs that joined the run -> input commits
          -> the next model request of the same run
  -> idle (end_turn | retries_exhausted), or one termination of the thread
```

A run that rests `requires_action` leaves a message that arrived before the
rest unread until the client has answered every call: the message stays
accepted, starts no run of its own, and is read after the calls' results. The
Session is not released from its Runtime while it waits, since an accepted
input is still owed. A message sent during the rest never reaches the Runtime:
Entry answers it `409` while a call waits for its answer.

The context a model is sent is built from what durable ACKs confirmed, outside
the turn state machine. A model Request ID identifies the provider attempt, an
Event ID identifies a durable lifecycle fact, and a Runtime write ID
(`WriteId`) identifies one in-flight idempotent write. A write ID may live in
the stack-local operation and Agent Controller receipt, but never in that
context, provider history, Tool payloads or a later turn.

### Durable-ACK gates

Durable ACKs gate every hot-state mutation; Agent Controller calls that gate durable
state are awaited, never detached background work.

| RPC | Hot mutation it gates |
| --- | --- |
| `CommitInputs` | apply the caller-held accepted-input context drafts at the Agent Controller-assigned sequences after the committed result (including idempotent replay) |
| `WriteEvent` | apply the closed event result and its optional Assistant context append; open or resolve pending waits |
| `WriteRequestEnd` | validate current custody, append any trailing reasoning, and acknowledge the durable request outcome; committed Assistant content stays addressable for pending tools. An interrupt during an open provider request also applies the identity-matched input commit returned by the same transaction before acknowledging the interrupt; only then close the request turn |
| `FinishIdle` | enter local idle (after status) |
| `CommitRuntimeTermination` | under the current durable-turn identity, persist loop-authored current-thread cancellations and any abnormal child completion envelope; apply the closed termination result before removing pending tools or releasing the turn |

An active interrupt also closes any still-open recovered Request before its
control receipt and idle transition. Outstanding failed-run writes join before
this fallback starts. The same joined-End application gates the idle and active
paths; a stale result stops further writes, and a committed result that cannot
be applied evicts the invalid resident projection for cold reconstruction.
Already-closed requests do not receive a second End.

A cold load is `LoadContext`: the thread's stored entries, its open requests,
the latest ended and completed ones, its waiting and machine calls and its
inputs. How a loaded thread runs, takes an interrupt and answers a stale one is
the [core crate's thread level](crates/core/README.md#thread-level).

### Compaction

A thread's window is fixed when its Session starts: the Agent's
`context_window_tokens`, or the model's default (258,000 for `openai/*`,
400,000 for any other model whose catalog window reaches 1,000,000, the
catalog window otherwise), as Gateway's `DescribeModelLimits` and the Session's
configuration give it. The ceiling is the window less the larger of a tenth of
it and 16,000 tokens. Before each model request the thread estimates its
request: the input tokens that the last completed request reported, and a
quarter of the bytes of every entry after it (1,500 for an image, 2,000 for a
document).

- **Background.** At 85% of the ceiling, below the ceiling itself, the thread
  starts a summary request beside its model request: the same segments, tools
  and history, with the summary prompt appended. It does not when
  `TETRAL_RUNTIME_COMPACTION_BACKGROUND` is false, for a reviewer, while a tool
  call is open, or after two counted background failures. `StoreSummary`
  stores the reply; the thread swaps it in right before its next model
  request. A reply without the template is asked again once with a
  reminder; when the answer to the first reply's record is lost, no
  reminder is sent and the record is sent again before the next request as
  a counted failure. A summary whose kept part, rendered as the one text the
  checkpoint holds, blank lines between entries included, counts more than
  60,000 tokens, or more than a quarter of the ceiling, is voided with nothing
  counted; `entry_changed` and a failed rebuild count one failure each.
- **Synchronous.** At the ceiling, or when the provider rejected the request
  as too long, the turn waits for a summary. The kept part is the newest
  entries whose rendered text stays within 20,000 tokens, or a quarter of the
  ceiling when that is less; the newest entry is always kept. The request
  holds the whole history when it fits, the history without the kept part
  when that fits, and otherwise a transcript with no tools in which the
  oldest rounds go first from whole to results clipped to 2,000 characters,
  to results left out, to the user's text alone clipped to 2,000 characters,
  and out. A rejection as too long shortens it to 85%, 70%, 50% and
  35% of its limit. A reply without the template is asked again once with a
  reminder. A retried summary counts against the compaction budget. The
  summary request counts the inputs its run took at its start and no input
  that waits to join the run. Once the summary is swapped in, the run commits
  its own inputs and the waiting ones after the checkpoint, in their order, so
  its next request holds them; one that is delivered again only after a
  Runtime was lost joins the request after that. An interrupt before the
  commit acts on these inputs as on any uncommitted one. A turn that a summary
  request ends, also by a second `entry_changed` swap, ends with exactly the
  inputs that request counted, and a message, a mail or a rejection that
  waited beside it is neither stored nor marked by that failure: it starts the
  next run. A message or a mail that joined the run, and the end of a script
  that the Runtime watched, are not summarized before a completed request has
  read them. The run that swapped a
  synchronous summary in, until a request of it completes, does not check
  the ceiling again and ends a request rejected as too long: the
  conversation cannot be shortened. Any other run, also the one after a
  run interrupted between its swap and its first request, checks the
  ceiling and compacts again.
- **Checkpoint.** `CommitCompaction` writes one `compaction` entry: the
  summary, then the kept entries rendered whole inside `<recent-context>`. A
  forked child's first compaction may cover its copied parent turns and
  consumes the copied prefix.

Every compaction write is keyed by its model request, so a write sent again is
answered `duplicate`, and a thread that is loaded acts on what is stored: a
stored summary is swapped in, an open summary request is ended by the loss
repair, and a counted failure is read from the thread row.

## Seams

### Provider boundary (via Gateway)

Runtime never speaks a provider dialect. It assembles a provider-neutral
`ProviderRequest` and consumes a normalized `ProviderStreamEvent` stream;
Gateway owns all provider lowering and credential injection.

- Interface: the Runtime's Gateway client streams one provider request over
  `ProviderGatewayService`; stream validation and normalization reject any
  malformed or misidentified `ProviderStreamEvent`.
- Gateway resource failures preserve `provider_stream_limit_exceeded`, status
  and message through normalization. They are fatal and nonretryable; existing
  Tool custody and settlement still follow the committed Request End.
- System-segment composition (assembly order): the platform base prompt, the
  agent's create-time `system` text when it has one, the Session's drives when
  it binds any (each with its access, its memory and Skills folders and its
  memory instructions, read from Agent Controller), and the Session's
  computers (each an ephemeral sandbox, a persistent machine or a persistent
  container with its working directory, its networking unless it is a
  container, and whether its commands run in a sandbox, and for each bound
  drive the paths that are not on that computer). The segments are stored once per
  thread and sent unchanged in every later request until a compaction of the
  thread builds them again from the Session's current drives and computers;
  a change in between is told as a notice in the history. Reviewer
  requests carry base + reviewer policy only (the Session's
  `reviewer_instructions` in place of the policy when it has them); a summary request carries the
  segments of the request it summarizes.
- Lifecycle: a provider request begins at the `span.model_request_start` ACK; before
  that ACK no request end is owed. After it, every terminal success, provider
  error, cancellation, or repairable failure closes with `WriteRequestEnd`.

Invariants a replacement must preserve:

- `ProviderRequest.tools[]` carries definitions only — no route kind, RPC names,
  formatter identity, permission policy, or credentials.
- Runtime removes an unresolved Tool Call from inherited child-prefix context
  before provider projection while retaining safe text and reasoning siblings.
  A local in-progress request may retain its pending Tool Call; a terminal Tool
  Result remains paired only by `modelToolCallId`.
- Runtime places a tool result in hot conversation context from the stored
  result the Agent Controller answers, for a settlement and for an interrupt's
  closed calls alike, so the hot context and a later load hold the same result.
- Gateway output contract v2 carries RPC-scoped identity and consecutive frame
  sequences. Runtime accepts ThinkingStarted, TextComplete, ReasoningComplete,
  ToolCallComplete, and the existing terminal/attachment events. Retired fragment
  enums are rejected. Completed text/thinking event IDs are globally unique;
  provider part IDs are unique within their content kind.
- A validated terminal is held until the Gateway gRPC stream reaches normal
  EOF. Runtime adapts grpc-js through a Web reader and owns one typed completion
  latch; EOF without a terminal, transport failure after a terminal, consumer
  cancellation, or expiry of the request timeout plus the fixed 10-second
  transport-completion allowance cannot be mistaken for success. Every
  non-EOF exit cancels the reader and generated call before the latch settles.
- Each ToolCallComplete reserves one provider-ordered semantic position. Its
  durable Tool Use ACK installs a reference in activeTools. After permit/token
  waits, every fresh or recovered execution revalidates that reference and reads
  the canonical committed call before accepting or executing the tool.
- The next request cannot start until the stream is terminal, the request end is
  ACKed, and every committed Tool Use has reached its existing settlement owner.
  A failed attempt's text remains durable audit history but is excluded from all
  later provider requests. Runtime normalizes abnormal requests to exact retained
  Tool calls/results and associated reasoning, and withholds that whole message
  from history while any retained tool is pending. Successful End makes the same
  message eligible without relocating content. Tool settlement appends to its
  exact registered message and applies the terminal fact before releasing work.
- The Runtime is the only retry driver. The accepted Request End reschedule receipt
  carries the attempt and Agent Controller-effective deadline through hot or cold recovery;
  Runtime waits only the remaining deadline and re-issues exactly one request
  rebuilt from eligible committed context. The durable attempt seeds the next
  proposal, so a lost Runtime cannot reset the budget. The budget belongs to
  one reply: the commit of a completed Request End sets the attempt back to
  zero, in the thread's row and in memory, and the turn's next request has all
  its retries and the first delay again. Nothing else within a turn renews it:
  not a new Model Request ID, a partial reply, a summary of the conversation,
  a reply of another thread or a new Runtime. A turn of many requests can so be
  retried more often than the budget of one. A summary has a budget of its own,
  `compaction_attempts`, which counts over the whole turn.
- The reviewer model and provider credentials are platform-owned; Gateway injects
  credentials but never chooses or replaces the model.
- An image or document of a user message goes into every request as a
  reference at its place in that message (`ProviderMediaRef`: the attachment
  reference and its type). The Runtime holds and sends no media bytes and
  applies no media limit; the Gateway reads the bytes and applies the model's
  limits.

### Built-in tools

The Runtime offers the model four tools that act on a computer,
`exec_command`, `write_stdin`, `edit` and `view_image`, each when the config
of the thread's agent enables it. It runs none of them itself: a call is admitted to Agent Controller, which sends it
to the computer the call names, and the Runtime waits for the call's end and
settles its result. How a call is judged, which sandbox policy it carries,
in which order calls start and how a command left running is reached and
ended is written in [the core's README](crates/core/README.md#tool-calls);
the calls to Agent Controller are in
[the ports' README](crates/ports/README.md#agent-controller).

Invariants a replacement must preserve:

- A call is judged once, at its declaration, and the stored judgement holds
  through every config change and every load.
- Every declared call ends with exactly one result, and the model is asked
  again only when no declared call lacks one.
- A call is admitted under its tool-use event, so an admission sent twice
  runs once, and a call found admitted at a load is only awaited.
- An `edit` runs alone on its thread, whenever it was allowed. The calls of
  a thread start in the order the Runtime learned that each may run: at its
  declaration, or at the commit of the answer that allows it. The calls a
  load finds free to run start in the order the model named them.
- A run asks the model only for what the model has not seen: an input, a
  retry it owes, a tool result or a notice. A developer's answer to a call
  that already has its result starts no model request.
- A call on an ephemeral sandbox or a persistent container carries the open
  policy, whatever it asks, and a call leaves a persistent machine's baseline
  only with a developer's allow or an automatic review's allow.
- A reply is read to its end whatever holds back its storing, and its blocks
  are stored in the order the model said them. The stream's time limit ends
  no write, no settlement and no review.
- A thread awaits one review at a time, asked after every earlier call of
  the thread has its result. A review that a started call, an interrupt, a
  failure that ends the thread or the thread's leaving ended decides
  nothing, whenever its answer comes.
- A fault of the engine gives its call the result `The tool call was not
  executed.`; the fault's cause is only in the `tool.dispatch_fault` record.

`crates/testkit/tests/tool_call_mixes.rs` runs seeded mixes of calls,
answers, ends, faults, interrupts, config changes and restarts against these
invariants on a paused clock. It keeps the calls the model makes apart from
what the Runtime stores: each call of a reply the model finished holds one
declaration and one result before the model is asked again and when the
thread rests, unless an interrupt or a cold load came first, and a call to a
computer the session lacked when the call was judged, by an enabled tool, is
refused as `Unknown computer_id <id>: it is not one of this session's
computers.` and reaches no machine. `TETRAL_CHAOS_SEED` sets the seed,
`TETRAL_TOOL_MIX_GROUPS` the number of mixes and `TETRAL_TOOL_MIX_GROUP`
replays one; a failure prints all three. Without `TETRAL_CHAOS_SEED` it runs
its two own seeds, the second of which once found a call whose computer a
configuration change removed while its review waited, and the cells to reach
are counted over both, that call's cell among them. Each run writes the
states it reached to `target/tmp/tool-call-mix-cells.json`.

Three more seeded tests on a paused clock take the same seed and, on their
own seed, fail when a state they must reach was reached by no mix:

| Test | What it mixes | Its variables | Its report |
| --- | --- | --- | --- |
| `crates/testkit/tests/reply_stream_mixes.rs` | the shapes and ends of a reply, bursts of calls, replies of as many blocks as a request may hold and of one block more, held stores and settlements, reviews, approvals, interrupts, failures and a thread read again | `TETRAL_REPLY_MIX_GROUPS`, `TETRAL_REPLY_MIX_GROUP` | `target/tmp/reply-stream-mix-cells.json` |
| `crates/testkit/tests/sub_agent_mixes.rs` | the seven sub-agent tools, closes and reopenings, mail, lost answers, approvals that wait on several threads (given in memory and read with the thread), drive reports for the parent and for children, a message and two interrupts in a row for a parent at work, and commands that end after the close of their child | `TETRAL_SUB_AGENT_MIX_GROUPS`, `TETRAL_SUB_AGENT_MIX_GROUP` | `target/tmp/sub-agent-mix-cells.json` |
| `crates/testkit/tests/review_mixes.rs` | the reviews of a main thread and of a sub-agent thread at once: each answer of a reviewer (an allow, an allow in a code fence, a denial, what is no JSON, fields that are no decision, nothing, a failed request), a deadline, up to two read-only commands with each admission and end, one of them on a computer that is offline, a place beside the trunk, a record whose receipt is withheld, also past the deadline of its write, which is then awaited again, lost, or late past the write's deadline, a cleanup whose answer is withheld while time and the idle time pass, each such cleanup watched by itself for an attempt that is still live, an approval or a denial of an earlier call, messages of three sizes listed within 1,000 bytes, a read of the listed messages whose answer is withheld while up to five messages are stored before or after what it is given and delivered before or after its answer and while the main thread asks to run and reads the list in turn, mail between the threads, a withdrawn message, a change of the policy file, the limit of denials, a reply that ends its thread in or outside a review, the idle time and a restart; a message or a mail counts once a later request reads it | `TETRAL_REVIEW_MIX_GROUPS`, `TETRAL_REVIEW_MIX_GROUP` | `target/tmp/review-mix-cells.json` |

The four seeded tests run their groups on one worker for each core
(`crates/testkit/src/mix_groups.rs`). A group's dice come from the seed and
the group's number alone, each worker has its own telemetry and its own
folder, and the counts of the workers are added: a run reaches the same
states and names the same first failing group on any number of cores.

The review mix judges each group by what is stored and by what the reviewers
are asked, and by nothing the Runtime holds in memory: every declared denial
of an automatic review counts once in its run and a run that holds as many
as a run may is asked no further review; a review that failed, passed its deadline or was ended leaves
what the trunk kept as it was; a review that was ended or whose record alone
was written counts nothing; no call of a thread is at a computer while its
review is asked; a review is given the messages that a read of what is stored
would list at that moment; at rest nothing is open, and rest is judged only after the
Runtime has heard the answer of each cleanup of a trunk's command (an answer given to
an attempt the Runtime had already dropped is not heard, and the mix waits for the
Runtime to ask again); a thread that left memory starts
its next review with nothing kept. Its report lists each state and event it
reached, each one it can never reach with the reason, and the seed.

`crates/testkit/tests/summary_states.rs` takes a thread's summary through
400,000 seeded events and fails when one leaves the table
`crates/testkit/testdata/compaction.states.json` or, on its own seed, a
transition of the table is reached by none. It writes the seed and how often each transition was
reached to `target/tmp/summary-state-transitions.json`.

Each of these five tests runs its own seeds, the same in every run, when
`TETRAL_CHAOS_SEED` is not set, and only the seed it holds when it is. Every
run holds each group to every rule. Only a run of all the groups on the
test's own seeds judges what was reached: whether one seed reaches a state is
a matter of its dice, and the own seeds, which each pull request runs, prove
every state. Each report says whether it was judged (`coverage_judged`). The
reply mix gives its first six groups the replies of as many blocks as a
request may hold, of those that then end the thread and of one block more,
each behind a held store and behind an awaited review, so every run of six
groups or more makes all six.

### Sub-agent host

A sub-agent is a thread of the same Session with the role `subagent`: it
runs the same thread task and the same turn as the main thread, under its
own thread ID. Its rows, its mailbox and its status are Agent Controller's;
the Runtime keeps nothing about a child beyond the call that is in progress.

The main thread of a Session whose config lists an agent or allows inline
agents is offered seven more tools: `spawn_agent`, `send_message`,
`wait_agent`, `interrupt_agent`, `close_agent`, `resume_agent` and
`list_agents`. A child is offered none of them, and a call of one by a child
gets the result `Agent depth limit reached. Solve the task yourself.`. How
each call is checked and what its result says is written in
[the core's README](crates/core/README.md#sub-agent-calls); the calls to
Agent Controller are in
[the ports' README](crates/ports/README.md#agent-controller).

Invariants a replacement must preserve:

- The six tools that change or wait for a child run alone on the calling
  thread, in the order the model named them; `list_agents` runs beside other
  calls.
- A call names its child by `task_name`, and the Runtime reads the parent's
  children from Agent Controller for every call. A name that is taken, or a
  name that no child has, is refused in words before any change is asked.
- `spawn_agent` sends the child's agent, its opening prompt and the
  sequences of the parent's entries that `fork_turns` selects, all of them
  before the reply that holds the call. Agent Controller creates the child,
  its copy of those entries, its opening mail and the call's result in one
  transaction; `send_message` stores its mail and its result the same way.
  A prompt or a message of white space only is refused when the call is
  judged, so Agent Controller is not asked; every other text is sent as the
  model wrote it, with the white space and the newlines at its ends.
- A write that stores a call's result is sent by the thread's task, in turn
  with its other writes, so the parts of a reply stand in memory in the order
  in which they were stored.
- `wait_agent` first takes its place among those woken when a child's turn
  ends in this Runtime and only then reads the child, so a turn that ends
  between the two is not missed. `timeout_ms` is counted on the Runtime's
  clock. The result for a child whose run failed is one fixed sentence, and
  the mail of a terminated child is not copied into a result.
- `interrupt_agent` and `close_agent` are admitted once under the call's
  event and then waited for without a time limit; the result states what the
  child did. `resume_agent` reopens a closed child within the limit of open
  children.
- A thread that is read again asks Agent Controller to settle each open
  call of `spawn_agent`, `send_message`, `interrupt_agent`, `close_agent` and
  `resume_agent`, and runs each open `wait_agent` and `list_agents` again.
- Each thread runs the config of its agent: the main thread the Session's, a
  child of a listed agent that agent's model, system prompt and tools, and
  an inline child or a copy of the main agent the Session's with the child's
  own system prompt where it has one. No child's config offers sub-agents.
- A child tells its parent the end of each run: the write that makes it
  idle carries one mail with its last answer, or with the fixed sentence of a
  failed run. An idle that waits for a developer's answer carries none.

### Scripts

A thread is offered two more tools, `execute` and `wait`, when the config of
its agent enables a tool of a computer, offers sub-agents, lists a custom tool
or has an MCP source (`Toolbox::offers_scripts`). `execute` runs JavaScript in
the script host, and the script calls the thread's other tools; `wait` waits
on a script that still runs. A call of either is allowed whenever its input
fits its schema, refused `Invalid input for <tool>: <reason>` when it does
not, and refused `tool not available` when the config offers no scripts. How
a script's calls are named, judged, reviewed and run is written in
[the core's README](crates/core/README.md#tools-of-a-script); the calls to
the script host, Agent Controller and the MCP Connector are in
[the ports' README](crates/ports/README.md#scripts).

| Tool | Input | Default and bound |
| --- | --- | --- |
| `execute` | `code`, required: the JavaScript source | none |
| `execute` | `yield_time_ms`: how long the script runs before the call is answered | `TETRAL_RUNTIME_CODE_MODE_YIELD_TIME_MS` (10,000); at least 0, and a longer time is cut to `TETRAL_RUNTIME_CODE_MODE_MAX_YIELD_TIME_MS` (300,000) |
| `execute` | `max_output_tokens`: the budget of the result's text | `TETRAL_RUNTIME_CODE_MODE_MAX_OUTPUT_TOKENS` (10,000); at least 1 |
| `wait` | `cell_id`, required: the cell a result named | none |
| `wait` | `yield_time_ms` | as for `execute` |
| `wait` | `max_tokens` | as `max_output_tokens` |
| `wait` | `terminate`: `true` ends the script | false |

The defaults are written into the two descriptions
(`assets/tool-definitions.json`), with `TETRAL_RUNTIME_CODE_MODE_SEARCH_LIMIT`
(8) as the default `limit` of `tools.tool_search()`; a default yield time
longer than the longest is a configuration error. The description of
`execute` also names the globals the script host gives a script (`text`,
`image`, `store`, `load`, `setTimeout`, `clearTimeout`, `yield_control` and
`exit`), which the host runs, and `tools.tool_search`, which the Runtime
answers. The global `search` that earlier descriptions named is answered as
`tools.tool_search` is and no description names it
([the script host](../script-host/README.md#what-the-patch-changes-in-the-host)).

The description of `execute` declares the tools a script can call, each with
its whole description and its signature, in at most 64,000 bytes; in a window
whose ceiling is a smaller number of tokens, the declarations take at most
that number of bytes. A tool that does not fit is left out whole, and its
source gets a line that tells how to search it
([tools of a script](crates/core/README.md#tools-of-a-script)).

A tool's signature, in the description and in what `tools.tool_search`
returns, is the types read from the tool's schemas
(`tools/script_catalog.rs`): a `$ref` into the same schema is followed,
anything below twelve levels is `unknown`, a property's description is a `//`
comment above it, and the `minimum` and `maximum` of a number of the input
follow its type as a comment. Alternatives (`anyOf`, `oneOf`, an `enum`, a
list of types) that read as one type are written once, and only what is
written counts toward the length. A signature is rendered within 16,384
bytes: one that needs more is rendered without the properties' descriptions,
and one that still needs more, as one whose properties each refer back to it,
is shown as `<path>(input: unknown): Promise<unknown>`. One rendering reads
at most eight times that length (`MOST_RENDERED`), alternatives it then drops
included, and past it the signature is also the one with `unknown`. A tool
whose path leaves no room for even that signature is declared nowhere in the
description, and `tools.tool_search` returns it with its whole path and the
signature `(input: unknown): Promise<unknown>`.

The life of a script (`crates/core/src/thread/scripts.rs`):

- **Start.** The Runtime gives each allowed `execute` a fresh execution ID in
  its declaration, and Agent Controller stores the script as `running` with
  that declaration. The first `execute` of a thread opens the thread's session
  on the script host; every later script of the thread runs in that session
  for as long as the session lasts, so a value saved with `store()` is there
  for the next script.
- **First part.** The script runs until it ends or until its yield time
  passes, and the call's result is then written. Its first text is
  `<status>\nWall time <seconds, one decimal> seconds\nOutput:\n`, the time
  counted from the start of the call; the texts and images the script gave
  follow in their order, empty texts left out, and a failed script's last
  text is `Script error:\n<message>`. The texts after the first are cut to 4
  bytes a token of the budget: the first and last halves of what is allowed stay,
  the first kept text starts with `Warning: truncated output (original token
  count: <n>)\n` and the cut is marked `…<n> tokens truncated…`; an image
  counts nothing (`tools/script_result.rs`). A result shows at most 32 images,
  the first the script gave, whether or not each is found, and the others are
  never looked up (`tools/script_output.rs`). The Runtime counts them in one
  text of its own that ends the result, after the script's error too:
  `[<n> image(s) omitted: output limit reached]`. It is written after the cut,
  so the budget is not spent on it and keeps the same ends of the output as
  without it. The budget is
  the Runtime's only bound of the text. Agent Controller, which stores the
  result, stores no more than 524,288 bytes of text: it measures the result as it will be stored, with
  the status line, the drive sync block and the call list, and when that is
  over the bound it cuts the script's output around one
  `…<n> tokens truncated…` and keeps the status line, every image and every
  text it wrote itself, a `[image not found]` in its place among them, so a
  result that fits is stored whole and no result is refused for its size. The
  Runtime states its own cut with the result (`ScriptResult.cut`, sent as
  `script_output_cut`: the text that holds the mark, the mark's offset, the
  bytes it stands for and, as `warning_bytes`, the length of the warning line
  it wrote before the output), and an output the budget already cut and that
  is still over the bound is cut around that mark and keeps one mark, which
  counts what both cuts left out of the script's output; the warning is kept
  whole and is counted in neither. The texts
  are the script's own data: Agent Controller
  does not hold them to the diagnostic-text check it applies to the error
  text of another tool's result.
- **Running.** A result that leaves the script running names its cell. The
  number is the Runtime's own: it counts the scripts of a thread from 1, in
  the order it starts them, for as long as it holds the thread in memory, and
  goes on counting when a script host that was lost is replaced by a new one.
  A script begun on the new host is so never told under the number of a
  script the model has not yet been told has stopped. A thread read again
  counts from 1: none of the scripts it had runs on, and the model is told
  of each that it had left running before it is asked again. The number the
  host gave the cell stays between the Runtime and the host. While
  a call of the thread waits for its client, such a result is held, and it is
  written once nothing waits for the client. A turn waits for every first
  part and every `wait` in flight before it rests, except when a call of its
  scripts waits for its client, no call of its scripts runs or waits for its
  review, and the turn runs no call but those first parts and `wait`s: it
  then rests `requires_action` with them still in flight. A user's message
  that waits to join the run makes each first part and each `wait` in flight
  yield at once, unless a call of the thread waits for its client. A turn that rests
  `requires_action` keeps its scripts running: their calls go on and their
  news is taken while the thread rests.
- **Wait.** A `wait` names a cell whose script the last result left running.
  It waits up to its yield time and is answered as `execute` is, with what
  the script gave since the last answer; with `terminate: true` it asks the
  host to end the script instead. A `wait` for a cell that no script of the
  thread holds in memory, or whose script is in another `execute` or `wait`
  at that moment, is answered `Script failed` with `Script error:\nNo script
  with cell ID <n> is running.`, an error result.

- **Watched.** A script that a user's message made yield last goes on when the
  model then answers in text alone: the run stays open, and the Runtime
  observes the script in the model's place with a `Wait` of the longest yield
  time that belongs to no call. When that time passes or the script yields by
  itself, the Runtime keeps what the script gave and observes it again at once, so
  that two scripts which end one after the other are read by one request. It
  does not observe again while a call of the thread waits for its client or a
  user's message waits to be read; a message makes a watched script yield as
  it does an `execute`, and once the model has read it the choice is the
  model's again. A `wait` of the model takes over what the Runtime kept, also
  when that `wait` leaves the script running, and a script whose last `wait`
  ran to its yield time ends with its turn as any other. The end of a watched
  script is stored by `SettleScriptCompletion` and read by the run's next
  request as a `runtime_notification` under the key
  `script_completed:<execution ID>`: `Script with cell ID <n> completed`,
  `failed` or `terminated` with the time since the Runtime began to watch,
  then its texts and images, its drive sync and, when it did not complete, the
  list of its calls. While the thread rests `requires_action` such an end is
  stored and starts no run. What the Runtime keeps of a watched script is
  bounded (`tools/script_output.rs`): the first and the last 262,144 bytes of
  its text, 32 images, and one report of its drive sync with at most 100
  entries of a list in 65,536 bytes; the count of what was cut goes on past
  that, one warning and one mark tell it, and `[<n> image(s) omitted: output
  limit reached]` counts the images. The 32 images are one allowance for all
  that is told at once, as in every result of a script: an end, or a `wait` of
  the model that takes over a watched script, holds the images that were kept
  and then those the script gave last, until there are 32. The next result has
  an allowance of its own. An image reference longer than the 128 bytes of an
  identifier is dropped when it arrives and is read as `[image not found]`. What
  is kept is in memory only: it is lost with the Runtime, and the notice of the lost script lists its calls.

| A result begins | When |
| --- | --- |
| `Script completed` | the script ended |
| `Script failed` | the script threw, an error result; also the result of a call that could not run its script: `The script could not be started and did not run. You may retry with a fresh execute call.` when the thread's session cannot be opened, `The script is larger than a script can be.` when the `execute` request passes 64 MiB |
| `Script running with cell ID <n>` | its yield time passed, or a user's message arrived, while it runs; `<n>` is the `cell_id` for `wait` |
| `Script terminated` | a `wait` with `terminate: true` ended it |

Agent Controller adds to a result that ends a script and begins `Script
failed` or `Script terminated` the list of the script's calls, when it made
any, and to any script result the drive sync that the Runtime merged from the
script's calls
([runtimecontrol](../../internal/runtimecontrol/README.md#scripts-scriptgo)).

What ends a script, and what the model then reads:

| End | What the Runtime does | What the model reads |
| --- | --- | --- |
| its own end: completed, failed, or ended by a `wait` with `terminate` | writes the call's result with the script's state `ended`; Agent Controller closes the script with the cause `ended` | that result; no notice |
| its own end while the Runtime watches it | stores the end by `SettleScriptCompletion`, which closes the script with the cause `ended` and answers the entry it wrote; an answer that the script was closed before, or that its end is left to an interrupt while no turn runs, makes the thread leave memory and be read again | the entry `Script with cell ID <n> …`, once, in the same run's next request; no notice |
| the end of its turn (`end_turn`, `retries_exhausted`) while it runs, unless a user's message made it yield last and the turn ends in text alone | asks the host to terminate its cell, forgets it and calls `SettleLostScript` with the turn's end; the settlement returns the stored results of the script's `execute` and `wait`s, and on any the thread leaves memory and is read again before its turn closes | the notice, in the thread's next model request |
| an interrupt of the thread | closes the thread's host session, which ends all of the thread's scripts and drops what `store()` saved; Agent Controller's commit of the interrupt closes each running script with the cause `interrupt`, and its receipt carries the thread's notices | the notices, in the thread's next model request |
| the loss of the host session | records `script.session_ended`, forgets every script of the thread and calls `SettleLostScript` with the cause `lost` for each; a thread that takes no turn then leaves memory to be read again; the next `execute` opens a new session | the notice, before the thread's next model request |
| a hand-over of the thread | closes the host session and calls `SettleLostScript` with the cause `lost` for each script that runs, each one declared and not yet started and each one a load named as left to an interrupt | the notice, in the thread's next model request; with the thread's interrupt held and not committed, the result that interrupt's commit writes |
| a close made without the Runtime, as the archive of the thread | at its idle sweep a thread that holds a script and has an open call reads `ReadRunningScripts`; when a script it holds is no longer stored `running` it closes its host session and leaves memory to be read again; Agent Controller opens no run on an archived thread, whichever of the sweep and the loss of the host session comes first | what the close stored |
| the thread leaves memory, or the Runtime process is lost | keeps nothing: a script lives in the Runtime's memory and in the host only | the load of the thread closes each script still `running` with the cause `lost` and returns the thread's notices, which the thread tells before its next model request; the loss repair of a lost Runtime closes them the same way; neither closes a script of a thread whose interrupt is held and not committed |

The host session is lost when its streams end, when a call to the host fails
or passes its bound (an `execute` or a `wait` its yield time and 10 seconds,
any other call 10 seconds), when the host answers a `wait`, with or without
`terminate`, with no such cell, and when the host answered `NOT_FOUND` to a
call's result and an event of the host 10 seconds or more after that answer
finds the call neither cancelled nor its cell closed. A `SettleLostScript`
with the cause `lost` for a thread whose interrupt Agent Controller holds and has not committed is
answered as left to that interrupt, at a hand-over too: the Runtime writes
nothing and reads the thread again, the load names the script and its open
calls, which the thread holds as open, and the interrupt's commit closes the
script with its one result.

Agent Controller's closeout of a script voids each answer of a client or a
developer to one of its calls that no commit took, without naming it to the
Runtime. The Runtime therefore drops, each time a turn looks for work and
after an interrupt, every answer it holds outside a run that names a call
neither the thread nor one of its scripts still holds: it commits none of
them, since the commit of a voided input is answered as a lost scope.

A script closed before its `execute` was answered gets that call's result
from Agent Controller, `Script terminated` for a turn end or an interrupt and
`Script failed` for a loss, and no notice. A script whose `execute` was
answered running gets a notice: each open `wait` of its cell is answered
`Script failed` with `No script with cell ID <n> is running.`, and the model
reads one text that begins `Script with cell ID <n> is no longer running.`
followed by why it stopped and the list of its calls. The Runtime appends the
notice ahead of any other notice the thread owes, as a `runtime_notification`
entry under the key `script:<execution ID>`, and Agent Controller writes the
stored text into it and takes it once. The texts and the closeout of the
script's open calls are Agent Controller's
([runtimecontrol](../../internal/runtimecontrol/README.md#scripts-scriptgo)).

The calls of the thread's scripts have their own bounds: at most 64 of them
unanswered together, beyond which a call throws `Too many unanswered tool
calls in this script.` and the Runtime records `script.calls_over_limit`; at
most 64 run at once; a call of a script that has ended throws `cell is
closed`; a result whose answer to the host would pass 64 MiB reaches the
script as the thrown `The tool result is larger than a script can receive.`;
and a call whose input, as compact JSON, passes 4 MiB (4,194,304 bytes), the
most input Agent Controller stores for a call, throws `The tool input is
larger than a call of a script can carry.` before it is declared, so it writes
no event and stands in no call list.

The seam to the script host (`crates/ports/src/script_host.rs`): the Runtime
reaches it at `TETRAL_RUNTIME_SCRIPT_HOST_ADDR`, which it requires, over
`codex.code_mode.v1.CodeModeHost`. Every call carries the Runtime's role
token, `tetral-session-id` (the Engine Session) and `traceparent`, and frames
up to 64 MiB pass both ways. A thread holds at most one host session: it
opens it with the limits `max_yield_time_ms`
(`TETRAL_RUNTIME_CODE_MODE_MAX_YIELD_TIME_MS`) and `max_heap_size_bytes`
(`TETRAL_RUNTIME_CODE_MODE_MAX_HEAP_BYTES`, 268,435,456) and subscribes to the
session's tool calls, both within 10 seconds. While the session is open the
Runtime sends `grpc.health.v1.Health/Check` with the Engine Session every
`TETRAL_RUNTIME_SCRIPT_HOST_HEARTBEAT_MS` (30,000), each within 10 seconds and
with its answer unread, so that the host's peer clock does not run out while
a script waits
([the script host](../script-host/README.md#one-process-per-engine-session)).
A `wait` that fails is followed by a `CancelWait`. A user's message is
followed by one `YieldObservation` for each `execute`, each `wait` and each
observation of the Runtime's own in flight, named by its execution or its wait, within 10 seconds and with its
answer unread: the exchange it names returns as at the end of its yield time,
and an observation that has ended by then is left as it ended. A `wait` with
`terminate: true` is never asked to yield. A host that cannot be
reached fails the opening, so the `execute` is answered as a script that
could not be started; a Runtime built with no host (`ScriptHost::absent`)
answers every `execute` the same way.

Invariants a replacement must preserve:

- Every `execute` and `wait` ends with exactly one result: the Runtime's when
  the script ends, yields or cannot run, or the one Agent Controller writes
  when it closes the script first.
- A script is closed once. The first of its own ending result, its watched
  end, the commit of an interrupt, a `SettleLostScript`, a load, a loss repair, a release and a
  termination closes it; every later closeout finds it no longer running and
  changes nothing, and a result the Runtime writes later for a call the
  closeout answered is answered `duplicate` with the stored result.
- A script that ended after its `execute` was answered running is told to the
  model once: by the result of a `wait`, by the entry of its watched end, or,
  when anything else ended it, by its notice before the thread's next model
  request.
- An observation of the Runtime's own answers no call of the model, and Agent
  Controller refuses the end it tells while an `execute` or a `wait` of the
  script has no result.
- The Runtime settles no lost script of a thread whose interrupt is held and
  not committed; the interrupt's commit closes it.
- No result that leaves a script running is written while a call of the
  thread waits for its client.
- A loss of the host session ends every script of the thread together, and
  the thread's next script runs in a new session.

### Command boundary

The control caller is Agent Controller; the gateway and the tool connectors
have no control authority. Every call carries a role token, and only the `agent-controller`
role reaches a command method. Every method-specific request must select this
Runtime (`target_runtime_id` equal to its `TETRAL_RUNTIME_ID`) and its current
incarnation (`runtime_process_id`), carry a non-empty current binding id and a
non-zero binding generation; a mismatch is a retryable rejection, never a
processed command. Each Session in memory is one residency of the
Session. A residency holds the binding of the request that started its load
from the moment the load starts, and every request that meets it, loading or
resident, is checked against that binding in the same step that finds it: a
request of another binding is rejected as a binding mismatch, retryable,
neither waits on the load nor changes anything, and requests of the same
binding share the load. An answer a request earns from a residency may stand
for that residency, but it changes nothing of a residency that replaced it; a
request that finds its residency gone asks again and is checked against the
residency it then finds. Once a config update is answered no residency, the
residency's Session takes no further command and a later request meets the
Session as one that is not in memory. The Runtime queries no
database, terminates no public HTTP, and holds no
secret material.

AcceptNonStartingInput carries an input that never starts a run; Agent Controller
delivers it only to the Runtime that already holds the Session. For
input_kind machine_message its payload_json is
`{"change": "added" | "removed" | "replaced", "row": <the computer's Runtime row>}`.

AcceptInput hands a thread its input. A thread that is not in memory is cold
loaded first, once for every delivery that waits for it: `LoadContext`, then
`ReadInputContent` until no continuation remains, with every entry part and
row range joined before the thread takes anything. The thread takes from the
load each row a Runtime accepted, and each other row whose widest command fits one
delivery, up to the first that does not. A sub-agent also queues each
`replaced` machine message the load gives it whose key its history does not
hold, whatever the row's state, a dead-lettered or cancelled row included; it
neither hands such a row back nor waits for a delivery of it. The main thread
leaves a row in an end state out, as every thread does for every other
input. The answer is `accepted` once the
thread holds the input, `duplicate` for an input it holds or has committed,
and `IDENTITY_CONFLICT` for other content under the key. A failed load answers
`CONTEXT_LOAD_FAILED`: not retryable when the Runtime finds the answers cannot be
a load or the config does not parse, retryable for every failure a call of
the load returns. A Session the Runtime cannot hold is refused with
`RESOURCE_EXHAUSTED` (`local runtime capacity exceeded`) before any load; a
thread whose 64 places for deliveries stay taken until the request's
`grpc-timeout` answers `DEADLINE_EXCEEDED` (`thread command queue is full`),
and the delivery has no later effect. A delivery that a thread closed for a
cleanup keeps waiting still holds its place, so a closed thread holds at most
64 of them; the cleanup's own commands to the thread take no place; a
delivery that finds its Session gone asks readiness again, unless the Session
left for its deletion: a delivery that waited for one of its threads, to load
or to take the input, or whose command a thread held, then answers
`CONTEXT_LOAD_FAILED`, retryable, and calls Agent Controller no more. Only a thread that
fails with no deletion answers `INTERNAL`. A delivery that arrives after the
deletion is a new request.

Each thread runs its agent's config, taken from the config its Session has
installed, not from the config its own load carries. A finished load first
asks the Session to publish the thread: the Session makes it resident and gives
it the config installed at that moment, and only then does the load hand the
thread to the deliveries that wait for it. Whenever `ApplyRuntimeConfig`
installs a newer generation, every resident thread replaces the config it
holds before the command is answered. Each thread holds the config of the
agent it runs as, derived from the Session's installed one
([Sub-agent host](#sub-agent-host)).

The port's commit of a control input that Agent Controller answers with a
`receipt_continuation` reads the receipt with `ReadInputContent` until no
continuation remains, and applies it only whole: every range must start where
the joined bytes end and state the same size and digest, the joined bytes must
have that size and that SHA-256 digest, and they must decode as the
application its request asks for. Anything else applies nothing; a `stale`
read answers the commit stale.

AcceptNonStartingInput loads nothing. A machine message changes the machine
table of a Session in memory and queues one notice in each main and sub-agent
thread in memory; a drive sync report reaches its thread when it is in memory.
A notice accepted while its thread is being read is held by the Session and
is in that thread when it starts, whether or not the read saw its row; when
the read fails the row stays `accepted` for the next read.
A queued notice starts no run. The next turn of its thread appends it to the
history, ahead of the input that started the run: a machine message in the
Runtime's words when it changes what the thread was told (and with no text
when it does not, which only commits its row), a drive sync report with the
text that Agent Controller renders from the stored report.
An input that meets the Session's own load waits for that load and is then
taken by the resident Session, so a load that answers with an older machine
table cannot undo it; a load that fails or is ended leaves the input
`accepted` for the next load to read. A Session with nothing in memory answers
`accepted` at once. A resident Session takes the input before the request's
`grpc-timeout` or not at all: one it has not taken by then answers
`DEADLINE_EXCEEDED` (`thread command queue is full`) and changes nothing, and
one whose load is still running then answers `DEADLINE_EXCEEDED` (`session
load outlasted the request deadline`), with the same effect.

`CleanupSession` is addressed by its binding and asks Agent Controller for
nothing. One that names the binding the Runtime holds for the Session ends
that residency whatever its threads hold: the entry leaves the registry, and
when the residency's Scope has drained its place is free for another Session
and the answer is `completed`. A first load still in flight is ended the
same way: each delivery that waits for it answers `CONTEXT_LOAD_FAILED`,
retryable, and the load's result can no longer bring the Session into memory.
One that names any other binding, or a Session with nothing in memory, ends
nothing and answers `completed`, after the Scopes of that same binding that
are still draining. The reason tells a resident Session's work why it stops:
`OPERATOR_REQUESTED` (a deleted Session) as deleted, `EXPIRED` as released.
The Runtime hands nothing back: Agent Controller returned what the binding
held to `queued` in the transaction that removed the binding. A cleanup is
never answered `SESSION_BUSY` or `BINDING_MISMATCH`.

A delivery under a later binding takes the Session over. `AcceptInput` whose
binding has a higher generation than the residency in memory first checks the
request's deadline, and one that has passed changes nothing. Otherwise it
ends the earlier residency as a release does and loads the Session under the
new binding without waiting for the earlier Scope to drain: the place passes
to the new residency and is counted once. `AcceptNonStartingInput` and `ApplyRuntimeConfig` under a later
binding load nothing and leave the earlier residency as it is: they answer
`accepted` and `no_residency`. A request under any other binding than the
held one or a later one answers `BINDING_MISMATCH`.

The binding check repairs a release the Runtime was never told of. At each
sweep (`TETRAL_RUNTIME_THREAD_SWEEP_INTERVAL_MS`) after its registration, a
Runtime that holds at least one residency, a loading one included, asks about
every binding it holds, 1,000 to a `CheckRuntimeBindings` call, one call after
the other; no round starts while one is out. A full call and its answer are
about 85 KB of the 4 MiB a message may be. An answer counts only whole: it
names each binding of its call, in the call's order, as `present` or
`absent`. A call that fails, times out or is answered otherwise ends the
round, and what the calls before it answered stands. After a round that ended
so, the next round's calls name half as many bindings, down to one, so that a
call too large to be answered in time does not keep the residencies behind it
from being asked about; a round that reaches the last residency sets the
number back to 1,000. A residency ends, as by
a cleanup, only when a whole answer says `absent` for its binding and the
residency is still the one the question was about.

### Process registration and shutdown

Each boot generates one incarnation ID and registers it with its gRPC address
(`TETRAL_RUNTIME_GRPC_ADDR`, where Agent Controller dials it) and its capacity
(`TETRAL_RUNTIME_CAPACITY`, the number of Sessions it may hold) after its owned
clients, Runtime Core and listeners are ready. A Agent Controller registration returns a
receipt and server-assigned order; an ACCEPTING report must commit before
`/ready` becomes ready. That first report supersedes an older boot and hands
back the Sessions it held, so an attempt that times out or finds Agent
Controller unavailable is sent again 100 ms after it ended, each attempt with
its own one second, until the registration's five seconds have passed. Reports
then repeat every report interval (two seconds) with a one-second timeout.
Agent Controller refuses a report from an incarnation whose last report is
older than the freshness limit (ten seconds) and retires it in that
transaction; that refusal, or any explicit stale-process rejection,
permanently fences this boot and makes the command shut down and exit nonzero,
without registering another identity. Startup rejection has the same
disposition. A late ACK cannot reopen shutdown admission. A newer boot with the
same `TETRAL_RUNTIME_ID` supersedes the old boot at its first accepting report;
old-incarnation commands, writes and reports are stale.

The gRPC server listens on `TETRAL_RUNTIME_GRPC_ADDR` and the HTTP server
(`/ready`, `/metrics`) on `TETRAL_RUNTIME_HTTP_ADDR`, both without encryption.
Agent Controller is at `TETRAL_AGENT_CONTROLLER_GRPC_ADDR` and Provider Gateway at
`TETRAL_PROVIDER_GATEWAY_GRPC_ADDR`. A failed cross-field check reports the keys
involved, never their values.

A termination signal (`SIGTERM` or `SIGINT`) starts the drain. The Runtime
stops being ready at once, so every later command is refused
(`FAILED_PRECONDITION`) and Agent Controller delivers it again under the next
binding. It then sends one `DRAINING` report. Agent Controller releases a
binding only for a process whose report of that phase has committed, so no
release is sent before the report commits; a report that does not commit ends
the command nonzero with every Session still bound, and Agent Controller's
loss repair takes them. While it drains, the Runtime keeps reporting
`DRAINING` at the report interval.

After the report each Session is handed over on its own. Its threads are
asked to yield: a thread that waits for input, or for the time before a
retry, rests at once; a thread inside a step ends that step first, which
means the model reply it is receiving is stored to its end with its run's
`idle`, a failed request is stored with its end, and a write that is out is
waited for, and the cleanup of a review of the thread is waited for until
the commands of its reviewer thread hold their results. A yielded thread
starts no run, no model request and no retry,
and takes no input that was queued behind the step. A thread still loading
is dropped and no thread is loaded. Once its threads rest, the Session's
binding is released (`ReleaseRuntimeBinding`, one operation ID per binding
generation, so a repeated release is the same operation) and the Session
leaves memory; Agent Controller answers with the handoff and, where the
thread owes work, owes a recovery under that handoff to the next binding
(`RecoverThread`). A release that Agent Controller refuses or that fails
leaves only that Session in memory, is recorded as
`runtime_binding_handoff_incomplete`, and never stops another Session's
release; a released one is recorded as `runtime_binding_handoff_committed`.
A Session that was still loading is released without waiting for its load.

The command ends zero when every Session was released, and nonzero when a
release was refused or failed and its Session was kept. The
drain has one deadline, `TETRAL_RUNTIME_DRAIN_TIMEOUT_MS` (default 45,000)
from the signal: a Session whose step has not ended by then is not
released, `shutdown_drain_timeout` is recorded, and the command ends
nonzero without claiming a handoff. Agent Controller then finds the process
lost and repairs its Sessions. A process that is killed takes the same
path.

Lifecycle controls are `TETRAL_RUNTIME_REPORT_INTERVAL_MS`,
`TETRAL_RUNTIME_PROCESS_FRESHNESS_MS` and `TETRAL_RUNTIME_DRAIN_TIMEOUT_MS`.
The register/report RPC controls are
`TETRAL_RUNTIME_REGISTER_TIMEOUT_MS` and `TETRAL_RUNTIME_REPORT_TIMEOUT_MS`;
report timeout must be shorter than interval, which must be shorter than
freshness. Session capacity defaults to 256.
`TETRAL_RUNTIME_THREAD_SWEEP_INTERVAL_MS` (default 60,000) is how often the
Runtime sweeps its threads from memory and checks its bindings with Agent
Controller, and `TETRAL_RUNTIME_THREAD_IDLE_MS`
(default 1,800,000) how long a thread with nothing pending stays after its
last activity; a swept thread is loaded again by its next input. A thread
that is idle that long with an open call of a script stays, and checks with
Agent Controller that its scripts still run (`ReadRunningScripts`), so the
cell of a script closed without it is ended within that time. A row that a
load brought and no delivery has yet handed to the thread is not pending in
it; what a review left on its reviewer thread is pending in the reviewed
thread until it is settled.

The exhaustive method policy in `agent-controller-method-policy.json` owns actual unary
deadlines: reads 30 seconds, durable waits 35 seconds, ordinary writes and
the binding check three seconds, registration/release five seconds, and
reports one second.
Two writes scale with what they store, each at most 30 seconds, or the
configured base if that is larger. `WriteEvent` scales with its encoded
request: three seconds plus two seconds per MiB. Small events keep about three
seconds; the largest legal `agent.message` (about 32 MiB encoded) gets the
30-second cap. `CommitInputs` scales with its encoded request and the messages
of the input it commits, measured as the Runtime holds them: three seconds
plus seven seconds per MiB. The Agent Controller stores one row for each block
of a message, so a message of many small blocks takes seconds to store. A
message that fills one delivery (4 MiB) gets the 30-second cap; a short
message, and an input that is no message and whose request is small, keep
about three seconds. The opening of a review carries its texts in the request,
so they count through it. A timed-out
attempt rolls back on the Agent Controller, so a retry cannot finish a write
that its deadline was too short for.
Each fixed method, `WriteEvent` and `CommitInputs` accept their
`TETRAL_AGENT_CONTROLLER_<METHOD>_TIMEOUT_MS` override; for the two that scale
it replaces the three-second base.
Attachment reads consume the provider request's remaining absolute deadline.
Parent cancellation and shutdown deadlines can shorten every budget. Named
receipt recovery repeats only the unchanged operation; generic unknown-outcome
retries and whole-turn drain are absent. The generated-method inventory and
policy projection must remain exhaustive when methods change.

The typed shutdown policy owns a separate final-settlement attempt maximum,
five seconds by default. At quiesce, clients receive both the current-step and
settlement boundaries. Current-step calls retain their method deadlines. After
the current-step boundary, each Agent Controller attempt clips to the configured final
maximum and remaining settlement time. An already retained current-step call
has at most that maximum remaining at the transition; its actual handle cancels
and callback joins before retry or client close. A two-second total settlement
window with the default five-second attempt maximum is valid: the shorter
shared window wins. Attempts cannot reset either phase or extend process grace.
`RunMcpTool` is outside this Agent Controller method policy: its execution budget
belongs to the MCP Connector's shared execution budget, so during quiesce they end with the Tool route abort at the current-step
deadline, and client close cancels and joins any remaining call.

Core ordinary writer and accepted-input consumers await the adapter's actual
transport result before retrying. The generated Agent Controller owner supplies parsed
method deadlines, cancels real RPC handles and joins callbacks; an expired shared
phase cannot dispatch another RPC. The existing retry owners retain three
attempts and 100/300 ms backoffs where allowed. Core does not race a second fixed
three-second timer against configured transport deadlines. Metadata preparation
precedes the generated RPC attempt; an earlier Core observation cannot discard a
healthy result or abandon the raw operation.

FinishIdle owns a durable closeout operation rather than an ordinary
short write. Retryable failures retain three attempts and 100/300 ms backoffs;
stale and deterministic rejection stop immediately. The settlement phase
deadline, set when shutdown begins, is the only outer bound: it cancels and
joins the actual unary call and stops retry. Outside drain no caller deadline
applies. The independent three-second failed-run memo observer never supplies
these operation controls; it may expire while the same raw FinishIdle remains
owned, and later observation rejoins that memo. Ordinary Core interruption also
retains non-abandonable closeout ownership until the actual callback joins.

Failed-run closeout is distinct: its existing three-second memo observation
window may expire while separately owned settlement continues. Later observers
rejoin the same memo work, and observer cancellation does not cancel transport.
The generic writer also serves the production reviewer failure host. Its abstract
promise-only adapter must own a bounded deadline and cancellation/join behavior;
an adapter that never settles keeps the reusable consumer pending. Executable
shutdown supplies the separate absolute exit bound while retaining required
dependencies until joined work completes.

The real Runtime handoff composition exercises independent held provider requests,
fresh placement after admission closes, exact original turn/tool/result context,
all-thread checkpoints, reviewer Read continuation and expiry, and authenticated
old-owner fences. Fault controls distinguish precommit rejection, committed lost
responses, selected process death, a restart under the same Runtime ID, and
simultaneous legal input/recovery binding owners. The restart kills and joins
the old process after its original Read has reached its external executor. A
fresh boot under the same Runtime ID retires the old incarnation, hands its
Sessions back, and the threads' recoveries rebind them; the new Core rejoins that same external execution and
consumes its exact result before dispatching the successor provider request.
The final census retains one original user input and one external dispatch
keyed to the original turn, with no further user trigger.
A child must have actual spawn lineage before
its normal completion; its original mail can remain accepted after its delivery
and is handed back through the same durable input identity. A thread's recovery
goes before that input. The fixture drives those existing owners without
manual acknowledgement or extra input to trigger the original continuation.

## Process diagnostics

The Runtime command records by the shared
[Rust diagnostic library](../../internal/rs-observability/README.md).
Diagnostic level, record byte ceiling, summary interval, burst, trace sample
ratio, slow-statement threshold and OTLP endpoint controls are read once at
startup. The default level is Info. The Runtime declares the events,
operations and metric families it records in `observability.json`; its logger
refuses any other event.

The process records one `service` cold start: `config` ends once the
settings parse, `dependencies` once the gRPC and HTTP listeners are bound, and `ready` at the first committed
`ACCEPTING` report to Agent Controller; a config error ends it as `config_error` and any
other failed start as `startup_error`. The command server continues the caller's trace
from `traceparent` metadata, and every client to Agent Controller, Provider Gateway,
and MCP Connector writes it; calls to model providers carry no
trace context. Existing safe admission,
provider transport, reviewer, closeout and committed-settlement builders retain
bounded operator classifications and identities. Stream backpressure and
asynchronous stderr failures appear through the existing HTTP metrics endpoint.
Startup and shutdown cleanup release logger timers/listeners without waiting
for stderr, after the business resource owner completes its cleanup.

### Runs and thread loads

A run is the unit of the Runtime's trace, summary record and duration metric;
nothing is recorded per turn. When a thread starts a run, or continues one
that it found open, it starts a new trace whose root span `run` carries
`session.id`, `thread.id` and `workspace.id`, sampled at the trace ratio. The
span links to the span of the call that delivered the input the run was
started with, the first that carried a trace when it was started with several.
A run that follows a rest `requires_action` is started with an answer or the
end of a command, never with a message that waited through the rest. No run is
linked to the delivery of an input that joined a run already open, and a run
found open is linked only when an input it was started with is delivered again
before its commit. Each model request of the thread, of its summaries and of a
review of its calls is a span `chat <model>` under the run's span, with
`model_request.id`, `provider.id`, `model.id`, `outcome` (`completed`,
`failed` or `stopped`) and the request's four token counts, and no content. A
call the run dispatches carries the run's trace, so an instruction to a
computer carries it too.

When the run ends the thread records one `INFO` `run.completed`, in the run's
trace, and observes `runtimepod_run_duration_seconds{scope}` with the
long-operation buckets: `total`, and `engine`, the time no other field counts.
Its `model_ms` is the time a model request of the thread ran, a synchronous
summary's request and a wait for a pending background summary included;
`tool_ms` the time at least one call was outstanding, from its gate letting it
run to its result, and no model request ran; `wait_ms` the time at least one
call was under review and neither of those applied. It carries
`model_requests` (a synchronous summary's included, a review's and a
background summary's not), `tool_calls`, the sums of the thread's own
requests' `tokens.input_uncached`, `tokens.input_cache_read`,
`tokens.input_cache_write` and `tokens.output`, and `outcome`: `idle`
(`requires_action` included), `yielded`, `interrupted`, `custody_lost` or
`failed`, which carries `error.class` `run_failed` and `error.code`
`run_model_request_failed` or `run_terminated`. A run that ends waiting for
the client's answers carries the event ids of every call it waits on, the
ones its `requires_action` names, in `run.waiting.tool.use.event.ids`,
separated by commas; past a field's 1,024 bytes, about 48 calls, the field
reads `[TRUNCATED]`. The run that an answer starts carries the answered
call's event id, the first answer's when it takes several, in
`run.answered.tool.use.event.id`: one of the ids the run before it waited on,
in whatever order the client answers them. So a run that answers one call and
ends waiting on others carries both, and the client's time between them is
in neither run. A run that the thread's load found open carries
`run.taken_over: true` and counts from the start of the load. A run that its
process leaves by a kill, a stop or a reload records nothing.

Each load of a thread into memory is a cold start of the kind `thread`. Its
`cold_start.start_kind` is `taken_over` for a load that a `RecoverThread`
asks for, `new` for a load that finds no stored prompt, and `reloaded`
otherwise. Its phase `load` runs from the start of the thread's durable reads,
or of its Session's when the Session is loaded with it, to the thread's start,
and `first_request` from there to the thread's first model request. It ends
at that request, at the end of the first run when the run sends none, or when
the loaded thread waits with no turn to take, the last two with `load_ms`
alone. It records each phase's start and end and one `cold_start.completed`
with `outcome` `ok`, and observes `cold_start_phase_seconds` and both scopes of
`cold_start_seconds`, `engine` equal to `total`. A load that fails records
`cold_start.completed` with the failure's code as `outcome` and observes
nothing.

Completed content records expose Agent Controller acknowledgement and local application
as separate stages. Their `output.size_bytes` is the UTF-8 size of the owning
frozen canonical JSON (Assistant append, Thinking event, repair, settlement or
End envelope), not protobuf or socket bytes. Size cohorts can be derived from
these numeric samples; transport byte metrics remain separate. Continuation
records expose the pre-End declaration/member barrier, permit admission, binding refresh,
approval wait, execution acceptance, result settlement, cold reconstruction and
cleanup join. Aggregate latency labels are closed operation, outcome and request
classes; identities appear only in bounded Debug samples. Pending member count
and bytes report submissions still owned through acknowledgement and application.
Tool-fiber gauges cover fresh and recovered fiber lifetimes, including approval
and permit waits, and release on fiber exit.
A protected post-Finish member barrier finishes when its actual custody owners
join; cancellation intent alone does not manufacture a cancelled wait sample.
Cleanup observers read correlation without running the reducer, so damaged
resident state cannot prevent the resource owner from closing its scope.

Approval timing covers one hot residency span. The existing pending control owns
a one-shot observation with source `user` or `auto_reviewer`; a decision completes
it, and residency disposal records local observation cancellation. That
cancellation does not cancel the durable approval. Started and outstanding
metrics retain the denominator for incomplete observations. Cold reconstruction
reports timing unavailable in a separate counter and a raw sample without a
duration. It contributes neither zero nor a successful completion to latency
summaries. These metrics do not measure total human wait across processes.

The command attempts app shutdown before Runtime Core close even when startup,
waiting or an earlier close rejects, and makes repeated shutdown calls share
one cleanup attempt. The app observes all started drain and listener shutdown
operations. Programmatic callers retain the original run failure, or the first
cleanup failure after a successful run. Executable and signal boundaries use
fixed phase/class records, with the failure's text as `error.message` and
without stacks, and nonzero failure exits. Diagnostic faults add no stderr-flush wait; bounded business drain
settings remain owned by the lifecycle.

## Operation measurement

The existing owning duration hooks also expose the additive seconds histograms
`tetral_operation_duration_seconds{service="agent-runtime",operation,outcome}`
and, for the operations the table marks long (provider requests, waits,
reviewer and compaction work, cleanup joins and shutdown phases),
`tetral_long_operation_duration_seconds`, with the
[shared bucket sets](../../internal/workload/README.md#metrics).
Operations are the closed provider-request classes, event/context operations,
content commit/application phases and continuation stages described above.
In these families a content commit or application is `ok` (committed),
`duplicate`, `stale` or `error` (failed), and continuation/provider/context
outcomes are `ok`, `error`, `cancelled` and `rejected`; shutdown phases add
`timeout`. Each non-`ok` outcome other than `error` and `rejected` is a code the
table declares on its operations. Existing millisecond summaries keep their
class labels, `committed` and `failed` included. This common family aggregates content/request classes at each
operation; use the existing class-specific summaries and scoped raw observations
when defining a homogeneous cohort.

Cold approvals with no local start timestamp increment
`runtime_approval_wait_unavailable_total` and enter neither zero nor successful
latency buckets. `runtime_approval_wait_started_total` and
`runtime_approval_wait_outstanding` retain incomplete hot observations.
`runtime_active_sessions`, `runtime_session_capacity`, active Thread/fiber/
tool gauges and command-in-flight gauges retain their existing ownership.
`runtime_active_threads` counts the threads that the sessions of this
process hold in memory, loading or loaded; a thread that leaves memory after
its idle time lowers it, and the next input for that thread loads it again.

Tool calls that wait for a place at their thread's gate are the
pressure point `runtime_tools`: `runtime_tools_in_progress` counts the calls
holding a place and `runtime_tools_queued` those waiting for one,
`runtime_tools_oldest_queued_seconds` is the age, at the moment the metrics
are read, of the call that has waited longest in any thread of the process
(0 when none waits), so it grows while a queue stands still, and
`runtime_tools_queue_wait_seconds`, with the long-operation buckets,
observes each call's wait from joining a queue to holding a place.
A gate has no limit, so the point has no limit gauge, and it refuses nothing,
so it has no rejection counter. `runtime_tool_calls_total{tool,outcome}`
counts the calls whose result entered their thread's history, `success` or
`error`, and `runtime_tool_call_duration_seconds{tool}` observes each from
the thread holding the call to its result. A call's wait is timed on the
Runtime's monotonic clock; the metrics registry keeps the open waits and
computes the longest when it is read, and no value of these series controls
a tool call.

Shutdown operations are actual `shutdown_quiesce`, `shutdown_report`,
`shutdown_release`, `shutdown_local_join`, `shutdown_clients` and
`shutdown_listeners` boundaries. Session checkpoints and release can overlap;
these observations are not additive global current-step/settlement intervals.
A forced join records a timeout only after owned work actually joins. Final
listener cleanup may complete after scraping stops and is not proof of a
collected final sample. Admission, custody and deadline decisions never depend
on metrics. Aggregate eligible replica buckets before computing percentiles,
and retain all outcomes/unfinished work alongside success-conditional latency.
