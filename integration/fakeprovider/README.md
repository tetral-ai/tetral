# fakeprovider

The model provider and the remote MCP servers of the whole-system tests. A
test that needs a model's reply or a remote MCP tool starts this program beside
the five real processes and tells it, request by request, what to answer. No
test reaches a real provider or a real MCP server.

It has three parts.

| Part | What it is |
| --- | --- |
| `src/` | the fake provider: an HTTP server on loopback that answers the Anthropic Messages, OpenAI Responses and OpenAI Chat Completions routes, and the OpenAI sign-in's token route (`openai-oauth-token`, a path ending in `/oauth/token`), as a test scripted them; and two fake remote MCP servers (`src/mcp.ts`), one for each MCP server of the catalogue |
| `gateway/` | the Gateway's test bundle: the production assembly with two changes, which send each provider request to the fake provider's address and each MCP request to the fake MCP servers |
| `rehearsal/` | the free endpoint of a release's rehearsal: a TLS front under the providers' own names, and the check that admits the rehearsal |

The replies' wire frames are made by [`emulate`](https://www.npmjs.com/package/emulate)
`0.15.0`, pinned exactly. `test/wire-formats.test.ts` reads each format's
reply with the Gateway's production client on Bun 1.4.5; a change of the
pinned version is proven by that test.

## The Gateway's test bundle

`bun gateway/build.ts <outfile>` bundles `services/gateway/packages/gateway/src/command.ts`,
the entry of the production `gateway.js`, and replaces two modules on the way:

| Production module | Replaced by | The imports that are replaced |
| --- | --- | --- |
| `provider-gateway/src/providers/transport.ts` | `gateway/loopback-transport.ts` | the one of `provider-gateway/src/dependencies.ts` |
| `mcp-connector/src/http-fetch.ts` | `gateway/mcp-loopback-fetch.ts` | those of `mcp-connector/src/client.ts` and `mcp-connector/src/credential-update-path.ts` |

The build fails unless each module was replaced for exactly these imports.
No file under `services/gateway/` differs for a test.

The loopback transport makes the production transport and sends every request
through it. It changes only where the request physically goes:

- the request's address becomes the fake provider's address, read at start
  from the file `provider-address` beside the bundle, which must be an HTTP
  origin on `127.0.0.1`;
- the address the Gateway asked for travels in the header
  `x-tetral-test-asked-url`.

Method, headers, body, the cancel signal and the manual redirect mode pass
through as they are, and closing closes the production transport. The
Gateway's own checks stay in front of it: the allowlist of provider addresses
and the check of each redirect run on the address the Gateway asked for, so a
redirect to an address outside the allowlist is refused before a second
request is sent (`test/loopback-transport.test.ts`).

The MCP fetch is the production `createMcpFetch` with its two seams filled:
every name resolves to one public address that is never dialed, and the send
goes to loopback. The production checks of the address, the refusal of
redirects and the response limits run as they do in production
(`test/gateway-bundle.test.ts` finds the refusal in the bundle). At each
request the send reads the file `mcp-addresses` beside the bundle: a
JSON object from a catalogue endpoint to an HTTP origin on `127.0.0.1`, the
answer of `GET /_control/mcp/addresses` written as it is. The request goes to
the origin of the endpoint it asked for, with that endpoint in the header
`x-tetral-test-asked-url`; method, headers, body and the cancel signal pass
through. A request for an endpoint the file does not name, or from a bundle
with no such file, fails as a connection that could not be made, so a test
that uses no MCP server needs no file. The Connector's own checks stay in
front of it: a configured server must resolve to a catalogue endpoint before
any request is made (`test/mcp.test.ts`).

## Scripting the fake provider

`bun src/command.ts <port> <reply-port>` starts it and prints
`ready http://127.0.0.1:<port>`. `<reply-port>` is the port of the reply
maker inside it; nothing else connects there.

A test scripts it through `/_control`:

| Call | What it does |
| --- | --- |
| `POST /_control/expectations` | adds an expectation: an `id`, what the request must match (`route`, `credential`, `thread`, `contains`: a text in its body, `model`: the `model` its JSON body names, `review`: see "A reviewer's request"), whether it is `held`, or `held_body`: its status, its headers and one keepalive comment go out at once and the reply waits, its `answer`, and, with a model told, a `decision`: see "The model" |
| `POST /_control/expectations/<id>/release` | lets a held request be answered, and a held body or a paused reply go on |
| `POST /_control/expectations/<id>/cut` | ends the reply of the expectation's request where it stands, as a connection that broke |
| `GET /_control/expectations/<id>/arrival?reached=<state>&within_ms=<n>` | waits until the expectation's request has `arrived`, has `finished`, or its caller has `disconnected`; answers 408 at the limit and 409 at once when a violation is recorded |
| `GET /_control/state` | every request that arrived, each with the time it arrived at (`at`, in milliseconds), the expectations no request met, and the violations; with `?without=bodies` each request comes without its `body` and its `headers`; with `?only=count` the answer is `{"arrived": n, "violations": m}`, the number of requests that arrived and the number of violations, and nothing else |
| `POST /_control/arrivals/<sequence>/release` | lets a reviewer's request that the model holds be answered; 404 for an arrival the model does not hold |
| `POST /_control/model` | tells it the model that answers the requests no expectation matches: see "The model" below |

A request takes the first expectation it matches that no request took before.

Each request belongs to one thread of its Session, and the fake provider tells
the threads apart by the request's own conversation, not by a text anywhere in
its body. A test that opens a sub-agent writes `[[thread <name>]]` into the
prompt it gives the child. A request's thread is the name in the last such
mark among the texts of its user messages, and `main` when none holds one: a
child's prompt is the last entry a child's request holds of them, the main
thread's requests hold the marks only inside its own calls, and a child that
starts with a copy of its parent's conversation holds its parent's entries
before its own prompt. A text that tells a thread its script is no longer
running lists the calls that script made, a prompt it gave a child among them;
such a text, which begins `Script with cell ID <n> is no longer running.`,
names no thread. Nor do the texts after one that begins `Script with cell ID
<n> completed`, `failed` or `terminated` in the same message, which are what
that script gave, but for one that opens with the mark. An expectation with `thread` is met only by a request
of that thread; each recorded arrival, and each violation, names its thread.
### A reviewer's request

A request on the Responses route whose answer format is a JSON schema of the
four fields `outcome`, `risk_level`, `user_authorization` and `rationale` is
an approval reviewer's request; every other request is an agent's. The fake
provider reads a reviewer's request by its own rules, which name nothing of
the Runtime: the format must be strict, require each of the four fields and
take no other; the request declares at most one tool, `exec_command`, with
the properties `cmd`, `workdir`, `yield_time_ms` and `max_output_tokens` and
no other; it names a reasoning effort; a text of a `user` entry holds the
line `[Action under review]`; and each command that follows the last such
entry has its result. A reviewer's request that breaks one of these is
answered 599 and recorded as a violation.

The action of a review is the text after the last `[Action under review]`
line of the last `user` text that holds one, so a conversation that repeats
earlier actions, or a transcript that quotes the line, is known by the action
it is asked about now. An expectation with `review` is met only by a
reviewer's request, and an expectation without it only by an agent's:
`review.action` is a text the action holds, and `review.commands` is the
number of read-only commands, each with its result, that follow the action
(0 when left out). A reviewer's request that more than one open expectation
matches is ambiguous: it is answered 599 and recorded as a violation that
names them, and it meets none. Each recorded arrival has a `role`, `agent`
or `reviewer`, and for a reviewer its `review`: the action, how many actions
the conversation holds, the commands with their results, the effort, and the
texts of its `user` entries.

An answer is one of:

- `reply`: reasoning, text and tool calls (`{"type": "tool_call", "name": …,
  "arguments": {…}}`), sent in the route's own stream; on the Chat route
  reasoning is sent as `reasoning_content` in each stream chunk and in the
  message of a non-streaming reply, every thought of the reply before its
  first word or call, as a Chat provider sends them (the Gateway refuses a
  Chat stream with a thought after words or a call), each frame as it comes,
  so a held, stalled or cut reply sends what came before and holds up no
  other reply; with `cut` the
  stream is cut after a number of parts (words and tool arguments, on every
  route; a thought is not counted), by a `disconnect` or by a `stall` that
  never goes on; with `pause_after_tool_calls: n` the stream stays open
  once `n` whole tool calls were sent, with nothing after them, until the
  test releases or cuts it. The pause needs a route whose stream marks a
  call's end, the Messages or the Responses route; with `usage`
  (`input_tokens`, `output_tokens` and, when given, `cached_input_tokens`)
  the stream states that usage, on the Messages or the Responses route, and
  with `cache_creation_input_tokens` also the tokens of a cache creation, on
  the Messages route only;
- `error`: a status, a message and headers, in the route's own error envelope;
- `redirect`: a status and a `Location`;
- `json`: a status and a `body`, sent as JSON; the answer of the token route.

The fake provider is strict. A request that matches no expectation is
answered 599 and recorded as a violation, and every later wait fails at once.
A wait for a request that does not arrive fails at its limit. A test's cleanup
fails the test when a violation is recorded or an expectation was never met.
Requests are held and answered apart, so two Sessions' requests can be open at
the same time, and a caller that goes away is recorded on its request.


### A reviewer's request under the model

With a model told, a reviewer's request that meets no expectation is answered
by the model too. The request must be about an action whose command names
exactly one told Session, that Session must be told as `reviewed`, and the key
must be the model's `reviewer.credential`; anything else is a violation. The
answer is decided by the seed, the Session, the action, the count of read-only
commands the request holds and how often that same request was asked before,
so a review asked again is decided anew. The kinds, by their labels in
`decision`: `review allow`, `review allow in a fence` (the verdict in a
`json` code fence), `review allow alone` (`{"outcome":"allow"}`), `review
deny` (risk `high`), `review malformed`, `review empty`, `review error` (HTTP
500), `review silent` (never answered: it ends when its asker leaves) and
`review looks` (one `exec_command` that reads `notes-of-a-review-N`, at most
two a review). An allow and a denial give as their rationale the
justification of the action they judge, after `Fits: `, `Too much: ` or, in a
Session told as `denied`, `Not this: `, so a verdict shows which action it
answers. A Session told as `denied` has every review denied. A Session told
a `sure_every` of N has every Nth of its reviews that come to a verdict
answered at once, never held, with a denial, a `review malformed` and an allow
in turn, so a test that must see each of the three does not wait for the seed
to give it. With
`reviewer.held_percent`, that share of the answers waits, labelled with the
suffix `, held`, until `POST /_control/arrivals/<sequence>/release`;
a Session's own `held_percent` is that share for its reviews. A Session told a
text in `holds_reviews_of` has each review of an action that holds this text
answered with a denial that waits, whatever the seed, so a test can put
something beside that review.

A `reviewed` Session's replies ask for escalation in half of their plain
commands; some replies are four escalated commands, and some an edit followed
by one escalated command, which a Session told as `edits_first` does in most
of its replies. The lead of a `reviewed` Session writes, in about a
third of the replies of a turn its developer began, one message to each child
it has open, and in about a fifth one escalated command alone, so its own
review is asked while its children work. A reviewed Session's commands carry the count of the
attempt after the first, so each escalated command of a Session is named once.

## The fake MCP servers

The fake provider also runs two remote MCP servers that speak streamable HTTP,
each on a loopback port the system gives it:

| Server | Catalogue endpoint it stands for |
| --- | --- |
| `github` | `https://api.githubcopilot.com/mcp/` |
| `slack` | `https://mcp.slack.com/mcp` |
| `exa` | `https://mcp.exa.ai/mcp` |

Each answers `initialize` (with the protocol version the client asked for,
the capability `tools.listChanged`, and `serverInfo.title` when one is set),
`ping`, `tools/list` (every tool on one page, or pages of the size set with
the tools, each naming the next by the index it starts at), `tools/call`, the client's
notifications (202), a `GET` notification stream and a `DELETE` of the
session. Each `initialize` starts a session named `<server>-session-<n>`.

A test drives them under `/_control/mcp`:

| Call | What it does |
| --- | --- |
| `GET /_control/mcp/addresses` | `{"https://api.githubcopilot.com/mcp/": "http://127.0.0.1:<port>", "https://mcp.slack.com/mcp": "http://127.0.0.1:<port>", "https://mcp.exa.ai/mcp": "http://127.0.0.1:<port>"}` and the issuers of GitHub and Slack, the text of `mcp-addresses` |
| `PUT /_control/mcp/<server>/tools` | `{"tools": [...], "server_title": "...", "page_size": n}` sets the tools as they are, in MCP's own shape (`name`, `title`, `description`, `inputSchema`, `outputSchema`, `annotations`, `execution`), the server title, none when left out, and the tools of one `tools/list` page, all when left out. No notification is sent, so a tool added this way stays unseen by a client that holds a list |
| `POST /_control/mcp/<server>/lists/hold` | `{"cursor": "...", "tell_changed": true|false}` holds the next `tools/list` of that cursor, empty for the first page, until a release; released, it answers the page as it was when asked, first telling on that response's own stream that the tools changed when `tell_changed` is true. Its record shows `answered` false while it is held |
| `POST /_control/mcp/<server>/lists/fail` | `{"status": n, "times": k}` answers each of the next `k` `tools/list` with that HTTP status of a failure and no JSON-RPC message; `{"code": c, "times": k}` answers them with the JSON-RPC error of that code instead, whose message is `"message": "..."` when one is given. With `"cursor": "..."` only a read of that page takes the failure, empty for the first page. Such a request's record shows the status as `http_status` or the code as `rpc_error`, and a failure no `tools/list` took is unmet at the end |
| `POST /_control/mcp/<server>/handshakes/fail` | `{"version": "...", "times": k}` answers each of the next `k` `initialize` with that protocol version in place of the one asked for, which a client that does not speak it refuses; the record shows it as `answered_version`, and one no `initialize` took is unmet at the end |
| `POST /_control/mcp/<server>/lists/release` | answers every held `tools/list`, forgets the holds not yet taken, and answers `{"released": n}`; with `?oldest=true` it answers only the one held longest and keeps the rest |
| `POST /_control/mcp/<server>/list-changed` | sends `notifications/tools/list_changed` on every open notification stream and answers `{"streams": n}`; 409 when none is open |
| `GET /_control/mcp/<server>/streams?at_least=<n>&within_ms=<ms>` | waits until at least `n` notification streams are open and answers `{"open": k}`; 408 at the limit |
| `POST /_control/mcp/<server>/results` | adds a result: see below |
| `POST /_control/mcp/<server>/results/<id>/release` | lets a held call be answered |
| `POST /_control/mcp/<server>/calls/<sequence>/release` | lets the call of that `sequence` in the record be answered, when a held result for every call took it; 404 when the server received no such call |
| `GET /_control/mcp/<server>/results/<id>/arrival?reached=<state>&within_ms=<ms>` | waits until the result's call has `arrived`, `finished` (its answer was given) or `disconnected` (its caller left first) and answers its record; 408 at the limit, 409 at once when a violation is recorded |
| `POST /_control/mcp/<server>/refuse` | stops the server's listener: every connection is refused and open streams end |
| `POST /_control/mcp/<server>/accept` | listens again on the same port and answers `{"address": "http://127.0.0.1:<port>"}` |
| `GET /_control/mcp/<server>/record` | `{"requests": [...]}`, every request the server received, in order |

A result is `{"id": ..., "tool": ..., "held": true|false, "answer": ...}`. A
`tools/call` takes the first result of its tool that no call took before; a
held one waits for its release or for its caller to leave, so a held result
never released is a call that is not answered within any limit. A result with
`"every": true` answers every call of its tool that no other result is left
for, as a test of many calls it does not know beforehand needs; held, each of
its calls waits for its own release by its `sequence`; it is never unmet, and
its arrival route reports the last call it took. The answer is one of:

- `{"kind": "result", "result": {...}}`: the `CallToolResult` sent as it is
  (`content`, `structuredContent`, `isError`, `_meta`);
- `{"kind": "error", "code": n, "message": "..."}`: a JSON-RPC error;
- `{"kind": "status", "status": n}`: the call is received and answered with
  that HTTP status of a failure and no JSON-RPC message;
- `{"kind": "close"}`: the call is accepted and its connection closed
  without an answer.

A content block of a result may carry `generate` in place of its bytes: an
`image` or `audio` block gets its `data` made, a `resource` block its
`resource.blob`. `{"width": w, "height": h}` with `mimeType` `image/png` makes
a real PNG of that size, and with `"bytes": n` one of exactly `n` bytes,
padded by an ancillary chunk; `{"bytes": n, "prefix": "..."}` makes `n` bytes
that begin with the prefix, such as `%PDF-1.4`. With `"json_bytes": n` beside
the result, the last text block (one is added when there is none) is padded
with `a` until the result is exactly `n` bytes of compact JSON measured as the
MCP Connector measures its bound: `content`, `structuredContent` and `isError`
in that order, with every `data` and `blob` emptied. A result that cannot be
made, such as a PNG asked to be smaller than it can be, is refused with 400
and the reason.

A record holds `sequence`, `at` (milliseconds), `http_method`, `method` (the
JSON-RPC method, empty for a `GET` or `DELETE`), `session`,
`protocol_version`, `credential` (the bearer token), `asked_url`, `headers`,
`params`, `script` (the result a call took), `answered`, `disconnected`,
`http_status`, 200 unless the request was answered with a status alone,
`rpc_error`, the code of the JSON-RPC error it was answered with and 0 for
none, `answered_version`, the protocol version an `initialize` was answered
with, and `media`: for each part of a call's result that carries bytes, in the order of
the result, its media type and `sha256:` with the digest of the bytes the
server sent.

The fake MCP servers are as strict as the fake provider: a `tools/call` with
no result left for its tool is answered with a JSON-RPC error and recorded as
a violation, and a result no call took is listed among the unmet
expectations of `GET /_control/state` as `mcp <server> <id>`, so a test's
cleanup fails on either.

## The model

A test that sends many Sessions through many turns does not script each
request. It tells the fake provider a model once:

```json
{"seed": "7", "max_tool_rounds": 3, "rate_limit_percent": 6, "cut_percent": 6,
 "usage": {"input_tokens": 1200, "output_tokens": 34},
 "sessions": [{"marker": "storm-session-1", "tools": ["edit", "exec_command"],
               "credential": "the-session's-key", "sub_agents": true}]}
```

A request of an agent that matches no expectation is then answered by the
model, on any of the three routes of the seven providers: the Messages route of
Anthropic and MiniMax, the Responses route of OpenAI, and the Chat route of
DeepSeek, Kimi, ZAI and StepFun. The model reads a request of the Responses or the Chat route
as the Messages request with the same history: one message for each run of
the same speaker, a call where the history holds one and its result in the
next user message, so one history is decided alike on every route. It reads
the request itself:

- the Session is the one whose `marker` the body holds, so a test puts the
  marker into every message it sends; a marker counts only where no digit
  follows it, so `storm-session-1` is not named by `storm-session-12`; a body
  that names no Session, or two, is a violation;
- the thread is the one "Threads" above describes: the main thread, or the
  child named by the last `[[thread <name>]]` mark a user message holds. The
  model writes that mark into every prompt it gives a child;
- the tools the request declares must be the Session's `tools`, and on the
  main thread of a Session told with `sub_agents` also the seven tools of
  sub-agents (`spawn_agent`, `send_message`, `wait_agent`, `interrupt_agent`,
  `close_agent`, `resume_agent`, `list_agents`); a child's request declares
  none of the seven. The declared `spawn_agent` must require `prompt` and
  `task_name` and take `fork_turns`. The key must be the Session's
  `credential`, the address the Gateway asked must begin with its `url` and
  the request must name its `model`, the provider's own name of it, for each
  of the three that is told. Anything else is a violation and is answered
  599;
- the computers a call names are the `comp_…` IDs in the request's `system`;
- the children a call names, the processes that still run and the ones that
  ended are read from the results the request holds;
- a turn that has had `max_tool_rounds` replies with calls since its last
  message is finished with a text, or with an object made from the schema
  where the request asks for one;
- a request whose last message ends with a text that begins with one of the
  engine's two prompts for a summary (`You MUST summarize the conversation
  above` and `Update the existing checkpoint in the conversation above`) is
  answered with the text `## Objective` and `The work of <marker>.`, with the
  thread's mark before `of <marker>` on a child, whatever tools it declares.

A Session told a `usage` of its own states that usage in its replies in place
of the model's, so a test brings one Session to its summaries and leaves the
others below their ceilings.

A test that must see one reply at one moment, whatever the seed, adds an
expectation with a `decision`. Its request is held to every check above and
is a violation where the model's would be, its reply is the expectation's, and
its arrival shows the Session and that `decision` as if the model had made it.

The seed is a whole number written as a string of decimal digits, so a seed
of any size reaches the model whole; a model whose seed is anything else is
refused with a 400.

What the model decides depends on the seed, the Session's marker, the thread,
the number of messages in the request, how often that request came before and
whether the thread's turn has had a failed request, and on nothing else: one
seed decides the same requests of a thread the same way in every run, whatever
arrives between them, and two threads of one Session whose requests hold the
same number of messages are decided apart. A decision is a text that ends the
turn, tool calls, a 429 with `retry-after: 0`, or a reply cut by a disconnect.
The last two are decided only the first time a request comes, and for one
request of a thread at most until the model has finished that thread's turn:
the engine counts every failed request of a turn against one budget, and a
turn that the model failed more often would end with an error of the test's
own making.

A reply is one of the shapes a model streams: a text or calls alone, or after
a thought, two thoughts, a thought and words, or a thought, words and another
thought. A cut can fall inside any block, a thought and a call included.

A reply with calls holds one to three, and about one in twelve holds four to
six. On a machine the calls are commands (plain, with `&`, `<` and `>`, of
two lines, with a heredoc, with words outside ASCII), edits (one in five
replaces with an empty text) and images; a command may ask to run escalated.
The main thread of a Session without `sub_agents` also writes to a process
that still runs and that no earlier reply wrote to: with an input or with
none, which reads its output.
About three calls in ten are out of bounds on purpose: a computer the Session
has not, no computer, a process that ended or never was, an input of `{}`, a
required input left out, a tool the request did not declare.
A Session told without `scripts` is answered with neither `execute` nor
`wait`, also where its `tools` name them.

A Session told with `scripts` is answered with `execute` and `wait` alone, on
each of its threads. `scripts` lists the calls a script of the Session may
make, each a JavaScript expression in which `{mark}` stands for the mark of
the step that makes it and `{computer}` for a computer of the request, such as
`tools.exec_command({ cmd: "ls {mark}", computer_id: "{computer}" })`. A
script holds one to three steps and catches what each throws. A step has a
mark no other step of the test has (the reply's mark and the step's place; a
request that comes again adds `-again<n>`), so a test finds the script of a
call by what the call was given. About two steps in three make one of the told
calls: one step in ten makes it twice at once under `Promise.all`, the second
time under the step's mark followed by `-and`, so that two calls of one script
wait together (in a Session told `twice`, a list of calls, a call of that list),
and the others of those make it once; the remaining steps call a custom tool the Session has not, a command that
names its step and no computer, `image` with a `data:` URL, `store` or `load`, or let a moment pass.
A script then writes what its steps returned and ends, throws, calls
`yield_control`, or stays for ten minutes; one that stays names a short
`yield_time_ms`, another names one six times in ten, and never in a Session
told `"patient": true`, whose calls therefore stay open while a script's own
call waits. In a Session told a `pairs_every` of N, every Nth `execute` its
history shows, asked while no script runs, is a script that stays for ten
minutes and yields after 200 ms, and the reply to its result runs a script of
one step with no yield time that makes the first of the told calls: the first
script has then yielded while the second's first part is open, for as long as
that call stays open. One reply in twenty runs
a script that does not parse and one in twenty waits for a cell that is not.
While the request's results show a script running (a result that begins
`Script running with cell ID <n>`, with no later result of a `wait` for that
cell and no later text `Script with cell ID <n>` that says it `is no longer
running`, `completed`, `failed` or was `terminated`), six
replies in ten wait for it: for a short time, for ten minutes, or to end it.

The main thread of a Session with `sub_agents` also calls the seven tools: it
opens children (with no more than the two required inputs, with `fork_turns`
`none` or a number, with a `system` and `description` of the child's own),
sends them messages, waits for them with no limit, none at all or a short one,
interrupts, closes and reopens them and lists them. A call names a child that
fits it most of the time and now and then one that does not: a closed child,
an open one where a closed one is asked for, or nobody. One reply in ten opens
four or five children at once, more than a Session may have open, and one in
ten holds a command, an edit, an image and a child together. A child works
on the machine like any thread and now and then calls `spawn_agent`, which it
never declared.

In a Session with `sub_agents` and `scripts`, a request of the main thread
whose last message is the developer's and holds the words
`One child of it runs a command.` is answered with one `spawn_agent` of the
child `kid-<messages>-commands`, with `fork_turns` `none`. The first reply of
that child is an `execute`, with no yield time, of a script whose one step
runs `ls` on the first computer the request names. Every other reply of that
child finishes, and so does every reply of the main thread in that turn and
in a turn the mail of such a child began; the replies of all other turns are
drawn as ever.

The model opens, messages, interrupts and reopens children only in a turn its
developer began. A turn that a child's mail or the end of a command began
lists, waits for and closes children and works on the machine, so that the
work of a Session ends when its developer's messages do.

Each arrival in `/_control/state` holds its `session`, its `thread` and the
`decision` in words.

## The free endpoint of a release's rehearsal

A release is rehearsed on the machine it will serve from with no model costs:
the archive as it was built, its own `gateway.js` and the production
transport, which checks TLS as it always does. Three things on that machine,
none of them part of the release, send the seven providers' requests here:

| On the rehearsal machine | What it does |
| --- | --- |
| `/etc/hosts` gives `api.anthropic.com`, `api.openai.com`, `api.deepseek.com`, `api.moonshot.cn`, `api.z.ai`, `api.stepfun.com` and `api.minimax.cn` the free endpoint's address | the catalog's own addresses reach the free endpoint |
| a `bun` first on the `PATH` of `tetral.env` that runs the real Bun with `NODE_EXTRA_CA_CERTS` set to the rehearsal's test CA | the Gateway trusts the free endpoint's certificate; the launcher hands its processes `PATH` and no such setting, so the release stays as it was built |
| an egress rule that lets the machine reach no address but the free endpoint's, on port 443 | no request can reach a paid provider |

`bun rehearsal/front.ts <port> <provider-origin> <certificate> <key>` serves
the fake provider over TLS, with a certificate the test CA signed for the seven
names. It sends each request on to the fake provider's origin, with the
address the Gateway asked for in `x-tetral-test-asked-url`, and returns the
answer as it comes. The control routes go through it too.

`bun rehearsal/admission.ts --engine URL --key-file FILE --provider URL
--gateway-metrics URL --archive FILE --release DIR --evidence DIR` admits the
rehearsal, run with `NODE_EXTRA_CA_CERTS` set to the test CA against a free
endpoint that holds no request yet. It fails unless all four hold:

- the deployed release holds the archive's `checksums.txt` and passes
  `verify-install`; the archive's SHA-256 is recorded;
- one Session of each of the seven providers, with a key of its own, ends its
  turn with the answer scripted for it;
- the free endpoint received exactly those seven requests, each at its
  provider's catalog host, on its route, with its key, and recorded no
  violation;
- the Gateway's `providergateway_provider_streams_total` grew by the number
  of requests the free endpoint received, so no request went anywhere else.

`--key-file` is what `tetral-server workspace create` printed; the key is read
from it and written nowhere. The record is `admission.json` in the evidence
folder.

Before a real key is used, the three things are removed: `getent hosts
api.anthropic.com` gives the provider's own address, `command -v bun` under
`tetral.env`'s `PATH` is the real Bun, and the egress rule is gone.

## Run its tests

```bash
cd services/gateway && bun install --frozen-lockfile
cd integration/fakeprovider && bun install --frozen-lockfile
bun test test/
bun run typecheck
```

The tests import the Gateway's production client and transport, so the
Gateway's packages must be installed too. `make engine-programs` installs
both.
