# fakeprovider

The model provider of the whole-system tests. A test that needs a model's
reply starts this program beside the four real processes and tells it, request
by request, what to answer. No test reaches a real provider.

It has two parts.

| Part | What it is |
| --- | --- |
| `src/` | the fake provider: an HTTP server on loopback that answers the Anthropic Messages, OpenAI Responses and OpenAI Chat Completions routes as a test scripted them |
| `gateway/` | the Gateway's test bundle: the production assembly with one change, which sends each provider request to the fake provider's address |

The replies' wire frames are made by [`emulate`](https://www.npmjs.com/package/emulate)
`0.15.0`, pinned exactly. `test/wire-formats.test.ts` reads each format's
reply with the Gateway's production client on Bun 1.4.5; a change of the
pinned version is proven by that test.

## The Gateway's test bundle

`bun gateway/build.ts <outfile>` bundles `services/gateway/packages/gateway/src/command.ts`,
the entry of the production `gateway.js`, and replaces one module on the way:
where the assembly imports the provider transport it gets
`gateway/loopback-transport.ts`. The build fails unless exactly that one
import was replaced. No file under `services/gateway/` differs for a test.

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

## Scripting the fake provider

`bun src/command.ts <port> <reply-port>` starts it and prints
`ready http://127.0.0.1:<port>`. `<reply-port>` is the port of the reply
maker inside it; nothing else connects there.

A test scripts it through `/_control`:

| Call | What it does |
| --- | --- |
| `POST /_control/expectations` | adds an expectation: an `id`, what the request must match (`route`, `credential`, `thread`, `contains`: a text in its body), whether it is `held`, and its `answer` |
| `POST /_control/expectations/<id>/release` | lets a held request be answered, and a paused reply go on |
| `POST /_control/expectations/<id>/cut` | ends the reply of the expectation's request where it stands, as a connection that broke |
| `GET /_control/expectations/<id>/arrival?reached=<state>&within_ms=<n>` | waits until the expectation's request has `arrived`, has `finished`, or its caller has `disconnected`; answers 408 at the limit and 409 at once when a violation is recorded |
| `GET /_control/state` | every request that arrived, the expectations no request met, and the violations |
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
before its own prompt. An expectation with `thread` is met only by a request
of that thread; each recorded arrival, and each violation, names its thread.
An answer is one of:

- `reply`: reasoning, text and tool calls (`{"type": "tool_call", "name": …,
  "arguments": {…}}`), sent in the route's own stream; with `cut` the
  stream is cut after a number of parts, by a `disconnect` or by a `stall`
  that never goes on; with `pause_after_tool_calls: n` the stream stays open
  once `n` whole tool calls were sent, with nothing after them, until the
  test releases or cuts it. The pause needs a route whose stream marks a
  call's end, the Messages or the Responses route; with `usage`
  (`input_tokens`, `output_tokens`) the stream states that usage, on the
  Messages route only;
- `error`: a status, a message and headers, in the route's own error envelope;
- `redirect`: a status and a `Location`.

The fake provider is strict. A request that matches no expectation is
answered 599 and recorded as a violation, and every later wait fails at once.
A wait for a request that does not arrive fails at its limit. A test's cleanup
fails the test when a violation is recorded or an expectation was never met.
Requests are held and answered apart, so two Sessions' requests can be open at
the same time, and a caller that goes away is recorded on its request.

## The model

A test that sends many Sessions through many turns does not script each
request. It tells the fake provider a model once:

```json
{"seed": 7, "max_tool_rounds": 3, "rate_limit_percent": 6, "cut_percent": 6,
 "usage": {"input_tokens": 1200, "output_tokens": 34},
 "sessions": [{"marker": "storm-session-1", "tools": ["edit", "exec_command"], "credential": "the-session's-key"}]}
```

A request on the Messages route that matches no expectation is then answered
by the model. The model reads the request itself:

- the Session is the one whose `marker` the body holds, so a test puts the
  marker into every message it sends; a body that holds no marker, or two, is
  a violation;
- the tools the request declares must be the Session's `tools`, and its key
  the Session's `credential` when one is told; anything else is a violation
  and is answered 599;
- the computers a call names are the `comp_…` IDs in the request's `system`;
- a turn that has had `max_tool_rounds` replies with calls since its last
  message is finished with a text, or with an object made from the schema
  where the request asks for one.

What the model decides depends on the seed, the Session's marker, the number
of messages in the request, how often that request came before and whether
the Session's turn has had a failed request, and on nothing else: one seed
decides the same requests of a Session the same way in every run, whatever
arrives between them. A decision is a text that ends the turn, one to three
tool calls, a 429 with `retry-after: 0`, or a reply cut by a disconnect. The
last two are decided only the first time a request comes, and for one request
of a Session at most until the model has finished that Session's turn: the
engine counts every failed request of a turn against one budget, and a turn
that the model failed more often would end with an error of the test's own
making. About three calls in ten are out of bounds on purpose:
a computer the Session has not, no computer, a process that is not, an
escalated command, a required input left out, a tool the request did not
declare. Each arrival in `/_control/state` holds its `session` and the
`decision` in words.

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
