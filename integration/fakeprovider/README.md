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
| `POST /_control/expectations` | adds an expectation: an `id`, what the request must match (`route`, `credential`, `contains`: a text in its body), whether it is `held`, and its `answer` |
| `POST /_control/expectations/<id>/release` | lets a held request be answered, and a paused reply go on |
| `POST /_control/expectations/<id>/cut` | ends the reply of the expectation's request where it stands, as a connection that broke |
| `GET /_control/expectations/<id>/arrival?reached=<state>&within_ms=<n>` | waits until the expectation's request has `arrived`, has `finished`, or its caller has `disconnected`; answers 408 at the limit and 409 at once when a violation is recorded |
| `GET /_control/state` | every request that arrived, the expectations no request met, and the violations |

A request takes the first expectation it matches that no request took before.
An answer is one of:

- `reply`: reasoning, text and tool calls (`{"type": "tool_call", "name": …,
  "arguments": {…}}`), sent in the route's own stream; with `cut` the
  stream is cut after a number of parts, by a `disconnect` or by a `stall`
  that never goes on; with `pause_after_tool_calls: n` the stream stays open
  once `n` whole tool calls were sent, with nothing after them, until the
  test releases or cuts it. The pause needs a route whose stream marks a
  call's end, the Messages or the Responses route;
- `error`: a status, a message and headers, in the route's own error envelope;
- `redirect`: a status and a `Location`.

The fake provider is strict. A request that matches no expectation is
answered 599 and recorded as a violation, and every later wait fails at once.
A wait for a request that does not arrive fails at its limit. A test's cleanup
fails the test when a violation is recorded or an expectation was never met.
Requests are held and answered apart, so two Sessions' requests can be open at
the same time, and a caller that goes away is recorded on its request.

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
