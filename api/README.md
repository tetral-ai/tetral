# Engine's public API

`engine-v1.openapi.json` is the contract between Engine and its clients, the
SDK included: every public operation, the developers' and the Computer
Controllers'.
The operations are the route table of `internal/auth/operations.go` and `POST
/v1/oauth/token`. The machine's routes under `/v1/client/` are not here; their
contract is [`protocol/`](../protocol/README.md).

The file is OpenAPI 3.1. It started from the upstream description the SDK was
generated from: what Engine serves was kept, the rest dropped, Engine's own
operations added. Where Engine differs from upstream, the file states what
Engine does.

## What the file states

- **Each operation**: path and method, `operationId` (the operation's name in
  the route table), its path, query and header parameters, its request body,
  every success answer, every error answer, and the response headers a client
  acts on (`Retry-After`, `x-should-retry`, `request-id`, and `Cache-Control`
  on the token exchange). Every operation has `x-closed-query: true`: it
  refuses a query name it does not declare, a repeated name and an empty one.
- **Errors**: an error answer is `ErrorResponse`. Each error status of an
  operation lists, in `x-error-types`, every `error.type` the operation
  answers under that status.
- **Closed objects**: an object with fixed fields has `additionalProperties:
  false`; a field the file does not name appears in no request, answer or
  event. A position whose keys are not fixed is a dictionary with its value
  type: a `metadata` value is a string, and on an update also null.
- **Streams**: `x-event-streams`, at the top of the file, states the one form
  of a stream answer. A stream operation's `200` answer is `text/event-stream`
  with `x-events`: every event name the stream sends, each with the schema of
  its `data`. Comment lines carry no event.
- **Other paths**: `x-undeclared-paths` states what Engine answers for a
  `/v1` path the file does not declare: the statuses, the `error.type` of
  each (`types`) and the headers a status carries (`headers`; a declared path
  called with another method answers `405` with `Allow`).
- **Paths**: `x-path-handling` states how a path is normalized before it is
  routed, and which paths are refused. A path parameter with
  `x-rest-of-path: true` is the path's last segment and takes the rest of
  the path, one segment or more, `/` included; the route table names that
  route with `*` in its place.
- **Answers of no operation**: `x-edge-answers` states what a client reads
  for a path the path handling refuses (`400`) and for a request that arrives
  while the service stops (`503` with `Retry-After`), which any operation may
  answer and none declares.

## Keeping it true

A handler and the file change in the same pull request.

- `api_test.go` compares the file's operations with the route table and the
  token exchange, and holds the file to its form: closed objects, resolved
  references, typed error answers, named stream events.
- Engine's tests send every request to a public route through
  `enginetest.Developer` (`integration/enginetest`), which holds each request,
  answer, header and stream event to the file. An answer or event outside the
  file fails the test as Engine's defect; a request outside it as the test's.
- When `TETRAL_API_COVERAGE_FILE` names a record file, the client appends
  what it checked. `Unreached` lists, for such a record, every operation
  with no checked success answer, every stream with no event checked on it
  (a stream's success answer alone does not count), every declared error
  type checked on no operation and every declared stream event checked on
  no stream. `make integration-test` is the gate: it runs `./integration`
  with a new, empty record file and then `go run ./api/unreached <record>`,
  which prints each line `Unreached` gives and fails when there is one.
  `unreachable.json` lists what no test can reach, each with its reason; an
  entry a test did check fails the gate too.
- `go run ./api/breaking -base-commit <full commit hash>` (`make api-breaking
  BASE=<hash>`) compares the file with the file of that commit, which it
  fetches from `origin` when the checkout does not hold it. It passes a
  change that only adds a path, an operation, a component, an optional
  property or an optional parameter, or that changes documentation; any
  other difference, the `x-` statements of streams, error types and
  undeclared paths included, fails it with the place of each. A difference
  on purpose is approved in `approved-transitions.json` by the SHA-256 of
  the two exact files and a reason; one more changed byte on either side is
  not that transition. A base it cannot read fails the gate: it never passes
  without a comparison.

The URL of a remote MCP server in an answer (`EngineAgentURLMCPServer.url`) is
a closed enum, and it grows when Engine registers a server. Two requests bring a
new value into answers: a create or an update of an Agent, and an update of one
Session's `agent.mcp_servers`, which leaves its Agent and its other Sessions as
they were. The value can then be in the details of that Agent or Session, in
every list that holds one of them, also beside others that do not name the
server, and in the threads that run with that configuration. A sub-agent that
runs as another Agent shows that Agent's own servers. A reader that refuses
values its copy of the file does not list, one that only lists among them,
takes the new file before any Agent or Session first names the server.

The SDK keeps a copy of this file, named by the Engine commit it was taken
from, and checks its Tetral contract tests against that copy.
