# Architecture

How Tetral Engine is built: which processes exist, where each responsibility
lives, how work reaches a Runtime, what a developer is told, and how the
structure compares with two systems it was measured against. Each component's
own contract is its README; this document is the map between them.

## Processes

```
            developers, machines running the Tetral CLI
                              │  HTTPS / WebSocket, one address
                              ▼
                      ┌───────────────┐
                      │ tetral-entry  │  API · Auth · event stream · Computer Hub
                      └───────┬───────┘
                              │ SQL
                              ▼
                      ┌───────────────┐
                      │  PostgreSQL   │  the only source of truth
                      └───────▲───────┘
                              │ SQL
                  ┌───────────┴────────────┐
                  │ tetral-agent-controller │  runtimeapi · delivery · upkeep · runtimes
                  └──▲───────────────────┬──┘
        gRPC calls   │                   │  gRPC commands
                  ┌──┴───────────────────▼──┐        ┌──────────────────┐
                  │  tetral-agent-runtime   │──gRPC─▶│     gateway      │─▶ model providers
                  │  (one or more)          │        │ provider-gateway │─▶ MCP servers
                  └────────────┬────────────┘        │ · mcp-connector  │
                               │ gRPC                └──────────────────┘
                               ▼
                  ┌─────────────────────────┐
                  │   tetral-script-host    │  scripts a model writes:
                  │  codex-code-mode-host   │  no key, no role token,
                  └─────────────────────────┘  no database address
```

| # | Process | Program | Language | Holds | README |
| --- | --- | --- | --- | --- | --- |
| 1 | Runtime | `tetral-agent-runtime` | Rust | the agent loop and its tools; hot state only | [agent-runtime](../services/agent-runtime/README.md) |
| 2 | Public entry | `tetral-entry` | Go | every public route | [entry](../services/entry/README.md) |
| 3 | Agent Controller | `tetral-agent-controller` | Go | everything between the database and the Runtimes | [agent-controller](../services/agent-controller/README.md) |
| 4 | Gateway | `gateway.js` under Bun | TypeScript | everything that calls out: provider-gateway lowers a model request to a provider and raises its stream; mcp-connector calls MCP servers | [gateway](../services/gateway/README.md) |
| 5 | Script Host | `tetral-script-host`, which starts one `codex-code-mode-host` for each Engine Session | Rust | the scripts a model writes in code mode, which it runs for a Runtime and nothing else | [script-host](../services/script-host/README.md) |

`tetral-server` ([launcher](../internal/launcher/README.md)) starts these five
from one home folder: `init`, `start`, `stop`. It is separate from the
`tetral` CLI, which runs on a developer's machines.

Outside the five: PostgreSQL, reached by **one ordinary account for all of
them but the Script Host**, which has no database address; an object store, a folder on the machine by default; NATS, optional.
There is no platform: no cluster, no images, no chart. A process finds another
by an address in its settings. More Runtimes are more Runtime files in the
home and more processes.

A component is a process of its own for one of two reasons only: its language,
or because it runs code that is not trusted. Protection between our own
processes is no reason to split one. The entry and Agent Controller are both
Go and stay two by choice: one faces the public, the other the Runtimes. The
two parts of the gateway are both TypeScript and are one process.

### Who may call whom

Each process carries a role token signed with a key that `tetral-server init`
makes; the callee checks the signature and the role
(`internal/roletoken`). There are four roles, one for each process but the
Script Host: `entry`, `agent-controller`, `runtime`, `gateway`. The Script
Host runs code that is not trusted, so it holds no token and no key; it
checks that its caller carries the role `runtime`. A role token opens no public
route, and a developer's credential opens no call between processes. Calls
between processes are not encrypted: they are meant for one machine or a
private network.

## Stored first

The database is written first and it alone decides. A process's memory is a
cache: it takes part in no decision, and losing it loses no fact. A release, a
deletion and a binding are committed in the database, and a late writer is
refused by the row it finds. No rule makes a database write wait for a
Runtime's answer.

## The public entry

One process serves every public route. Its four parts are packages mounted
under their paths in one router: API, Auth, the event stream, Computer Hub.
Auth's decision on a request is a function call inside the process, and the
checked identity travels in the request's context.

## Agent Controller

One process, four parts:

| Part | What it does |
| --- | --- |
| `runtimeapi` | the gRPC service the Runtime and the gateway call: load a context, commit inputs, write events, settle tools |
| `delivery` | finds what a Session is owed from its rows and delivers it to a Runtime |
| `upkeep` | the periodic work: idle Sessions released, computer requests timed out, retention, drive cleanup |
| `runtimes` | commands to a Runtime, and the retirement of one that stopped reporting |

### Owed work lives on the row

Nothing is stored twice. There is no queue beside the rows, no job and no
lease. An input is owed while its own row says so; a thread's recovery is a
column of the thread; a configuration change is owed while the Session's
generation is later than its binding's. `delivery` reads these rows.

```
scan     read which Sessions may be owed something (no lock held)
decide   under the Session's lock: read the rows again, build the command from
         them, commit the decision (the try, the status, the binding, the
         call's identity)
send     with no lock and no transaction: call the Runtime
store    in a later transaction: store the answer, only if it still matches
         what was decided
```

- **One controller.** Each start registers a later incarnation; an earlier one
  that is still running changes no stored field and exits. The check is made
  at the start of every writing transaction of `delivery` and `upkeep`, which
  reach the database only through `internal/incharge`; the time limits a
  controller decides by are read through the same check.
- **No lock across a call.** Decide and commit; release everything; send;
  store later.
- **An answer settles only its own call.** The decision writes the call's
  identity on the row; an answer is stored only if it carries it.
- **One entry for a write.** `delivery` has five kinds of write, and what each
  must find true (still owed, next in order, the tries, the call's identity)
  is one function; no transaction of its store can write without naming its
  kind.
- **Tries.** One try for each committed decision, counted on the row, with a
  limit and a public outcome at the limit. A look that finds no Runtime
  commits nothing and uses no try.
- **Order on a thread.** A recovery, then interrupts, then inputs in the order
  they were accepted; a configuration change before the Session's inputs.

The full account is [delivery's README](../services/agent-controller/delivery/README.md).

### A Runtime's membership

A Runtime registers at each start and reports every 2 s. One that is silent
for 10 s is retired by the database, in a transaction of its own, and
everything it held is handed back in that transaction; its late writes are
refused. A Session with no Runtime is placed at its next owed input, up to
each Runtime's capacity ([runtimes](../services/agent-controller/runtimes/README.md)).

## Where SQL lives

The two Go processes hold no SQL and open no transaction. Each part works
through a store whose methods are whole operations; the PostgreSQL
implementations are shared packages:

| Store | Serves |
| --- | --- |
| `internal/runtimeapistore` | `runtimeapi` |
| `internal/deliverystore` | `delivery` |
| `internal/upkeepstore` | `upkeep` |
| `internal/hubstore` | Computer Hub |
| `internal/session`, `internal/sessionevent`, `internal/agent`, `internal/drive`, `internal/auth` and the others under `internal/` | the API, Auth and the event stream |
| `internal/runtimecontrol` | the writes of the control side that several stores need, each taking the caller's transaction |
| `internal/incharge` | the Agent Controller's way to a writing transaction and to its own time limits: each goes through the check that it is still the controller in charge |

The schema is defined in `internal/storage`, with its versions in a history
table, and is applied by `tetral-server init`. A second database engine is not
built; the stores are the place it would go.

## What a developer is told

**A developer uses the API and nothing else.** No answer and no event tells
them about a Runtime, a delivery, a binding, a cleanup or any other part
inside the Engine, and no request is refused because of the system's own
timing.

- Every internal failure reaches a developer as `internal error` and nothing
  more: over HTTP a `500` with the error type `api_error`; in a Session's
  events a `session.error` with the type `unknown_error`, the message
  `internal error` and `retry_status`, which says what the client does next
  (`retrying`: wait; `exhausted`: this turn is dead, send again; `terminal`:
  the Session ended).
- A request is refused only for a state the API itself shows: the Session or
  thread is deleted, archived, terminated or running. The system orders its
  own work: a request that meets work in progress inside is taken and applied
  when the inside allows.
- What the API shows as `idle` can be archived. An archive of a Session or a
  thread is never refused for inputs the Engine still holds for it; the
  archive voids the ones that have not started.
- The measure is the reference API (Claude Managed Agents). Where it documents
  what a request answers in a state, Engine answers the same.

**The cause goes to the operator.** For each such outcome the process writes
one declared record, `session.internal_error`, with the workspace, the
Session, the thread and the cause as a fixed code, and counts
`tetral_session_internal_errors_total{cause}`
(`workload.RecordInternalError`). Both are written once the outcome is
stored: an outcome whose transaction rolls back leaves neither. The entry
writes them for every request it answers `500`. The counter counts each one.
The log names the first 32 of one cause in a window one by one, so that an
operator can tell the Sessions apart, and counts the rest in
`diagnostic.suppressed`. The codes are listed in
[Agent Controller's README](../services/agent-controller/README.md#records-and-metrics).
Something that is allowed to be lost leaves a record when it is lost.

## Names

| Name | Is |
| --- | --- |
| Agent Controller | our process between the database and the Runtimes |
| Computer Controller | the customer's program that answers instance requests (`new`, `wake`) for its own machines |
| Runtime | one `tetral-agent-runtime` process; an *incarnation* is one start of it |
| binding | the row that says which Runtime incarnation holds a Session |
| owed work | what `delivery` reads from the rows: an input, a recovery, a configuration change, a deletion's cleanup |
| try | one committed decision to send, counted on the row (`delivery_tries`) |
| hand-back | the return of a Runtime's inputs to `queued` when it is retired, released or quiesced |
| idle release | the unbinding of a Session that sat idle past its time; the Runtime's command for dropping its hot state is `CleanupSession` |

## Measured against Neon and Temporal

The structure was compared, question by question, with the open-source sides
of Neon (`storage_controller`, `control_plane`, `test_runner`) and Temporal
(`cmd/server`, `common/persistence`, `tests`).

| Question | Engine | Neon | Temporal |
| --- | --- | --- | --- |
| How it is started | a launcher starts separate programs; dependencies come from a compose file the person starts | `neon_local init` and `start` start separate binaries | one program, `start --service=…` |
| Database account | one ordinary account for every process | one `database_url` | one account per store |
| Schema | defined in Go, versions in a history table, applied by `init` under an advisory lock | embedded migrations, run by the controller at start | SQL files per database, applied by a separate tool |
| Where SQL lives | stores of whole operations in shared packages; the processes hold none | one `persistence.rs` and query code in a few other files | strict: manager and store interfaces, one directory per database |
| Object store | an interface; a local folder by default, S3 otherwise | `LocalFs` beside S3 | archival to file or S3 |
| Settings | environment variables, derived by the launcher from one settings file in its home | `neon_local` writes each component's settings from one local file | one YAML file, plus dynamic configuration |
| Who may call whom | a role token signed by the launcher's key, checked by the callee | a JWT with a scope, the public key given to each component | optional mutual TLS |
| One controller | order at commit: a later incarnation wins and the earlier writes nothing | a leader row; the old leader is asked to step down, two can overlap | a lock on a shard's range in each state transaction |
| Membership of the nodes that work | a Runtime registers and reports; the database retires a silent one | nodes register with the controller, which heartbeats them | a gossip ring |
| Owed work | on the object's own row, committed with the state change; calls in flight held in memory | pending operations on a small table of their own; a reconcile on change and on a timer | task rows committed with the state |
| Calling out | decide and commit, send outside any lock, store the answer later | | validates and releases its lock before calling out |
| How it is tested | each path is one test that starts the real processes through the launcher on a real PostgreSQL and reads the rows ([integration](../integration/README.md)); together they reach every call of the API file, and each pull request runs them ([CI](testing.md#ci)) | Python tests that start the real binaries through `neon_local` | functional tests against a whole server started inside the test |

## Noted and left as it is

- Every record a Go process may write is declared in a table
  (`observability.json`), and a test fails on an undeclared one. This is
  heavier than either system above.
- Computer Hub carries a replica identity and notifies its other replicas by a
  PostgreSQL notification; with one entry process it notifies itself.
- No encryption between the processes.
- One database engine.

## What is not proven yet

The control side of every path is written. A path is proven when one
whole-system test drives it through the five processes. The paths that wait
for the Runtime, and the check that proves each, are the table in
[Agent Controller's README](../services/agent-controller/README.md#paths-not-yet-proven).
