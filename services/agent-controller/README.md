# agent-controller

Agent Controller (`cmd/tetral-agent-controller`) is the one process between
the database and the Runtimes. Everything a Runtime stores goes through it,
and everything a Runtime is told comes from it. It has no public address: a
developer never reaches it, and nothing it says reaches a developer (see
[What a developer is told](../../docs/architecture.md#what-a-developer-is-told)).

It has four parts, each a package:

```
                       PostgreSQL (the only source of truth)
                          ▲                 ▲              ▲
             writes for   │        reads rows, commits     │ periodic
             the Runtime  │        decisions and answers   │ passes
                    ┌─────┴─────┐   ┌───────┴───────┐  ┌───┴────┐
 Runtime ──gRPC──▶  │ runtimeapi │   │   delivery    │  │ upkeep │
 TS services ─────▶ │            │   │ scan→decide→  │  │        │
                    └───────────┘   │ send→store    │  └────────┘
                                    └───────┬───────┘
                                            │ gRPC commands
                                            ▼
                                         Runtime
                    ┌──────────────────────────────────────────┐
                    │ runtimes: commands to a Runtime, and the │
                    │ retirement of a silent one               │
                    └──────────────────────────────────────────┘
```

| Part | What it does | Its README |
| --- | --- | --- |
| `runtimeapi` | the gRPC service (`AgentControllerService`, 38 calls) that the Runtime and the gateway call: load a context, commit inputs, write events, settle tools, resolve attachments | [runtimeapi](runtimeapi/README.md) |
| `delivery` | finds what a Session is owed from its rows and delivers it to a Runtime | [delivery](delivery/README.md) |
| `upkeep` | the periodic work: idle Sessions released, computer requests timed out, retention, drive cleanup | [upkeep](upkeep/README.md) |
| `runtimes` | the client that sends a command to a Runtime, with a time limit for each command, and the observer that retires a Runtime that stopped reporting | [runtimes](runtimes/README.md) |

No Go file under `services/agent-controller` holds SQL or opens a transaction.
Each part works through a store whose methods are whole operations; the
PostgreSQL implementation of each is a shared package:

| Part | Store package |
| --- | --- |
| `runtimeapi` | `internal/runtimeapistore` |
| `delivery` | `internal/deliverystore` |
| `upkeep` | `internal/upkeepstore` |
| all three, and the public entry | `internal/runtimecontrol`: the writes of the control side that more than one store needs (binding, placement, retirement, hand-back, a thread's repair), each taking the caller's transaction |

## One controller

Each start registers a later number in the one-row table
`agent_controller_incarnation` (`runtimecontrol.RegisterControllerIncarnation`).
Every decision of `delivery`, every idle release of `upkeep` and every
retirement of a Runtime for silence checks that number in the transaction
that commits it; a process that finds a later number has been replaced: it
changes no stored field, writes `agent_controller.replaced` and exits
(`runtimecontrol.ErrControllerReplaced`). The observer of `runtimes` reads the
number at each look, every 2 s, so a replaced controller exits also when
nothing is owed. So two controllers can overlap for a moment at a restart and
only the later one writes, and a Runtime is retired, and its report taken, by
the settings of the controller in charge alone
(`TestEngineChainAReplacedControllerExitsAndRetiresNoRuntimeByItsOwnSettings`,
`TestEngineChainAReplacedControllerRenewsNoRuntimeByItsOwnSettings`).
`runtimeapi` checks the number wherever it decides whether a Runtime is in
time: at each report, which a replaced controller refuses without moving the
Runtime's time, and at each write of a Runtime, which is otherwise authorised
by the Session's current binding.

## Start and stop

Start, in order: read the settings (any bad value ends the start); open the
database and verify the schema and the account; open the object store;
register the incarnation; build the three stores and the command client; start
four loops (the listener for PostgreSQL notifications that wakes `delivery`,
the delivery controller with its observer, the upkeep resident, the listener
for tool execution results that `runtimeapi`'s waits use) and the two
attachment collections; then serve gRPC and the health, readiness and metrics
routes.

Stop (SIGINT or SIGTERM): readiness goes down, gRPC drains within
`TETRAL_DRAIN_TIMEOUT_MS`, the loops are cancelled and joined, then the command
channels, the object store and the database close. A call to a Runtime that is
in flight at the stop has its decision committed already; the next controller
reads the row as owed and decides again.

## What is owed, and where it is stored

Nothing is stored twice. There is no queue, no job row and no lease; the row
that describes a thing is also the record that it is owed.

| Owed work (`deliverystore.OwedWork.Kind`) | Read from | Is owed while |
| --- | --- | --- |
| `runtime_input`: a message, an interrupt, a tool confirmation, mail, a task notification, a notice | `session_runtime_inbox` | its status is `queued` or `delivering`, it is not marked refused, and (when a run holds it) its tries are below the limit; an interrupt also while it is `accepted`, or committed and still the mark of an open run |
| `runtime_recovery`: a thread whose Runtime was lost or released with work unfinished | `session_threads.recovery_id` | the column is set |
| `runtime_config_update` | `sessions.config_generation` against `session_runtime_bindings.config_generation` | the Session is bound and its generation is the later one |
| `session_delete_cleanup` | `sessions.delete_cleanup_id` | the Session is deleted and `delete_cleanup_finished_at` is empty |

The columns of `session_runtime_inbox` that carry a delivery:
`delivery_tries` (one for each committed decision to send), `delivery_call_id`
(the identity of the call the decision made; an answer is stored only if it
carries it and the row is still `delivering`), `delivery_refused` (a Runtime
refused the input for good under the present binding; cleared by a hand-back).
On `session_threads`: `recovery_tries`, and `run_interrupted_by` (the
interrupt that marked the open run; cleared by the statements that end a run).

The limit is `runtimeinput.MaxDeliveryTries`, 10. An interrupt's limit is one
below, so its last opportunity is left for ending the thread.

## Settings

`tetral-server start` sets them all. Durations ending in `_MS` are positive
milliseconds.

| Setting | Default | Meaning |
| --- | ---: | --- |
| `TETRAL_AGENT_CONTROLLER_GRPC_ADDR` | `:9090` | the gRPC address of `runtimeapi` |
| `TETRAL_AGENT_CONTROLLER_HTTP_ADDR` | `:8080` | `/ready`, `/health`, `/metrics` |
| `TETRAL_DATABASE_URL` | | the one database account |
| `TETRAL_RUNTIME_BINDING_TOKEN_HMAC_KEY` | | signs the per-thread token a Runtime shows the gateway |
| `TETRAL_AGENT_CONTROLLER_SESSION_IDLE_CLEANUP_MS` | 1800000 | how long a Session stays bound after it goes idle |
| `TETRAL_AGENT_CONTROLLER_DELIVERY_MAX_SESSIONS` | 8 (at most 256) | Sessions `delivery` works on at once |
| `TETRAL_AGENT_CONTROLLER_DELIVERY_SCAN_INTERVAL_MS` | 2000 | the periodic scan, beside the wake by notification |
| `TETRAL_AGENT_CONTROLLER_ADMISSION_TIMEOUT_MS` | 3000 | the commit of a tool call's admission |
| `TETRAL_AGENT_CONTROLLER_RELEASE_RUNTIME_BINDING_TIMEOUT_MS` | 5000 | one `ReleaseRuntimeBinding` |
| `TETRAL_AGENT_CONTROLLER_ATTACHMENT_LIFETIME_SECONDS` | 3600 | how long an image store attachment stays live |
| `TETRAL_AGENT_CONTROLLER_UPKEEP_INTERVAL`, `TETRAL_AGENT_CONTROLLER_UPKEEP_DRIVES_INTERVAL`, `TETRAL_AGENT_CONTROLLER_REQUEST_CLAIM_TIMEOUT`, `TETRAL_AGENT_CONTROLLER_REQUEST_PENDING_EXPIRY` | see [upkeep](upkeep/README.md) | the passes of `upkeep` |
| `TETRAL_RUNTIME_REGISTER_TIMEOUT_MS`, `TETRAL_RUNTIME_REPORT_TIMEOUT_MS`, `TETRAL_RUNTIME_REPORT_INTERVAL_MS`, `TETRAL_RUNTIME_PROCESS_FRESHNESS_MS` | 5000, 1000, 2000, 10000 | a Runtime's registration and reports; one silent for the freshness time is retired |
| `TETRAL_RUNTIME_<COMMAND>_TIMEOUT_MS` | 30000 each | the time limit of one command to a Runtime ([runtimes](runtimes/README.md)) |
| `TETRAL_PROVIDER_RESCHEDULE_BUDGET`, `TETRAL_COMPACTION_RESCHEDULE_BUDGET` | 3, 2 | how often a turn is started again after a failed model request (0 to 10) |
| `TETRAL_DRAIN_TIMEOUT_MS`, `TETRAL_CANCEL_JOIN_TIMEOUT_MS` | 40000, 5000 | shutdown |
| `TETRAL_ROLE_PUBLIC_KEY`, `TETRAL_ROLE_TOKEN` | | the role token it checks on every call and sends on every command |

The object store's and the database pool's settings are those of
`internal/blob` and `internal/dbconnect`.

## Who may call it

Every call carries a role token, signed with the key `tetral-server init`
made and checked by `runtimeapi` (`runtimeapi.MethodAuthorizer`):

| Role | Calls |
| --- | --- |
| `runtime` | the 33 calls of a Runtime |
| `gateway` | `ResolveTransientAttachment`, `ResolveAttachment` (its part provider-gateway); `ClaimMcpToolResult`, `CommitMcpToolResult`, `RelinquishMcpToolResult` (its part mcp-connector) |

Agent Controller itself calls a Runtime with the role `agent-controller`.

## Records and metrics

One table declares every record the process may write
(`observability.json`); a record that is not declared fails the test that
writes it. A failure is written through `workload.WriteFailure` with a code
declared under its event.

**An internal failure that ends something for a developer** is recorded
once, after the transaction that stores its outcome has committed
(`runtimecontrol.RecordInternalErrorTx`, which hands
`workload.RecordInternalError` to the transaction's `AfterCommit`): a
transaction that rolls back records and counts nothing. The record is
`session.internal_error` with the workspace, Session and thread, the cause as
a fixed code, and as fields of their own the input (`runtime.input.id`) and
its tries (`delivery.tries`, `delivery.max_tries`) where there is one; the
counter is `tetral_session_internal_errors_total{cause}`. The developer
receives `internal error` and nothing else. The codes: `delivery_exhausted`,
`input_rejected`, `interrupt_exhausted`, `recovery_exhausted`,
`released_before_continuation`, `runtime_lost`, `runtime_terminated`,
`subagent_mail_exhausted`, and, written by the public entry for a request it
answers `500`, `request_failed` (with `request.id` and `http.route`).

`delivery` writes one `delivery.step` record for each look at owed work and
counts `tetral_agent_controller_delivery_steps_total{outcome}`
(`done`, `failed`, `paused`, `refused_for_good`); `upkeep` and `runtimes`
write the records their READMEs name.

## Paths not yet proven

The control side of every path is written. A path is **proven** when one test
on the whole-system fixture ([integration](../../integration/README.md))
drives it through the four real processes and reads the rows. The Runtime
today accepts an input and a configuration and releases a Session; it answers
`unimplemented` to five commands, so their paths cannot be proven yet.

`delivery/paths-not-yet-proven.json` is the table of those paths, and
`integration/static/delivery_paths_not_yet_proven_test.go` compares it with
the commands the Runtime's handlers answer `unimplemented`. When a change
makes the Runtime serve one of them, that check fails until the path's line
leaves the table, which is done together with the test that proves the path.

| Path | The Runtime's command | State | The check that proves it |
| --- | --- | --- | --- |
| an ordinary message; an input that starts no run | `AcceptInput`, `AcceptNonStartingInput` | delivered and accepted today; the Runtime does not run a turn yet, so nothing is committed | accepted once under the binding the database names: `TestEngineChainK4…`, `K5…`, `K6…`, `K7…`. The commit by the run that took it, and a refusal turned into a rejection: with the agent loop |
| a configuration change | `ApplyRuntimeConfig` | served by the Runtime | not written: change an agent's configuration on a bound Session, read `session_runtime_bindings.config_generation` reach the Session's |
| idle release | `CleanupSession` | served by the Runtime; the release itself is one transaction in `upkeep` | written for an archived Session (`TestEngineChainAnIdleSessionIsArchivedWhileARuntimeHoldsItsMessageAndTheRuntimesCommitIsRefused`: its binding is released); not written for a Session idle past its time, whose Runtime's place must be free for another Session |
| deletion cleanup | `CleanupSession` | served by the Runtime | not written: delete a bound Session; its binding and its image attachments are gone and `sessions.delete_cleanup_finished_at` is set. `TestEngineChainK4…` reads only that a deleted Session's input reaches no Runtime |
| a silent Runtime retired, its Sessions and inputs handed back | none | proven | `TestEngineChainK4…` |
| a Runtime started again; a new incarnation while the old lives | none | proven | the two `TestEngineChainK5…` |
| a message with no Runtime uses no try | none | proven | `TestEngineChainK6…` |
| Runtimes of different capacities | none | proven | `TestEngineChainK7…` |
| an interrupt of a running thread | `Interrupt` | in the table | an interrupt during a turn ends the run once, cancels the messages it overtook, and the closeout stays owed on that interrupt's tries when its answer is lost |
| the recovery of a thread | `RecoverThread` | in the table | a thread with an open run whose Runtime is killed continues on another Runtime; a later recovery replaces an earlier one with no error |
| mail between agents | `AcceptAgentMail` | in the table | a sub-agent's mail reaches its target thread once; at the limit the sender gets its own outcome |
| a task notification | `AcceptTaskNotification` | in the table | a finished task's notice reaches the thread that started it once; one for a closing thread is parked |
| a tool confirmation | `ResolveToolConfirmation` | in the table | an allowed call goes on once and gets one result, however many deliveries that takes |
| the 20 calls of `runtimeapi` nobody calls yet (sub-agents, approval review, child control, machine tool calls) | | moved unchanged | with the units that make the Runtime call them |

Known and not built: a non-starting input admitted before a configuration
change keeps its place in the order. Today every input except an interrupt
waits while a configuration change is owed.
