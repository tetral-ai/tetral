# Runtime core

`tetral-runtime-core` holds the Runtime's types and the traits of its ports.
It does no I/O: the ports are implemented in `crates/ports`, the kernel's
primitives come from `crates/kernel`, and the messages of the protocols from
`crates/protocol`.

## Ports

| Trait | Operations | Error |
| --- | --- | --- |
| `AgentControllerCalls` | `deadline` and `call` of one method of `AgentControllerService` | `RuntimeFailure` with the gRPC status of the answer, or `DEADLINE_EXCEEDED` for a call past its deadline |
| `SessionEventWriter` | `append`, `settle_tool_result`, `write_request_end`, `finish_idle`, `commit_runtime_termination` | `SessionEventWriterError` |
| `ContextLoader` | `refresh_runtime_binding_token`, `commit_accepted_input`, `commit_control_input`, `read_agent_mail` | `RuntimeFailure` |
| `GatewayClient` | `stream_provider_request` | `GatewayClientError` |
| `TokenPort` | `outbound_token`, `runtime_id`, `role_of` | none: `role_of` answers the role a token verifies with, or none |

A call of `AgentControllerCalls` is a future that owns everything it needs. Its caller
races it against the stop signal of its Scope, or runs it as an attempt of a
durable write on the Spawner that a write of `SessionEventWriter` takes as its
owner, so that a stop does not cut the attempt.

A write answers `Committed`, `Duplicate` or `Stale`. A commit of an accepted
input and of a control input answers `BarrierStale` as an answer of its own.

## Deadlines of Agent Controller calls

`AgentControllerMethodPolicies::parse` reads `agent-controller-method-policy.json`, whose rows have
one of four kinds: `fixed`, `size_scaled`, `remaining_provider_budget` and
`no_deadline`. `agent_controller_method_deadline` gives the deadline of one call from its
row, the time of the call, the caller's remaining deadline and the size of the
encoded request. An override of `timeoutMs` applies to a `fixed` or a
`size_scaled` row; a row of the other two kinds refuses it.

## Errors and retries

`SessionEventWriterError` has the codes `unavailable`, `timeout`, `unknown`,
`schema_mismatch`, `ack_mismatch`, `superseded` and `unrepairable`. It is
retryable exactly when the outcome of its attempt is unknown: the attempt
passed its deadline, or Agent Controller's transport answered `UNAVAILABLE`,
`DEADLINE_EXCEEDED`, `INTERNAL` or `UNKNOWN`. Its code is `timeout` for
`DEADLINE_EXCEEDED` and for a passed deadline, `unavailable` for `UNAVAILABLE`,
`ABORTED` and `RESOURCE_EXHAUSTED`, and `unknown` for every other status, but
`UNKNOWN` is `unavailable` for a tool settlement and for an
`approval_review.failure` event.

`session_event_writer_retry_policy` makes 3 attempts, 100 ms before the second
and 300 ms before the third, of a retryable error. `input_commit_retry_policy`
has the same attempts and spacing, for a `RuntimeFailure` whose outcome is
unknown in the same sense.

## Values

Each kind of ID and each quantity with a unit is a type of its own in `ids.rs`.
A token's `Debug` form does not print the token.

## Session config and machine table

`parse_session_config` parses the text that the builder of
`internal/runtimeconfig` writes into one immutable `SessionConfig`:
`generation`, `model`, `system`, `drives`, the policy of the built-in toolset
and the same for each listed Agent. An entry that no code of the Runtime reads
(MCP toolsets, custom tools, `mcpServers`) does not make the text fail: of each
tool entry only `type`, `default_config` and `configs` are read, and every other
key is skipped without its value being interpreted, so a number beyond the
range of `f64` in a custom tool's schema installs. A text
that fails names its `generation` in `ConfigParseFailure` when the text holds
one. `parse_machine_table` parses the cold load's `machineTable` into one
`MachineRow` per computer. The tests parse the builder's golden files.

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

A request names a binding. Against the entry of its Session it is the held
binding, a later one (a higher generation), or neither; with no entry, or
after a `no_residency`, any binding is free to load.

| Operation | What the registry does |
| --- | --- |
| `ready` | A request whose deadline has passed changes nothing (`DeadlinePassed`), and one whose binding is neither the held one nor a later one is `BindingMismatch`. A later binding ends the held residency as a release does and then goes on as the first request of a Session that is not in memory, without waiting for the earlier Scope. A Session in memory is answered at once; one that is not, with every place taken, is `CapacityExceeded`. The first request for a Session that is not in memory opens the Session Scope, a child of the process Scope, starts the cold load there and adds the request to the entry's waiters; a later request while it loads joins them. A request that is cancelled loses nothing for the others. The load parses the config, the machine table and the two retry budgets once and starts the Session's task. A watch, a task of the registry's Scope, joins the load and then the Session's task and reports both to the registry. When the load ends, the registry answers every waiter. A load that fails or panics removes the entry and closes the Scope; a config that does not parse writes `config.parse_failed`, and a panic writes one `task.defect` with the Session's fields. The next request loads the Session anew. |
| `apply_config` | A binding that is neither the held one nor a later one is `BINDING_MISMATCH`; a later one is `no_residency` and leaves the held residency. Then the table in flight: the same identity waits for the request in flight, another identity is refused `IDENTITY_CONFLICT`. A Session that is not in memory is `no_residency`. Then the memo: the same generation with the same digest is `duplicate`, with another digest `IDENTITY_CONFLICT` and one `config.identity_conflict` record. A Session that is loading takes the request when its load ends, and a load that fails answers it `no_residency`. A generation equal to or below the installed one is `duplicate` and its text is not parsed. Otherwise the text is parsed; a text that does not parse, or names another generation, is refused `CONFIG_INVALID` with one `config.parse_failed` record. A newer generation replaces the installed config whole and is `applied`. `applied` and `duplicate`, of the installed generation or of an older one, set the memo and the fence of the residency that took the request. A `no_residency` ends that residency's memo and fence at once: from then on, until the cleanup's release takes its Scope, a request that matches no operation in flight is `no_residency` under any binding, and no later settlement of that residency sets them again. The table in flight is checked first, so a request that joins an operation in flight still waits for its answer, and one that brings another identity is refused `IDENTITY_CONFLICT`. A request that waited in flight gets `duplicate` when the first was `applied` or `duplicate`, and the first's answer otherwise: `no_residency` or its rejection. |
| `cleanup` | It is addressed by its binding and checked against the table in flight only: the same identity waits for the request in flight, another is `IDENTITY_CONFLICT`. When the entry of the Session holds that binding, the residency ends, loading or resident: the entry leaves the registry, a load's waiters are answered a cancelled load and its waiting config requests `no_residency`, a resident Session is told it was deleted when the reason is `OPERATOR_REQUESTED`, and the Session Scope drains in a task of the registry's Scope. Any other binding ends nothing. The answer is `completed` at once when no residency of that Session and binding is draining, and otherwise when the last of them has drained. A request that waited in flight gets `duplicate` when the first was `completed`. |
| `admit`, `check_fence` | An input that starts no load, under the held binding, is given the resident Session, or waits for its load. Under a later binding it finds no Session (`Absent`) and the held residency stays. `check_fence` refuses only a binding that is neither the held one nor a later one. |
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
