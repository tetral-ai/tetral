# Runtime core

`tetral-runtime-core` holds the Runtime's types and the traits of its ports.
It does no I/O: the ports are implemented in `crates/ports`, the kernel's
primitives come from `crates/kernel`, and the messages of the protocols from
`crates/protocol`.

## Ports

| Trait | Operations | Error |
| --- | --- | --- |
| `BridgeCalls` | `deadline` and `call` of one method of `AgentRuntimeBridgeService` | `RuntimeFailure` with the gRPC status of the answer, or `DEADLINE_EXCEEDED` for a call past its deadline |
| `SessionEventWriter` | `append`, `settle_tool_result`, `write_request_end`, `finish_idle`, `commit_runtime_termination` | `SessionEventWriterError` |
| `ContextLoader` | `refresh_runtime_binding_token`, `commit_accepted_input`, `commit_control_input`, `read_agent_mail` | `RuntimeFailure` |
| `GatewayClient` | `stream_provider_request` | `GatewayClientError` |
| `TokenPort` | `outbound_token`, `review` | `RuntimeFailure` |
| `RoutingProxyPort` | `readiness`, `sds_state` | `RuntimeFailure` |

A call of `BridgeCalls` is a future that owns everything it needs. Its caller
races it against the stop signal of its Scope, or runs it as an attempt of a
durable write on the Spawner that a write of `SessionEventWriter` takes as its
owner, so that a stop does not cut the attempt.

A write answers `Committed`, `Duplicate` or `Stale`. A commit of an accepted
input and of a control input answers `BarrierStale` as an answer of its own.

## Deadlines of Bridge calls

`BridgeMethodPolicies::parse` reads `bridge-method-policy.json`, whose rows have
one of four kinds: `fixed`, `size_scaled`, `remaining_provider_budget` and
`no_deadline`. `bridge_method_deadline` gives the deadline of one call from its
row, the time of the call, the caller's remaining deadline and the size of the
encoded request. An override of `timeoutMs` applies to a `fixed` or a
`size_scaled` row; a row of the other two kinds refuses it.

## Errors and retries

`SessionEventWriterError` has the codes `unavailable`, `timeout`, `unknown`,
`schema_mismatch`, `ack_mismatch`, `superseded` and `unrepairable`. It is
retryable exactly when the outcome of its attempt is unknown: the attempt
passed its deadline, or Bridge's transport answered `UNAVAILABLE`,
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
(MCP toolsets, custom tools, `mcpServers`) does not make the text fail. A text
that fails names its `generation` in `ConfigParseFailure` when the text holds
one. `parse_machine_table` parses the cold load's `machineTable` into one
`MachineRow` per computer. The tests parse the builder's golden files.
