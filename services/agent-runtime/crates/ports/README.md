# Runtime ports

`tetral-runtime-ports` implements the port traits of `crates/core` once each,
over gRPC and HTTP, and is the only crate that turns a message of a protocol
into a type of `crates/core` or back. No error of a dependency leaves this
crate: each is mapped to `RuntimeFailure`, `TurnWriteError` or
`GatewayClientError`, and a cause appears only as the sanitized `Cause` that a
record carries.

## Agent Controller

`AgentControllerCalls` is the one seam to `AgentControllerService`: `deadline`
and `call` of one method, whose error is a `RuntimeFailure` with the gRPC
status of the answer, or `DEADLINE_EXCEEDED` for a call past its deadline. A
call is a future that owns everything it needs. `GrpcAgentControllerCalls`
implements it over the generated client, and the testkit's fake implements it
in memory.

`AgentControllerAdapter` wraps that seam and implements `ContextPort`,
`TurnPort` and `ProcessPort`. It asks `LoadContext` once for a Session and its
first thread, reads the pages of `ReadInputContent` that a load or an
interrupt's receipt still owes, and decodes the whole answer into a
`ThreadSnapshot` (`thread_load.rs`): a history that starts at the latest
compaction, the inputs that fit a delivery, and a 32-byte digest in place of a
notice's payload. A row that would not fit a delivery is held back with every
row after it (`command_measure.rs`).

A request end is read against what was asked: a retry must be answered
`rescheduled` with an RFC 3339 deadline, and every other end `ordinary`. An
answer without its event ID, with a sequence outside 1 to 2^53 - 1, or with an
interrupt tool result that is not well formed, is a `schema_mismatch`.

## Deadlines of Agent Controller calls

`AgentControllerMethodPolicies::parse` reads `agent-controller-method-policy.json`, whose rows have
one of four kinds: `fixed`, `size_scaled`, `remaining_provider_budget` and
`no_deadline`. `agent_controller_method_deadline` gives the deadline of one call from its
row, the time of the call, the caller's remaining deadline and the size of the
encoded request. An override of `timeoutMs` applies to a `fixed` or a
`size_scaled` row; a row of the other two kinds refuses it.
