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
status of the answer, or `DEADLINE_EXCEEDED` for a call past its deadline.
`call_storing` is a call that also gives the bytes the Agent Controller stores
for it and the request only names; `commit_input` gives the bytes of the
messages it commits. A call is a future that owns everything it needs. `GrpcAgentControllerCalls`
implements it over the generated client and a `PeerChannel`, and the testkit's
fake implements it in memory.

`AgentControllerAdapter` wraps that seam and implements `ContextPort`,
`TurnPort`, `MachineToolPort`, `SubAgentPort` and `ProcessPort`. It asks `LoadContext` once for a Session and its
first thread, reads the pages of `ReadInputContent` that a load or an
interrupt's receipt still owes, and decodes the whole answer into a
`ThreadSnapshot` (`thread_load.rs`): a history that starts at the latest
compaction, the inputs that fit a delivery, and a 32-byte digest in place of a
notice's payload. A row that would not fit a delivery is held back with every
row after it (`command_measure.rs`). The stored prompt's announced state is
decoded into its generation, drives, computers and tools, and one that does not
decode makes the load malformed. Every `LoadContext` names the bytes of
developer messages that the Runtime lists (`developer_message_budget_bytes`),
and the load gives the rows that Agent Controller answers under it, each with
its input, its accept order, its stored bytes and its messages, with the word
that earlier rows were left out, and the automatic denials of the thread's
open run. A row with no input ID, no stored bytes, a content that does not
parse, or an order that does not rise makes the load malformed.
`read_developer_messages` asks the same `LoadContext` for a thread's scope and
reads only those rows. A notice append is sent up to three times
under the same key; its entry holds the text that Agent Controller answers,
or the sent text when the answer names none.

A request end is read against what was asked: a retry is answered
`rescheduled` with an RFC 3339 deadline, or `ordinary` when the retry was not
given, and every other end `ordinary`. An answer without its event ID, with a
sequence outside 1 to 2^53 - 1, or with an interrupt tool result that is not
well formed, is a `schema_mismatch`. An event, a request end or an idle that
the thread's interrupt refuses is answered `BarrierStale`. A committed input
carries the entries it stored, which must be as many as its sequences and in
their order. A request end that settles an interrupt carries the entry that
says the reply was cut, and the adapter then reads that interrupt's receipt
under the same identity.

A tool call is sent through five methods (`machine_tool_adapter.rs`):
`AdmitToolCall`, `AdmitToolControl`, `SettleMachineCallResult` and
`CancelToolCall`, each an attempt of a durable write under its method's
deadline, and `AwaitToolCall`, which has none. Each is sent up to three times
under the same tool-use event when the answer is `UNAVAILABLE` or
`DEADLINE_EXCEEDED`, so a call may be asked for twice and is run once. An
admission answered `INVALID_ARGUMENT` or `ALREADY_EXISTS` is an answer of its
own, and a wait answered `FAILED_PRECONDITION` reads as settled, since the
call's row is already closed. A result that the Runtime writes itself, a
denial or an error text, goes through `SettleToolResult`, and a command's end
through `CommitTaskNotificationResult`, whose `parked` and `rejected` answers
both read as an end that owes the model nothing.

A call about a sub-agent is sent through eight methods
(`sub_agent_adapter.rs`). `ListChildThreads` and `ReadAgentMail` are reads,
and `AwaitChildInterrupt` is a wait without a deadline; each is sent again
when the answer is `UNAVAILABLE` or `DEADLINE_EXCEEDED`. `CreateSubagentThread`,
`DeliverInterAgentMail`, `AdmitChildInterrupt`, `MarkChildThreadActive` and
`SettleSubAgentCall` are attempts of a durable write under the call's
tool-use event, sent up to three times, and a `duplicate` answer reads as the
first one. A mail's delivery ID is the call's event and the target thread. An
inline child is created under its task name. A child row without a thread ID
or a task name, and an answer without its outcome, make the answer malformed.
`CreateSubagentThread`, `DeliverInterAgentMail` and `SettleSubAgentCall`
answer the stored part of a reply's call or the outcome of a script's call
(`Written`), and an answer with both or with neither is malformed.
A thread's idle write carries the completion mail of a child.

A loaded sub-agent thread names its task, and one without a name makes the
load malformed. An open call of `spawn_agent`, `send_message`,
`interrupt_agent`, `close_agent` or `resume_agent` that may run is loaded as
admitted, so the thread settles it and does not run it again. The entries a
child inherits keep their kind, source, input key and model request.

A stored tool result is a text or a list of one or more parts, each a text or
a stored attachment with its media type (`tool_results.rs`); any other form
makes the load or the answer malformed.

A termination is sent in one of the three forms that Agent Controller admits:
a provider failure with its code and message, `runtime_invalid_sequence` and
`runtime_persistence_exhausted`.

A request's start names its kind: `agent_provider_request` for a thread's
turn and `approval_reviewer` for a request of a review. A request of a review
that does not finish ends as `Unfinished`: an error with its kind, or
`runtime_interrupted` for one that was stopped, with no turn error, no retry
and no interrupt.

`ReviewPort` is seven operations of a review (`review_adapter.rs`). Each is
sent up to three times, again when the answer is `UNAVAILABLE` or
`DEADLINE_EXCEEDED`; an attempt is bounded by its method's deadline and, once
begun, is awaited to its end. `write_record` is sent as every write of a
session event is.

| Operation | Method | Scope | Answer |
| --- | --- | --- | --- |
| `ensure_trunk` | `EnsureApprovalReviewerTrunk`, under the key `reviewer_trunk:<reviewed thread>` | reviewed thread | the reviewer thread, or stale |
| `ensure_sidecar` | `EnsureApprovalReviewerSidecar`, under the review's ID | reviewed thread | the reviewer thread, or stale |
| `admit_review` | `AdmitApprovalReviewInput` | reviewed thread | the input, or stale |
| `open_review` | `CommitInputs` with the opening texts | reviewer thread | the context sequence of the one entry that holds the texts, or stale |
| `write_record` | `WriteEvent` of `approval_review.decision` or `approval_review.failure`, under the write `rwrite_<review>_decision` or `rwrite_<review>_failure` | reviewer thread | the event |
| `close_out_call` | `CloseOutApprovalReviewerCall` | reviewer thread | the call's stored result, or stale |
| `close_reviewer` | `CloseApprovalReviewer`, naming the record or the request end that settled the review | reviewed thread | closed, refused, or stale |

A `committed` and a `duplicate` answer read the same. An answer without its
outcome, without the thread or the input it names, without a result, or with
sequences that are not one for each text in rising order is malformed. The
record's payload names the review, the reviewed thread, the model request,
the call and its tool, then the decision's four fields or the failure's kind
and message. `FAILED_PRECONDITION` of `CloseApprovalReviewer` reads as
refused; every other failure is the call's.

## Scripts

`AgentControllerAdapter` implements `ScriptPort` (`script_adapter.rs`) over
three seams: the script host (`script_host.rs`) for a script's session, its
cells and the answers to its calls; Agent Controller for the rows and events
of a script and of its calls; and the MCP Connector (`mcp_connector.rs`) for
the tools of a remote MCP server.

| Operation | Method | Answer |
| --- | --- | --- |
| `declare_call` | `WriteEvent` of `agent.tool_use`, `agent.custom_tool_use` or, when the call names a server, `agent.mcp_tool_use` with `mcp_server_name`; the route of a remote MCP call is `mcp_execute` | the write's result with the event |
| `write_call_result` | `SettleToolResult`; a denial and a result that Agent Controller holds are sent with no output, a thrown text as an error output, and data with the text that its event shows | the write's result with the call's outcome |
| `write_script_result` | `SettleToolResult` with the script's state and its merged drive sync; a text is `{type:"text", text}` and a picture `{type:"media", attachmentRef}` with no media type, which Agent Controller takes from the stored attachment | the stored result, in which a reference that names no stored picture of the Session is a text |
| `settle_script_completion` | `SettleScriptCompletion` with the output, cut and drive sync of a script that ended while the Runtime watched it, in the form of `write_script_result` | the stored entry, committed or duplicate; already closed; left to the thread's interrupt, which refuses it as any write; or stale |
| `settle_lost_script` | `SettleLostScript` with the cause, the turn's end or a loss | the results it wrote and whether a notice is owed; left to the thread's interrupt; or stale |
| `running_scripts` | `ReadRunningScripts` | the executions of the thread stored as running, or stale; an answer with neither is malformed |
| `settle_call` | `SettleMachineCallResult` | the call's outcome, the model session of a command that still runs, and `Run::DidNotRun` when the outcome says `not_run`; or stale |
| `list_remote` | the Connector's `ListMcpTools` with the server, the thread's agent when it is a listed agent, and `refresh` for a list read again | the server's title and tools, or the kind of the failure |
| `list_local` | `ListLocalMcpTools` with the names of the local servers, page after page, each asked `after` the position the page before named as `next`, under the 32 MiB attachment bound | one report for each computer and server: the server's title, its tools and the instant of the report; a `stale` answer, a failed call, a page that names a `next` and holds no list and a report that cannot be read are an unreadable list |
| `run_remote` | `RefreshRuntimeBindingToken`, then the Connector's `RunMcpTool` with that token, bounded by `TETRAL_RUNTIME_MCP_CALL_TIMEOUT_MS` | completed, the failure with its message, refused, custody lost, unanswered, or unproven when the token was not refreshed |
| `read_remote_result` | `ReadMcpToolResult` | the result held, none, or stale |

A request to the Connector carries the Runtime's bearer token,
`tetral-runtime-id`, `x-tetral-session-id` and `traceparent`. A failed list
is read by its trailing metadata `tetral-mcp-failure-kind`:
`server_unavailable`, `credential_unavailable`, `discovery_timeout` or
`manifest_invalid`; any other failure is unreadable and writes one
`tool.mcp_fault`. Of a run, `INVALID_ARGUMENT`, `PERMISSION_DENIED`,
`UNAUTHENTICATED` and `FAILED_PRECONDITION` are a refusal, which writes
`tool.mcp_fault`; every other status and a passed limit are no answer. A
failure the Connector reports in its answer is read by its `error_kind` and,
for a connection failure, a timeout or an invalid input, by `call_sent`: an
invalid input refused before the send, such as `tool not available`, did not
run. An internal error, no kind and a kind this Runtime does not know leave
the outcome unconfirmed whatever `call_sent` says (`run_of`).

## Gateway

`ProviderStreams` is the one seam to `ProviderGatewayService`:
`stream_provider_request` of one `EncodedProviderRequest`, answered by a
stream of events. `GrpcGatewayClient` implements it over a `PeerChannel` and a codec that sends
the request's bytes as they are, and the testkit's fake implements it in
memory. `EncodedProviderRequest::of` is the only way to make one: it encodes
the request once and refuses one above the Gateway's send bound
(`MaxProviderRequestMessageBytes` of the content limits), so a request above
the bound reaches no Gateway. It carries the identities that the records of
the call name (`identified`).

`GatewayModel` implements `ModelPort` over the two seams. For each request it
asks `RefreshRuntimeBindingToken` for the thread's binding, builds the
`ProviderRequest` from the frozen prompt, the offered tools and the history,
and streams it. A tool result is sent as its text or as its parts.
The model of a turn's request and of a summary's carries the thread's effort,
from the Session's configuration, as the variant; it is empty where the
provider's address decides the effort.
A request of a review is of the kind `APPROVAL_REVIEWER`: its model carries
the review's effort as the variant, its system is the one segment
`APPROVAL_REVIEWER_POLICY` with the stable cache hint, its output schema is
the answer schema, and it offers the reviewer's read-only command or no tool.
Each frame must carry the sequence after the one before it. A provider error
becomes a `ModelFailure` of the provider, retryable when the Gateway says
`retryable` and not `fatal`; an unreachable Gateway is retryable; so is a
`RefreshRuntimeBindingToken` that ended `UNAVAILABLE`, `DEADLINE_EXCEEDED` or
`CANCELLED`, which is a read and reached no model; a refusal
of the Gateway, a frame out of order and an event that this Runtime does not
read are final.

## Connections to the Agent Controller and the Gateway

Both servers retire a connection by its age: they announce it, serve the
requests they hold, and take no new one. `PeerChannel` (`peer_channel.rs`)
keeps the Runtime's connection to each of the two. One task owns it: it dials
when a request first needs a connection, keeps at most one dial in progress,
answers every waiting request with that dial's result, and numbers each
connection with a generation. A dial has 20 seconds and belongs to no request:
a request whose deadline passes or whose caller leaves stops waiting, and is
not sent when the connection opens.

A request is handed to a second connection in one case only: the HTTP/2 client
gives the request itself back, which it does only for a request of which it
wrote nothing. The request then goes to a connection of a later generation
than the one that refused it, so a late refusal of an old connection never
replaces a newer one, and the requests refused together share one dial. The
request keeps its identity, its trace and its deadline: `grpc-timeout` is
written again with the time that is left. A second return ends the call
`UNAVAILABLE`. Every other failure reaches the caller as it came. No status,
message or timing makes the channel send a request again, and an open stream
stays on the connection it started on until it ends. The Script Host and the
MCP Connector are dialed through `tonic`'s own channel.

`PeerCall` (`peer_call.rs`) writes what became of a call:

| Record | Written when |
| --- | --- |
| `runtime_peer_connection_handed_off` | a request that came back unsent goes to a new connection |
| `runtime_peer_call_failed` | a call ended `CANCELLED`, `UNKNOWN`, `DEADLINE_EXCEEDED`, `RESOURCE_EXHAUSTED`, `ABORTED`, `INTERNAL`, `UNAVAILABLE` or `DATA_LOSS` |
| `runtime_peer_call_abandoned` | the caller left before the answer ended |

Each names the peer, the method, the connection's generation, the number of
handoffs, whether the peer acknowledged the call, whether output had started,
and the identities that the request carried. `delivery` is `not_sent` only
when the client gave the request back or no connection opened,
`acknowledged` once the peer answered with headers or a status of its own, and
`unknown` in every other case. A `CANCELLED` call is recorded as that and
never as a retired connection, since its status does not tell which it was.

## Review policy file

`PolicyFile` implements `ReviewPolicyPort` over the file that
`TETRAL_RUNTIME_APPROVAL_REVIEWER_POLICY_FILE` names. One task keeps the
file's path and answers each `read` by reading the file then, so an edit of
the file applies from the next review with no restart, and a review keeps the
text that it read. The text is the file's, unchanged. A file that is missing,
not readable, not valid UTF-8, empty or of white space only, or larger than
65,536 bytes answers as the built-in policy and writes the `WARN` record
`reviewer.prompt_file_fallback`, whose `error.code` names the cause
(`missing`, `unreadable`, `not_utf8`, `empty`, `too_large`); the task writes
at most one such record in a minute. With no file named, no task runs, every
`read` answers the built-in policy, and nothing is recorded. A review of a
Session that has `reviewer_instructions` reads no policy: it judges by the
Session's text.

## Deadlines of Agent Controller calls

`AgentControllerMethodPolicies::parse` reads `agent-controller-method-policy.json`, whose rows have
one of four kinds: `fixed`, `size_scaled`, `remaining_provider_budget` and
`no_deadline`. `agent_controller_method_deadline` gives the deadline of one call from its
row, the time of the call, the caller's remaining deadline and the size of the
encoded request, to which `call_storing` adds the bytes it was given. An override of `timeoutMs` applies to a `fixed` or a
`size_scaled` row; a row of the other two kinds refuses it.
