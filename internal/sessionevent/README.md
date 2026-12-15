# internal/sessionevent

Admits public Session events and appends them to the durable event ledger. The
admission transaction validates the Session and target Thread, allocates ledger
sequences, records idempotency, settles approval decisions, writes each
mailbox row, its `content_json` the events' payloads in the stored form of
`runtimecontrol.InputContentJSON`, and wakes Agent Controller's `delivery`. The
consecutive messages of one thread in a request become rows cut between
messages by `runtimecontrol.MessageRowEnds`, in accept order; any other event
makes a row of its own. The messages are first cut into windows of 512 from the
start of the segment, and every window's end stays a boundary. Inside a window
a row ends before a message that would bring the row's command above one
delivery of a runtime command (`runtimecontrol.RuntimeCommandDeliveryBytes`,
4 MiB). The writer knows no binding, so it measures the command with every
field of the binding and the runtime input ID at the widest that the Runtime
accepts; a row it cuts fits under every binding. Before any upload or row,
`refuseUndeliverable` (`service.go`) refuses with 400 a `user.message` or a
`user.custom_tool_result` whose own command would not fit, measured the same
way with the Thread ID at the widest as well and each attachment named by an
ID as long as the one it will get (`runtimecontrol.AdmittedMessageFitsOneDelivery`,
`runtimecontrol.AdmittedCustomToolResultFitsOneDelivery`); so every admitted
message fits a row of its own, and the cut by size never moves a boundary of
the cut by 512 alone. Each row has its own runtime input ID and sequence
range, so an interrupt, a commit, a hand-back or an end at the limit acts on
each row of a request as on its own input. The row names the Workspace,
Session, Thread, source event IDs, ledger sequence range and input kind, and
is itself the record that a delivery is owed; it is written in the same
transaction as the events, so the Runtime never receives an input without
durable custody and a replayable source. The package
also owns the public bound on the event count of one request, and the bound on
a client's denial: a `user.tool_confirmation` with `deny` is admitted only
while the tool error that its closeout writes, `{"type": "tool_denied",
"message": <deny_message>}`, fits the stored tool error bound
(`runtimecontrol.StoredToolErrorWithinBound`); its text is otherwise the
developer's and is stored unchanged. A `user.custom_tool_result` answers a
script's custom tool call: the admission moves the call from `pending` to
`resolving` (`runtimecontrol.AcceptCustomToolResultTx`) and refuses an answer
to a call that is no longer `pending`, and the mailbox row's `content_json`
names each image and PDF in the form the script reads
(`scriptContentOfCustomToolResult`); the API's rules for the event are in
[the API's README](../../services/entry/api/README.md). Invalid input is
refused before any ledger, idempotency or mailbox row is written.

## Runtime input custody

The mailbox row of an admitted event keeps its place in the target Thread's
order (`accept_order`). Delivery may bind that custody to a Runtime; it never
reconstructs an input from the event and never turns admission into
execution.

## Idempotency receipts

With an Idempotency-Key, `AppendClientEvents` (`postgresql_store.go`) locks the
Session, then the key's receipt, and only then reads the database clock as the
admission time, so a pruner or a replacement that won the receipt lock is seen,
and a lifetime boundary crossed while waiting counts as expired. A receipt
replays or conflicts only while the admission time is before `created_at` plus
24 hours (`idempotencyReceiptLifetime`); `upkeep`'s receipt retention uses the
same age. An expired receipt, deleted or not, is replaced by the admission, with
`created_at` and `updated_at` at the admission time.

## Ledger reads of the append path

Besides the `MAX(sequence)` of the target Thread's scope (`maxEventSequence`),
the append path reads no stored event. Whether the target Thread or an ancestor
is closing comes from `childcontrol.ThreadOrAncestorClosingTx`, which reads the
thread rows, the control rows of the mailbox and `session_tool_calls`.
