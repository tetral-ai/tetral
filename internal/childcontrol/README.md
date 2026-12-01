# internal/childcontrol

The no-new-work fence that public input admission and Agent Controller's runtime writers
share for a child Thread that an interrupt or a close addresses. It keeps no
state of its own; it reads the Thread rows, the mailbox rows and the call rows
that already exist.

## The fence (`fence.go`)

The caller holds the Session mutation lock, so no admission races the read.
The mailbox rows are read without a row lock: a control row is inserted only
under that lock, and a row that stops fencing while the read runs only keeps
the answer on the side that refuses new work. The read therefore needs no
`UPDATE` grant on `session_runtime_inbox`, which Computer Hub's role lacks.
The call rows are read the same way, so each producer's role needs only
`SELECT` on `session_tool_calls`; Computer Hub's role holds it for this read.

| Function | A Thread is fenced when |
| --- | --- |
| `ThreadOrAncestorClosingTx` | the Thread or an ancestor has an interrupt or close still in progress |
| `ThreadOrAncestorClosingOrClosedTx` | as above, or the Thread or an ancestor is `closed_for_runtime`; a producer whose result must wait in parked custody after a child closed uses it, while reactivation uses the first so it can reopen the closed subtree |
| `ThreadOrAncestorCloseInProgressTx` | the Thread or an ancestor has a close still in progress; an interrupt that does not close is not counted |
| `ThreadOrAncestorClosedOrCloseInProgressTx` | as above, or the Thread or an ancestor is `closed_for_runtime` |

A task notification is parked only for a close: the writer that ends a task,
Agent Controller's commit of a task notification's result and its decision to
deliver a task notification read the two close functions, so a task
notification of a Thread whose interrupt waits for its commit is written,
delivered and committed as usual.

A failed or terminated Thread is never fenced. Each pending interrupt or close
of the Thread or an ancestor is one candidate: its control row, the mailbox row
of kind `interrupt_control` whose `control_disposition` is `pending_control`,
with its target Thread, its `control_action` and the Tool Use that asked for it
(`control_source_tool_use_event_id`). A candidate fences while its row is
`queued`, `delivering`, `accepted` or `parked`. Once the row is `committed`, it
stops fencing when the asking call's `session_tool_calls` row has its
`result_event_id`, or, for a close, when the target Thread is
`closed_for_runtime`. A cancelled or dead-lettered row never fences.
