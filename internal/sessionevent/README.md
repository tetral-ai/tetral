# internal/sessionevent

## Runtime input custody

A Queue row of an admitted event keeps the Session's causal order but is leased
on the target Thread's lane. Delivery may bind that custody to a Runtime Pod; it
never reconstructs an input from the event and never turns admission into
execution.

## Idempotency receipts

With an Idempotency-Key, `AppendClientEvents` (`postgresql_store.go`) locks the
Session, then the key's receipt, and only then reads the database clock as the
admission time, so a pruner or a replacement that won the receipt lock is seen,
and a lifetime boundary crossed while waiting counts as expired. A receipt
replays or conflicts only while the admission time is before `created_at` plus
24 hours (`idempotencyReceiptLifetime`); Cleanup's receipt retention uses the
same age. An expired receipt, deleted or not, is replaced by the admission, with
`created_at` and `updated_at` at the admission time.

## Ledger reads of the append path

Besides the `MAX(sequence)` of the target Thread's scope (`maxEventSequence`),
the append path reads stored events only through
`childcontrol.ThreadOrAncestorClosingTx`. It share-locks and decodes the
child-interrupt request events of the target Thread and its ancestors and, for a
committed request, joins the result of its source Tool Use through
`tool_use_event_id`; it decodes no result payload.
