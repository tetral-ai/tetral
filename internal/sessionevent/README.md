# internal/sessionevent

## Design notes

### `postgresql_store.go`

#### `AppendClientEvents`

AppendClientEvents joins the short Session arbitration boundary, resolves
each event's target Thread, and atomically creates Event, Thread-owned Inbox,
and Queue custody. The Queue row keeps Session causal order but leases on the
target Thread lane. Delivery may bind that custody to a Runtime Pod, but it
never reconstructs an input from the event or turns admission into execution.

With a supplied Idempotency-Key, after the Session locks it locks the key's
receipt and then reads the database clock as the admission time. A receipt
replays or conflicts only while admission time < created_at + 24 h; an
expired receipt, deleted by retention or not, is replaced by this admission
with created_at = updated_at = admission time. Without the header no receipt
is read, serialized or written.

Besides the bounded MAX(sequence) aggregate, the append path reads stored
session_events only through childcontrol.ThreadOrAncestorClosingTx: it
share-locks and JSON-decodes every child-interrupt request event of the
target Thread and its ancestors to find pending ones and, for a committed
request, looks up the request's source Tool Use by event ID and joins its
result through the indexed tool_use_event_id relation; no result payload is
decoded.

#### `if`

The admission time is read only after the receipt lock is held,
so a pruner or replacement that wins the lock is observed and a
boundary crossed during the wait counts as expired.

#### `idempotencyReceiptLifetime`

idempotencyReceiptLifetime is the exact receipt lifetime: a receipt is live
precisely while admission_time < created_at + 24 hours. Cleanup's receipt
retention uses the same age.

#### `maxEventSequence`

maxEventSequence returns the current highest sequence for one session-thread
event scope, or 0 when that ledger scope has no rows. It is a bounded
aggregate read: it does not select payloads, lock event rows, or scan by
session-global event order.

### `service.go`

#### `NoIdempotencyKey`

NoIdempotencyKey is the idempotencyKey argument of AppendClientEvents for a
request that carried no Idempotency-Key header. Such an admission reads and
writes no idempotency receipt, so a retry is a new admission.

#### `AppendClientEvents`

AppendClientEvents admits one public event batch. idempotencyKey is the
client's Idempotency-Key header value, or NoIdempotencyKey when the request
carried none.
