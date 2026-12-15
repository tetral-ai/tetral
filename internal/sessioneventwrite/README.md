# internal/sessioneventwrite

Writes the Session event feed. It depends on the database client and on
`internal/eventwire`, which names the keys each public event serves.

## Writes (`sessioneventwrite.go`)

| Function | Writes |
| --- | --- |
| `InsertInitialTx` | an event's first revision together with its one feed change |
| `RecordProcessedRevisionTx` | the later processed revision of an admitted input |
| `RecordUndeliveredRevisionTx` | the later revision that marks a `user.message` `undelivered` |

All three run in the caller's open transaction, after the caller has taken its
Session mutation serialization and any Thread or process fence. None
authenticates, locks business rows, commits or opens another transaction.

`InsertInitialTx` first refuses a public event type whose payload holds a key
its served event does not serve (`eventwire.UnservedStoredKey`); the error names
the key and nothing is written. Every writer of the feed stores only served
keys, so the read projection never has an internal key to hide.

`InsertInitialTx` reserves one feed position, inserts the event as revision 1
with both stream positions at it, and inserts the revision-1 change at exactly
that position (`OVERRIDING SYSTEM VALUE`, after the event row, which the
change's foreign key needs). An empty nullable scalar of `InitialEvent` stores
`NULL`; `CreatedAt` is also the event's `updated_at` and its change's
`changed_at`; a nil `ProcessedAt` leaves an admitted input unprocessed. An error
of either insert comes back unchanged, so the caller can map constraint names
and roll back.

`RecordProcessedRevisionTx` reserves one feed position, sets `processed_at` on
the event while it is still unprocessed, increments its revision, moves its
latest position and inserts that revision's change; the insert position never
changes. A nonempty `SessionThreadID` also requires the event to belong to that
Thread. It reports false, and writes nothing but the reserved gap, when the
event is not in the scope or already processed.

`RecordUndeliveredRevisionTx` does the same for a `user.message` whose
`delivery_status` is still unset: it sets `delivery_status` to `undelivered`,
sets `processed_at` only if it was unset, and moves the revision and latest
position with one change. It reports false, and writes nothing but the reserved
gap, when the event is not in the scope, is not a `user.message` or already has
a delivery status.

Feed positions come from the identity sequence of
`session_event_stream_changes`. They are global and may have gaps: a writer that
rolls back leaves its reserved value unused, and every reader is
Session-scoped.
