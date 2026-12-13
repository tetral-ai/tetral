# dbconnect

Opens Engine's PostgreSQL connections and wraps them in `Client`, `Tx` and
`SessionLockConn`, through which every service runs named statements.

## Opening

- `OpenDSN(ctx, dsn, caPath, serverName)`: without a CA path the address's own
  `sslmode` decides the transport; with a CA path the connection is verified
  TLS against that CA and server name, whatever the address says, and a
  Unix-socket address is refused. `OpenDSNFromEnv` reads
  `TETRAL_DATABASE_URL`, `TETRAL_DATABASE_TLS_CA_PATH` and
  `TETRAL_DATABASE_TLS_SERVER_NAME`. `OpenPlainDSN` is the test opener.
- A connection failure becomes a `DiagnosticError` naming provider, phase and
  kind, never the address or its password.

## Statements

- Every statement and lock acquisition carries an operation name fixed in
  code; diagnostics and metrics see the name, never the SQL or its arguments.
- Each named `Exec`, `Query` and `QueryRow`, and each lock acquisition, is
  timed in `db_client_operation_duration_seconds` until its final result
  (caller read time included), logged as `db.query.slow` above the slow-query
  threshold, and traced only when the trace is sampled. A transaction's whole
  scope and lock-held time are not observed. Callers consume or close `Rows`
  and `Scan` every `Row`; `sql.ErrNoRows` counts as success.
- A failure that is not a PostgreSQL error is named by its kind: `canceled` or
  `timeout` when the statement's context ended, `endpoint_unreachable` when
  the connection was lost. A PostgreSQL error is returned as it is.
  `Transient` is true for a failure that asking again may meet: those three
  kinds, `tls_failed`, a lost connection, a PostgreSQL error of the classes
  `08`, `53` and `57`, and `40001`, `40P01`, `55P03` and `25006`.

## Transactions

- `WithTx` and the workspace transaction helpers roll back on an error, except
  one wrapped by `CommitThenRefuse`: the transaction commits and the caller
  still gets the wrapped error. An authority check uses it to keep the
  retirement it wrote while refusing the request that found it. One wrapped
  by `RollbackThenRefuse` rolls back, then runs its function on the client
  outside any transaction and returns the wrapped error whether the function
  succeeded or not; the function's failure is left for whoever owns that work
  next.
- A statement whose own context ends inside a transaction that goes on closes
  the transaction's connection. Every later failure of that transaction, a
  statement, a row read or the commit, is named by that end, `canceled` or
  `timeout`, never `endpoint_unreachable`; so is a commit whose context ended.

## Connections held outside a transaction

- `Listen` and `ListenChannels` hold one dedicated connection until the
  context ends. A notification is a hint only; the callback re-reads its
  durable source. One connection's notifications arrive in commit order across
  its channels. A listener's connection is opened beside the query pool and
  counts in none of its limits, and it is closed, never reused, when the
  listener ends, so no `LISTEN` survives on a pooled connection. The reader
  hands notifications to the callback through a buffer of 1024
  (`NotificationBacklog`); a callback that falls further behind ends the
  listener with `ErrNotificationsNotTaken`, and its caller listens again and
  re-reads.
- `WithAdvisoryLock` and `TryWithAdvisoryLock` hold an advisory lock on a
  dedicated connection, outside any transaction, so a multi-step workflow does
  not keep a transaction open across remote calls.
- `TryWithSessionLock` releases its lock explicitly, since `database/sql`
  reuses connections without resetting session state; when the unlock fails or
  does not confirm, or the try-lock's outcome is unknown, the physical
  connection is closed instead of returned to the pool.

## A server that stopped taking writes

After a failover a pooled connection may still reach the old primary. An
answer `25006` (read-only transaction), `57P03` (cannot connect now) or
`0A000` whose message says `during recovery` marks its connection; no other
`0A000` does. When the pool hands that connection out again it is asked
`transaction_read_only` once: still read-only, or no answer, and the
connection is closed and a new one opened, which follows the address to the
new primary. A connection that only ran a read-only transaction answers
`off` and is kept. The statement that got the answer fails as it always did;
nothing is retried here.

## Connections a process holds

`TETRAL_DB_MAX_OPEN_CONNS` (20) bounds the query pool of one process. Beside
it the entry holds 4 listener connections and Agent Controller 2. The Gateway
holds its own pool (`internal/ts-dbconnect`, 10). One installation with the
defaults therefore needs 56 connections, 20 more while the Gateway replaces a
pool, and `max_connections` must leave room past that for the operator and
for a migration.
