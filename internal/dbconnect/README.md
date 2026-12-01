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

## Transactions

- `WithTx` and the workspace transaction helpers roll back on an error, except
  one wrapped by `CommitThenRefuse`: the transaction commits and the caller
  still gets the wrapped error. An authority check uses it to keep the
  retirement it wrote while refusing the request that found it. One wrapped
  by `RollbackThenRefuse` rolls back, then runs its function on the client
  outside any transaction and returns the wrapped error whether the function
  succeeded or not; the function's failure is left for whoever owns that work
  next.

## Connections held outside a transaction

- `Listen` and `ListenChannels` hold one dedicated connection until the
  context ends. A notification is a hint only; the callback re-reads its
  durable source. One connection's notifications arrive in commit order across
  its channels.
- `WithAdvisoryLock` and `TryWithAdvisoryLock` hold an advisory lock on a
  dedicated connection, outside any transaction, so a multi-step workflow does
  not keep a transaction open across remote calls.
- `TryWithSessionLock` releases its lock explicitly, since `database/sql`
  reuses connections without resetting session state; when the unlock fails or
  does not confirm, or the try-lock's outcome is unknown, the physical
  connection is closed instead of returned to the pool.
