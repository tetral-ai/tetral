# storagetest

Gives each test its own PostgreSQL database. Ordinary tests get a clone of one
template initialized with the current schema; migration tests get an empty
database. Each clone has its own login, which is neither a superuser nor able
to bypass row security, so tests run under the same row security as the
services; the admin pool of the same clone exists only for setup that must
cross it.

- Clones share one server: `pg_locks` and `pg_stat_activity` list every
  clone's backends, and clones reuse relation OIDs and advisory lock keys. A
  test that waits for a lock matches its own database
  (`datname = current_database()`) or starts from a known backend PID.
- `RuntimeDatabaseURL` and `AdminDatabaseURL` are for a test's child process
  environment only, never for a diagnostic or a result file.
- `CloseRun` revokes every database registered to one runner's run after its
  test processes ended; a plain `go test` process cleans up per test and
  recovers expired registrations at its next start.
- A failure records its stage and classified scalars, never the driver's
  error, SQL text or connection details.
- A refused connection keeps its SQLSTATE and adds the server's
  `max_connections`, or `unread` when that query is refused as well.
  `connectionlimit` prints the same number for `scripts/chain.py`.
