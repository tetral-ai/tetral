# upkeep

`upkeep` is the periodic work of [Agent Controller](../README.md): the
release of Sessions that sat idle past their time, the clock of the computer
side (connections whose lease passed, Computer Controller requests that timed
out), the retention of API idempotency receipts and event-stream change rows,
and the daily drive cleanup. It owes nothing to a notification: every pass
finds its work by reading the database. The PostgreSQL code is
`internal/upkeepstore`.

Two loops run for the life of the process (`Resident`), each once at start
and then on its interval; a pass waits for the interval after the previous one
ends, so passes of one loop never overlap:

| Loop | Setting | Default | Runs |
| --- | --- | ---: | --- |
| the passes | `TETRAL_AGENT_CONTROLLER_UPKEEP_INTERVAL` | 1m | the computer phase, idle release, receipt retention, change retention, in that order |
| the drives | `TETRAL_AGENT_CONTROLLER_UPKEEP_DRIVES_INTERVAL` | 24h | the daily drive cleanup, in its own loop so a long run never delays a pass |

The two request settings are `TETRAL_AGENT_CONTROLLER_REQUEST_CLAIM_TIMEOUT`
(5m) and `TETRAL_AGENT_CONTROLLER_REQUEST_PENDING_EXPIRY` (10m). All four are
Go durations (`90s`, `5m`).

A failure of one phase is recorded and the next phase still runs; every error
of a pass is joined into one `upkeep.pass.failed`. Only the stop of the
process ends a pass early.

Discovery and retention are the only work across workspaces and each goes
through a database function of its own; every write is a transaction scoped
by `workspace_id`.

## Idle release

A Session keeps its Runtime for the Session idle time
(`TETRAL_AGENT_CONTROLLER_SESSION_IDLE_CLEANUP_MS`, 30 minutes) after it goes
idle; `session_runtime_status.cleanup_after` holds the time. The pass
(`IdleReleaser.Run`, at most 1000 Sessions and 45 s):

1. reads the database clock once as the cutoff;
2. pages the due Sessions through
   `public.tetral_cleanup_due_sessions(cutoff, after_time, after_session, limit)`,
   which returns identities only, 100 at a time, in
   `(cleanup_after, session_id)` order across all workspaces: rows that are
   idle, bound, and due at the cutoff;
3. for each, runs **one transaction** (`runtimecontrol.ReleaseIdleSessionTx`)
   under the Session's lock:
   - the controller is still the one in charge (checked at the start of
     every writing transaction of `upkeep`, by `incharge.Database`);
   - the Session is active or archived and not terminated; its status row is
     idle, bound and due by the database clock read inside the transaction. A
     Session that never ran is released as well: an archive can leave one
     bound, when a Runtime held its first message;
   - no thread is `running` or `rescheduling`, and the Session owes no input
     (`runtimecontrol.SessionOwesInputTx`). `requires_action` is quiescent: an
     approval may wait for days. A busy or owed Session is not released; its
     time is pushed forward by the idle time and the result is `Postponed`;
   - the binding the status row names is still the Session's binding;
   - then everything the binding held is handed back to `queued`
     (`HandBackRuntimeInputsTx`), each turn that waits only for its
     continuation is ended, and exactly that binding is cleared;
4. after the commit, tells the Runtime once (`CleanupSession` with the reason
   `EXPIRED`, addressed by the binding just removed) so that it drops the
   Session from memory and its place is free for another Session. The
   release is complete without that call: a Runtime that was not told
   learns it at its next binding check (`CheckRuntimeBindings`, every
   `TETRAL_RUNTIME_THREAD_SWEEP_INTERVAL_MS`), at its next write, or when a
   later binding of the Session delivers to it. A failed call writes
   `upkeep.idle_release.runtime_not_told`.

Nothing claims a Session before its release and no public request is refused
because a release is under way: the release is one transaction, and a request
that arrives after it finds an unbound Session, which the next input binds
again. Durable history (`session_threads`, `session_events`,
`session_messages`) is never deleted by a release.

Each pass writes `upkeep.idle_release.completed` with the numbers of Sessions
looked at, released, postponed and failed, and counts
`tetral_agent_controller_idle_release_runs_total`,
`tetral_agent_controller_idle_releases_total` and
`tetral_agent_controller_idle_release_duration_ms_total`.

The cleanup of a deleted Session is not here: it is owed work of the Session
that `delivery` carries out (`session_delete_cleanup`), with the finish mark
written last so that a stop in between is found again.

## The computer phase

`upkeepstore.ComputerPhase.Run` runs first in each pass, so the computer side's
limits are checked at the start of every pass, under its own 45 s context. It
reads the database clock once and finds due rows across Workspaces through two
upkeep-only `SECURITY DEFINER` functions. Each caps its cutoffs at its own
clock, clamps its limit to 1..256, returns identities only, oldest first, and
reads under a transaction-local flag that it clears before it returns, like
the retention functions:

| Function | Returns |
|----------|---------|
| `public.tetral_cleanup_expired_connections(timestamptz, integer)` | connections not ended whose `lease_expires_at` is before the clock, connections whose ready was never accepted included |
| `public.tetral_cleanup_due_requests(timestamptz, timestamptz, integer)` | `claimed` requests claimed before the clock minus `TETRAL_AGENT_CONTROLLER_REQUEST_CLAIM_TIMEOUT`, and `pending` requests pending since before the clock minus `TETRAL_AGENT_CONTROLLER_REQUEST_PENDING_EXPIRY` |

Each row is handled in its own Workspace transaction. It first locks the
Sessions its writer changes, then the writer locks the row and rechecks it, so
a lease renewed, or a request claimed or fulfilled, after discovery is left
alone. A Session that joins the row after those locks fails the row, and the
next run handles it again:

- an expired connection ends through `hubflow.EndExpiredConnection` with cause
  `lease_expired`: its instance reads offline, its bindings become invalid
  and their computers waiting, its calls with no final report settle as
  "computer offline, result unknown", the calls waiting for its preparation
  end not executed, and its running background commands become
  `unknown_outcome` with one task notification each;
- a timed-out claim returns to `pending` through `hubflow.ReturnTimedOutClaim`,
  which revokes the claim's credential and ends the connection under it;
  the claim's instance stays registered and reads unused;
- an overdue pending request expires through `computer.Expire`, which ends
  the calls waiting on it not executed.

Rows that fail stay due for a later run. The per-minute schedule is not a
completion deadline for these transitions: a run still in progress, an
unavailable database, contention or a backlog can delay them, and no maximum
time from a lease's expiry or a request's limit to its transition is set. A
connection's authority ends at its lease's expiry whenever its end is
recorded.

Connections go first, then requests. The phase takes pages of 256 until a page
is short, a page had a failed row (the failures are joined and returned), or
its context ends. Each request it returns to `pending` or expires counts once
in `tetral_agent_controller_computer_requests_expired_total{cause}` (`claim_expired`,
`pending_expired`), and a run that ended any logs one
`controller_requests.expired` with both counts. Each credential it revokes is
audited as `instance_credential_audit` with actor kind `engine` and id
`agent-controller`.

Invariants a replacement must preserve: discovery returns identities only and
writes nothing; each row in its own Workspace transaction with its writer's
recheck; one database clock per run for all cutoffs.


## Retention

One pass reads the database clock once, minus 24 hours, as the cutoff for
both retention phases: receipts (`session_event_idempotency_keys` rows with
`created_at <= cutoff`) and changes (`session_event_stream_changes` rows with
`changed_at <= cutoff`, advancing feed watermarks). Each phase runs at most 10
transactions of at most 256 rows, each with its own 2 s deadline.

Each retention transaction calls its upkeep-only `SECURITY DEFINER` function
with the cutoff, the last examined key of the previous transaction and limit
256:

- `public.tetral_prune_event_idempotency(timestamptz, timestamptz, text, text, bytea, integer)`
  pages in `(created_at, workspace_id, session_id, idempotency_key_digest)`
  order over `idx_session_event_idempotency_keys_age`;
- `public.tetral_prune_event_changes(timestamptz, timestamptz, text, text, bigint, integer)`
  pages in `(changed_at, workspace_id, session_id, stream_position)` order over
  `idx_session_event_stream_changes_age`, and from exactly the rows its DELETE
  returned raises each eligible feed's `session_event_feed_retention.pruned_through`
  with `GREATEST`, upserting in `(workspace_id, session_id, feed_key)` order
  (feed eligibility is in `services/entry/eventstream/README.md`).

Both lock their page `FOR UPDATE SKIP LOCKED`, repeat the age condition in the
DELETE under the lock, and return deleted count, examined count, the last
examined key and `more_remaining`, never content. `more_remaining` is one
indexed `LIMIT 1` probe, with the page's own eligibility predicate, for another
eligible row after the last examined key (after the caller's continuation when
the page examined nothing). They cap the cutoff at their own database clock
minus 24 hours, clamp the limit to 0..256 and reject a `NULL` cutoff or limit
and a partly `NULL` or empty continuation with SQLSTATE `22023`. A short page
or `more_remaining = false` ends the phase (candidates ran out). A failed
transaction rolls back and ends its phase with no continuation. A row locked by
another transaction is skipped and not revisited in the same phase; the next
pass starts again at the oldest eligible row. A phase that spent all 10
transactions while its last call returned `more_remaining = true` stops as
successful partial maintenance and increments
`tetral_agent_controller_retention_budget_exhausted_total{phase}`; exactly 2,560
eligible rows end the phase without counting. Per pass this
deletes at most 2,560 receipts and 2,560 change rows; sustained creation above
that accumulates a backlog. Retention ages define eligibility; rows are removed
after, not at, the boundary.

Receipt pruning and API admission serialize on the receipt row: API admission
locks a supplied key's receipt before reading its own admission clock and
replaces an expired receipt in its admission transaction. When the pruner
holds the row first, admission waits and then finds no receipt; when admission
holds it first, the pruner skips it, and the replacement's new `created_at`
keeps it out of the cutoff. The pruner takes no Session lock. Change pruning
takes no Session arbitration either; only the first watermark INSERT for a
feed takes the foreign-key `KEY SHARE` locks on its Session and Thread rows,
bounded by the 2 s transaction deadline.

The functions are owned like their tables by the one database account, run
with `search_path = pg_catalog` and schema-qualified objects, set the
transaction-local flag `tetral.retention_maintenance`, clear it before they
return, and have PUBLIC execution revoked; `upkeep` is their only caller. The
`retention_maintenance_*` policies admit rows only while that flag is set
([One account](../../../database/README.md#one-account)).

`Retention.Cutoff`, `Retention.PruneIdempotencyReceipts` and
`Retention.PruneStreamChanges` (`internal/upkeepstore`) are the code;
`runPhases` orders the phases. Each writes `upkeep.retention.completed`.

## The daily drive cleanup

The drive loop runs once per `TETRAL_AGENT_CONTROLLER_UPKEEP_DRIVES_INTERVAL`, apart from the
loop of the passes, so a long drive run never delays a phase. It pages through every
drive of every Workspace, deleted ones included, in `(workspace_id, drive_id)`
order, 100 per page, through
`public.tetral_cleanup_drive_page(text, text, integer)`, which returns
identifiers only and sets `tetral.cleanup_drive_discovery` for the
`cleanup_drive_discovery` policy on `drives`. Each drive is then one
Workspace-scoped transaction under its drive lock
(`internal/drive.Cleaner.CleanDrive`): the versions and change records
retention excludes are deleted, the newest deleted record is stored in
`removed_change_seq`/`removed_change_index`, content that no kept,
unredacted version names and that was uploaded more than 24 hours ago is
deleted, and `stored_bytes` becomes the size sum of the distinct content the
drive's versions name. A deleted drive loses all its content, then its row.
Deleted content leaves its blob key in `drive_blob_cleanup`, due now. A failed
drive writes `ERROR drive.cleanup_failed` with `workspace.id` and `drive.id`,
and the run goes on.

After the drives, the run pages, 100 at a time, the Workspaces that hold a
`drive_blob_cleanup` entry whose `delete_after` has passed, through
`public.tetral_cleanup_due_blob_workspaces(text, integer)`, so a Workspace
whose last drive is gone is still visited. For each, `Cleaner.DeleteDueBlobs`
deletes the blob of every due entry and then the entry; a blob already missing
counts as deleted, and a failed delete keeps its entry. A failed drive or blob deletion fails the run,
once the blobs are done; failed discovery fails it at
once. The shared blob adapter bounds each exact-key DELETE, including SDK
retries, by `TETRAL_BLOB_DELETE_TIMEOUT_MS` (default 30000). A timeout retains
the entry and the loop continues to the next key. This is a per-key bound; a
whole run during an outage can take that bound repeatedly.
