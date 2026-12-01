# internal/queue

Engine's durable work queue: the `queue_jobs` rows that services admit in their
own transactions and that the Queue service and Job Runner lease, and the
`LISTEN` wakeups that tell consumers to look.

## Files

| File | Holds |
| --- | --- |
| `queue.go` | types, limits, the status machine of `queue_jobs`, the writer of each transition, the delivery-scope rules and their errors |
| `postgresql_store.go` | `PostgreSQLQueueStore`: admission, leases, acks, retries, reclaim, metrics and retention maintenance |
| `job_runner_lease.go` | direct Job Runner leasing across Workspaces |
| `recovery.go` | the Runtime recovery payload |
| `wakeup.go` | wake signals and the `LISTEN` loops |

`queue_jobs` holds one row per admitted job. `queue_partition_counters` holds
each partition's last admission sequence, which orders the jobs admitted to it.

## Rules

- A producer admits a job in the transaction of the change that needs it
  (`EnqueueTx`, `EnqueueBatchTx`), so a rolled-back change leaves no job.
- Every write of `queue_jobs` is a function of this package that states the
  statuses it moves a job from; `internal/runtimecontrol` calls them in its
  own transaction when it settles a mailbox row with its job. The deletion of
  expired terminal jobs is one of them: `PruneJobRunnerTerminalJobs`, which
  Queue's maintenance (`services/queue`) calls, runs the migration-owned SQL
  function `public.tetral_prune_job_runner_jobs`, and that function deletes only
  `acknowledged`, `cancelled` and `dead_lettered` jobs of the five Job Runner
  kinds past their retention.
- Every write off `leased` matches the row's `lease_token`, except
  `ReclaimExpiredLeases`, which reclaims an expired lease, and the writers
  that take a job with its mailbox row whoever holds its lease:
  `ReturnJobToPendingTx` (a hand-back), `CancelRuntimeInputJobsTx`,
  `CancelActiveRuntimeInputJobsTx` and `CancelSessionRuntimeJobsTx` (a
  closure, a termination, a deletion).
- A lease is live only while its `leased_until` is ahead of the database
  clock read after the row lock is held: the exact-lease checks
  (`AssertExactLeaseTx`, `AssertExactLeaseAtAttemptTx`), `DeadLetterTx`,
  `DeadLetter`, `Retry`, `AckTx` and `Ack`, `Heartbeat`, `Defer`,
  `ReplaceLeasedJobPayloadTx` and `LockCausalJobTx` lock the leased row first
  and compare the clock in a later statement, so a lease that ends while its
  call waits for the lock is not live: the call changes nothing and answers
  as for any stale lease (`false`, `Updated = false`, or `LeaseCurrent =
  false`). `ReleaseUnstartedJob` already read the clock after its row lock.
  `CancelExactLeasedJobTx`, `CancelLeasedJobTx` and
  `ReturnLeasedJobUnattemptedTx` run after their caller's `AssertExactLeaseTx`
  in the same transaction, which holds the lock, and
  `CancelInterruptFencedMessagesTx` starts with it.
- `ready_at` is the time `available_at` names on the database clock, and only
  the queue timing metrics read it, so a wait observed across two processes
  comes from one clock (`Job.ReadyAt`, `ObserveQueueWaitIn`).
- `trace_context` holds the producer's `traceparent` at enqueue, or nothing when
  it had no trace, and the consumer continues that trace (`Job.TraceContext`).
- A notification is only a hint: a consumer catches up after the first `LISTEN`
  and after every reconnect (`RunListener`; `RunChannelsListener` for several
  channels on one connection, delivered in commit order).
  Its payload is the consumer class alone, never work content; the Job
  Runner's class keeps its established wire value `bridge`. A `WakeSignal`
  snapshot taken before a poll is woken by a notification that arrives between
  the poll and the wait. A dropped connection is logged only as a
  `NotificationListenerFailure` category, never its raw cause.
