# Runtime kernel

`tetral-runtime-kernel` holds the primitives through which the Runtime starts
a task, waits, retries, shares work, queues a message, reads the time and ends
the process. The lints of `crates/core`, `crates/ports` and `crates/pod` refuse
the calls of `std` and of the dependencies that do these things, so those crates
reach them only through this crate.

## Design rules

| Rule | Owner |
| --- | --- |
| A task is started only by `spawn` on a `Scope` or on its `Spawner`, and belongs to that Scope. A child Scope's stop signal is a child of its parent's. | `scope.rs` |
| The close of a Scope gives its stop signal and returns when every task of the Scope and of its child Scopes has ended. | `Scope::close` |
| `running_tasks` counts the tasks of a Scope and of its child Scopes that have not ended. | `Scope::running_tasks`, `Spawner::running_tasks` |
| A Scope dropped without a close aborts its tasks at their next wait, but not an attempt of a durable write. | `Drop for Scope` |
| An attempt of a durable write is a task that no stop signal reaches and that dropping its handle does not end; its deadline is its only bound, and it ends `Answered`, `DeadlinePassed`, `Panicked`, or `Cancelled` when the runtime cancelled its task. An answer first seen at or after the deadline ends it `DeadlinePassed`; a panic ends it `Panicked` whenever it is seen, in its future or when the future is dropped at the deadline. The attempt's own task writes that panic's one `task.defect`, with the `component` that `spawn_durable` was given by the task that asked, so the record is written when that task was dropped; a cancelled attempt writes none. | `DurableAttempt`, `Scope::spawn_durable` |
| A task learns that it must stop only through `race`, which answers `Stopped` once the signal is given, before it looks at the wait. | `stop.rs` |
| A panic ends only its task. The task's observer reads a `Defect` with the panic's source file and line from `Task::join`; the panic's message is dropped unread. The location is captured by the hook that `install_panic_hook` installs, which writes nothing. An observer other than the process runner, and an attempt of a durable write for its own panic, writes the defect with `write_task_defect`: one `task.defect` whose `component` names the observer, with the location when one was captured. | `defect.rs` |
| `retry` sends an attempt again after a failure that the policy's `retries` accepts, at the next start of its `Schedule`: `BeforeEach` gives one attempt and one more after each of its delays, and `Every` spaces attempts evenly while each starts before its deadline, which the clock is read against again when the wait before the attempt ends; a stop during the wait between two attempts ends the operation with the last failure. | `retry.rs` |
| `SharedWork` runs work as a task of the Scope that owns its subject and publishes one result to any number of waiters; a waiter that stops loses nothing for the others. | `shared.rs` |
| Every queue between tasks is a `bounded_queue`. A send whose deadline has passed, or whose free place is first seen at or after its deadline, queues nothing and ends `DeadlinePassed`. A sender waits while it is full, until its deadline or its Scope's stop, and gets its message back when it fails. A queue that no rule limits has `DEFAULT_QUEUE_BOUND`, 64 messages. | `queue.rs` |
| A message that wants an answer is sent with `ask`, which gives it a reply queue and waits for the reply, for the end of the queue's receiver or for the Scope's stop. A send can be counted as queued although no receiver will take the message: Tokio's sender pushes a message whose free place it took before the receiver ended, after the receiver has emptied the queue, and the reply queue inside that message then stays open for as long as any sender of the queue lives. So `ask` does not wait for the reply queue to close: once the receiver has ended, it looks for the reply once more, returns it when it is there, and ends `Gone` when it is not. A receiver therefore answers before it ends; a reply still held when the receiver ends is never awaited. | `QueueSender::ask` |
| Time is `now`, `sleep`, `sleep_until` and `within`, read from Tokio's clock, which a test pauses. `within` is the one check of a deadline: a result first seen at or after the deadline is `DeadlinePassed`, which hands that late result back to a caller that still needs it. | `clock.rs` |
| `run_process` builds Tokio's multi-thread runtime with its default settings, installs `tetral-observability` with the service's table and identity, begins the process's `service_pod` cold start from the first instant of the process, and runs the main task once with the pod Scope, a child of a root Scope, and a `ProcessStart`: the cold start and the handle of the metrics. When the main task has ended it closes the root Scope and ends the process: status 0 when the main task completes, status 1 with the record `workload.command_failed` when it fails, and status 1 with the record `workload.command_failed` of the code `panic` and the phase `app` when it panics, which names the panic's source file and line and never its message. When the telemetry cannot start, because the table does not parse, the span exporter cannot be built or the subscriber cannot be installed, the process ends with status 1 and one `workload.command_failed` in the phase `configuration`, `dependency` or `runtime_core`, written through a fallback telemetry with the library's own table, standard error and no exporter; its cause names that kind of failure and no setting's value. The diagnostic settings are installed as they parse, and as the library's defaults when they do not; the service's config module refuses them. Records are flushed for at most one second at the exit. | `process.rs` |

## State owned

A Scope holds only its stop signal, its abort signal and the count of its
tasks. The location of the last panic is kept per thread, from the hook to the
task's observer.
