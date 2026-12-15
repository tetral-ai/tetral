use std::collections::VecDeque;
use std::io::Write;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use serde_json::Value;

const RECORD_QUEUE_CAPACITY: usize = 64;

pub struct RecordSink {
    target: SinkTarget,
}

enum SinkTarget {
    Queued(Box<dyn Write + Send>),
    Lines(RecordedLines),
}

impl RecordSink {
    pub fn stderr() -> RecordSink {
        RecordSink::writer(std::io::stderr())
    }

    pub fn writer<W: Write + Send + 'static>(writer: W) -> RecordSink {
        RecordSink {
            target: SinkTarget::Queued(Box::new(writer)),
        }
    }

    pub fn lines() -> (RecordSink, RecordedLines) {
        let lines = RecordedLines::default();
        (
            RecordSink {
                target: SinkTarget::Lines(lines.clone()),
            },
            lines,
        )
    }
}

#[derive(Clone, Debug, Default)]
pub struct RecordedLines {
    lines: Arc<Mutex<Vec<String>>>,
}

impl RecordedLines {
    pub fn lines(&self) -> Vec<String> {
        self.lines
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub fn records(&self) -> Vec<Value> {
        self.lines()
            .iter()
            .map(|line| serde_json::from_str(line).unwrap_or(Value::Null))
            .collect()
    }

    fn push(&self, line: String) {
        self.lines
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(line);
    }
}

#[derive(Debug, Default)]
pub(crate) struct SinkCounters {
    pub(crate) emitted: AtomicU64,
    pub(crate) dropped: AtomicU64,
    pub(crate) failures: AtomicU64,
}

#[derive(Default)]
struct QueueState {
    lines: VecDeque<String>,
    pushed: u64,
    written: u64,
    closed: bool,
    discard: bool,
    finished: bool,
}

struct Queue {
    state: Mutex<QueueState>,
    changed: Condvar,
}

impl Queue {
    fn lock(&self) -> MutexGuard<'_, QueueState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn wait_until<'a>(
        &self,
        mut state: MutexGuard<'a, QueueState>,
        deadline: Instant,
        done: impl Fn(&QueueState) -> bool,
    ) -> (MutexGuard<'a, QueueState>, bool) {
        loop {
            if done(&state) {
                return (state, true);
            }
            let now = Instant::now();
            if now >= deadline {
                return (state, false);
            }
            state = self
                .changed
                .wait_timeout(state, deadline - now)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }
}

pub(crate) type Tick = Box<dyn Fn() + Send>;

pub(crate) struct Sink {
    route: Route,
    pub(crate) counters: Arc<SinkCounters>,
}

enum Route {
    Lines(RecordedLines),
    Queue(Arc<Queue>),
}

impl Sink {
    pub(crate) fn start(sink: RecordSink, tick_interval: Duration, tick: Tick) -> Sink {
        let counters = Arc::new(SinkCounters::default());
        let route = match sink.target {
            SinkTarget::Lines(lines) => Route::Lines(lines),
            SinkTarget::Queued(writer) => {
                let queue = Arc::new(Queue {
                    state: Mutex::new(QueueState::default()),
                    changed: Condvar::new(),
                });
                let worker_queue = Arc::clone(&queue);
                let worker_counters = Arc::clone(&counters);
                let started = std::thread::Builder::new()
                    .name("tetral-record-writer".to_owned())
                    .spawn(move || {
                        write_records(&worker_queue, writer, &worker_counters, tick_interval, tick)
                    });
                if started.is_err() {
                    queue.lock().closed = true;
                }
                Route::Queue(queue)
            }
        };
        Sink { route, counters }
    }

    pub(crate) fn write(&self, line: String) {
        match &self.route {
            Route::Lines(lines) => {
                lines.push(line);
                self.counters.emitted.fetch_add(1, Ordering::Relaxed);
            }
            Route::Queue(queue) => {
                let mut state = queue.lock();
                if state.closed || state.lines.len() >= RECORD_QUEUE_CAPACITY {
                    self.counters.dropped.fetch_add(1, Ordering::Relaxed);
                    return;
                }
                state.lines.push_back(line);
                state.pushed += 1;
                queue.changed.notify_all();
            }
        }
    }

    pub(crate) fn queued(&self) -> usize {
        match &self.route {
            Route::Lines(_) => 0,
            Route::Queue(queue) => queue.lock().lines.len(),
        }
    }

    pub(crate) fn flush(&self, budget: Duration) -> bool {
        let Route::Queue(queue) = &self.route else {
            return true;
        };
        let deadline = Instant::now() + budget;
        let state = queue.lock();
        let target = state.pushed;
        queue
            .wait_until(state, deadline, |state| {
                state.written >= target || state.finished
            })
            .1
    }

    pub(crate) fn close(&self, budget: Duration) {
        let Route::Queue(queue) = &self.route else {
            return;
        };
        let deadline = Instant::now() + budget;
        let mut state = queue.lock();
        state.closed = true;
        queue.changed.notify_all();
        let (mut state, finished) = queue.wait_until(state, deadline, |state| state.finished);
        if !finished {
            state.discard = true;
        }
    }
}

impl Drop for Sink {
    fn drop(&mut self) {
        if let Route::Queue(queue) = &self.route {
            queue.lock().closed = true;
            queue.changed.notify_all();
        }
    }
}

enum Next {
    Line(String, bool),
    Tick,
    Finished,
}

fn write_records(
    queue: &Queue,
    mut writer: Box<dyn Write + Send>,
    counters: &SinkCounters,
    tick_interval: Duration,
    tick: Tick,
) {
    let mut next_tick = Instant::now() + tick_interval;
    loop {
        let next = {
            let mut state = queue.lock();
            loop {
                if let Some(line) = state.lines.pop_front() {
                    break Next::Line(line, state.discard);
                }
                if state.closed {
                    state.finished = true;
                    queue.changed.notify_all();
                    break Next::Finished;
                }
                let now = Instant::now();
                if now >= next_tick {
                    break Next::Tick;
                }
                state = queue
                    .changed
                    .wait_timeout(state, next_tick - now)
                    .unwrap_or_else(PoisonError::into_inner)
                    .0;
            }
        };
        match next {
            Next::Finished => return,
            Next::Tick => {
                next_tick = Instant::now() + tick_interval;
                tick();
            }
            Next::Line(line, discard) => {
                if discard {
                    counters.dropped.fetch_add(1, Ordering::Relaxed);
                } else {
                    let written = catch_unwind(AssertUnwindSafe(|| {
                        writer
                            .write_all(line.as_bytes())
                            .and_then(|()| writer.flush())
                    }));
                    if matches!(written, Ok(Ok(()))) {
                        counters.emitted.fetch_add(1, Ordering::Relaxed);
                    } else {
                        counters.failures.fetch_add(1, Ordering::Relaxed);
                        counters.dropped.fetch_add(1, Ordering::Relaxed);
                    }
                }
                let mut state = queue.lock();
                state.written += 1;
                queue.changed.notify_all();
            }
        }
    }
}
