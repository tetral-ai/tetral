use std::collections::VecDeque;
use std::time::Duration;

use tetral_observability::{Counter, Gauge, Histogram, Metrics, Observation};
use tetral_runtime_kernel::{Instant, now};

use crate::ids::EventId;
use crate::tools::catalog::{GateClass, Tool};

const IN_PROGRESS: (&str, &str) = (
    "runtime_tools_in_progress",
    "Tool calls that hold a place at a gate.",
);
const QUEUED: (&str, &str) = (
    "runtime_tools_queued",
    "Tool calls that wait for a place at a gate.",
);
const OLDEST_QUEUED: (&str, &str) = (
    "runtime_tools_oldest_queued_seconds",
    "Age of the call that has waited longest for a place at a gate.",
);
const QUEUE_WAIT: (&str, &str) = (
    "runtime_tools_queue_wait_seconds",
    "Wait of each tool call from joining a gate's queue to holding a place.",
);
const CALLS: (&str, &str) = (
    "runtime_tool_calls_total",
    "Tool calls whose result entered their thread's history.",
);
const CALL_DURATION: (&str, &str) = (
    "runtime_tool_call_duration_seconds",
    "Time of each tool call from its thread holding it to its result.",
);
const SUCCESS: &str = "success";
const ERROR: &str = "error";

#[derive(Clone)]
pub struct ToolPressure {
    in_progress: Gauge,
    queued: Gauge,
    oldest_queued: Gauge,
    queue_wait: Histogram,
    calls: Counter,
    call_duration: Histogram,
}

impl ToolPressure {
    pub fn of(metrics: &Metrics) -> ToolPressure {
        let registry = metrics.registry();
        let pressure = ToolPressure {
            in_progress: registry.gauge(IN_PROGRESS.0, IN_PROGRESS.1, &[]),
            queued: registry.gauge(QUEUED.0, QUEUED.1, &[]),
            oldest_queued: registry.gauge(OLDEST_QUEUED.0, OLDEST_QUEUED.1, &[]),
            queue_wait: registry.histogram(QUEUE_WAIT.0, QUEUE_WAIT.1, &[]),
            calls: registry.counter(CALLS.0, CALLS.1, &["tool", "outcome"]),
            call_duration: registry.histogram(CALL_DURATION.0, CALL_DURATION.1, &["tool"]),
        };
        pressure.in_progress.add(0.0, &[]);
        pressure.queued.add(0.0, &[]);
        pressure.oldest_queued.set(0.0, &[]);
        pressure.queue_wait.show(&[]);
        pressure
    }

    pub fn count_result(&self, tool: Tool, is_error: bool, since: Instant) {
        let outcome = if is_error { ERROR } else { SUCCESS };
        self.calls.add(1.0, &[tool.name(), outcome]);
        self.call_duration
            .observe(waited(since).as_secs_f64(), &[tool.name()]);
    }
}

struct Waiting {
    call: EventId,
    class: GateClass,
    since: Instant,
    wait: Observation,
}

pub struct Gate {
    queue: VecDeque<Waiting>,
    running: Vec<(EventId, GateClass)>,
    pressure: ToolPressure,
}

impl Gate {
    pub fn of(pressure: ToolPressure) -> Gate {
        Gate {
            queue: VecDeque::new(),
            running: Vec::new(),
            pressure,
        }
    }

    pub fn join(&mut self, call: EventId, class: GateClass, wait: Observation) {
        self.queue.push_back(Waiting {
            call,
            class,
            since: now(),
            wait,
        });
        self.pressure.queued.add(1.0, &[]);
        self.observe_oldest();
    }

    pub fn start_next(&mut self) -> Option<EventId> {
        let first = self.queue.front()?;
        let may_start = match first.class {
            GateClass::Shared => self
                .running
                .iter()
                .all(|(_, class)| *class == GateClass::Shared),
            GateClass::Exclusive => self.running.is_empty(),
        };
        if !may_start {
            return None;
        }
        let started = self.queue.pop_front()?;
        self.pressure
            .queue_wait
            .observe(waited(started.since).as_secs_f64(), &[]);
        started.wait.end(None);
        self.pressure.queued.add(-1.0, &[]);
        self.pressure.in_progress.add(1.0, &[]);
        self.observe_oldest();
        self.running.push((started.call.clone(), started.class));
        Some(started.call)
    }

    pub fn release(&mut self, call: &EventId) {
        let before = self.running.len();
        self.running.retain(|(held, _)| held != call);
        if self.running.len() < before {
            self.pressure.in_progress.add(-1.0, &[]);
        }
    }

    pub fn holds(&self, call: &EventId) -> bool {
        self.running.iter().any(|(held, _)| held == call)
            || self.queue.iter().any(|waiting| waiting.call == *call)
    }

    pub fn is_empty(&self) -> bool {
        self.queue.is_empty() && self.running.is_empty()
    }

    pub fn clear(&mut self) {
        let queued = self.queue.len();
        let running = self.running.len();
        self.queue.clear();
        self.running.clear();
        self.pressure.queued.add(-(queued as f64), &[]);
        self.pressure.in_progress.add(-(running as f64), &[]);
        self.observe_oldest();
    }

    fn observe_oldest(&self) {
        let oldest = self
            .queue
            .front()
            .map_or(Duration::ZERO, |waiting| waited(waiting.since));
        self.pressure.oldest_queued.set(oldest.as_secs_f64(), &[]);
    }
}

impl Drop for Gate {
    fn drop(&mut self) {
        self.clear();
    }
}

fn waited(since: Instant) -> Duration {
    now().duration_since(since)
}
