use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use tetral_observability::{
    Cause, FieldValue, HeldSpan, Histogram, Metrics, Traceparent, start_child_span,
    start_root_span, write_event, write_failure,
};
use tetral_runtime_kernel::{Instant, now};

use crate::failures::RuntimeFailure;
use crate::ids::{EventId, ReviewToken, TokenCount};
use crate::ports::context_port::LoadCause;
use crate::ports::model_port::ModelRequest;
use crate::ports::turn_port::{TerminationCause, Usage};
use crate::scope::ThreadScope;
use crate::thread::task::ThreadExit;
use crate::thread::turn::RunEnd;

const RUN_COMPLETED: &str = "run.completed";
const RUN_SPAN: &str = "run";
const MODEL_SEPARATOR: char = '/';
const COLD_START_STARTED: &str = "cold_start.phase_started";
const COLD_START_PHASE: &str = "cold_start.phase_completed";
const COLD_START_COMPLETED: &str = "cold_start.completed";
const THREAD: &str = "thread";
const OK: &str = "ok";

#[derive(Clone)]
pub struct RunMetrics {
    service: String,
    runs: Histogram,
    phases: Histogram,
    cold_starts: Histogram,
}

impl RunMetrics {
    pub fn of(metrics: &Metrics) -> RunMetrics {
        let registry = metrics.registry();
        RunMetrics {
            service: metrics.service().to_owned(),
            runs: registry.histogram(
                "runtimepod_run_duration_seconds",
                "Duration of a run of a thread, in total and Engine's part.",
                &["scope"],
            ),
            phases: registry.histogram(
                "cold_start_phase_seconds",
                "Duration of one completed cold start phase.",
                &["service", "kind", "phase"],
            ),
            cold_starts: registry.histogram(
                "cold_start_seconds",
                "Duration of a completed cold start, in total and Engine's part.",
                &["service", "kind", "scope"],
            ),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Asked {
    ByADelivery,
    ByARecovery,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoredPromptAtLoad {
    Absent,
    Present,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StartKind {
    TakenOver,
    New,
    Reloaded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Load,
    FirstRequest,
}

impl StartKind {
    fn name(self) -> &'static str {
        match self {
            StartKind::TakenOver => "taken_over",
            StartKind::New => "new",
            StartKind::Reloaded => "reloaded",
        }
    }
}

impl Phase {
    fn name(self) -> &'static str {
        match self {
            Phase::Load => "load",
            Phase::FirstRequest => "first_request",
        }
    }

    fn field(self) -> &'static str {
        match self {
            Phase::Load => "load_ms",
            Phase::FirstRequest => "first_request_ms",
        }
    }
}

fn milliseconds(duration: Duration) -> FieldValue {
    FieldValue::from(u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
}

fn phase_started(phase: Phase) {
    write_event(
        COLD_START_STARTED,
        &[
            ("cold_start.kind", FieldValue::from(THREAD)),
            ("cold_start.phase", FieldValue::from(phase.name())),
        ],
    );
}

fn phase_completed(phase: Phase, took: Duration) {
    write_event(
        COLD_START_PHASE,
        &[
            ("cold_start.kind", FieldValue::from(THREAD)),
            ("cold_start.phase", FieldValue::from(phase.name())),
            (phase.field(), milliseconds(took)),
        ],
    );
}

#[derive(Debug)]
pub struct ThreadLoadStart {
    began: Instant,
    asked: Asked,
}

impl ThreadLoadStart {
    pub fn begin(cause: &LoadCause) -> ThreadLoadStart {
        phase_started(Phase::Load);
        ThreadLoadStart {
            began: now(),
            asked: match cause {
                LoadCause::Delivery => Asked::ByADelivery,
                LoadCause::Recovery { .. } => Asked::ByARecovery,
            },
        }
    }

    pub fn failed(self, failure: &RuntimeFailure) {
        write_event(
            COLD_START_COMPLETED,
            &[
                ("cold_start.kind", FieldValue::from(THREAD)),
                ("outcome", FieldValue::from(failure.code())),
                (
                    Phase::Load.field(),
                    milliseconds(now().saturating_duration_since(self.began)),
                ),
            ],
        );
    }

    pub fn loaded(self, prompt: StoredPromptAtLoad) -> ThreadColdStart {
        let loaded = now();
        let load = loaded.saturating_duration_since(self.began);
        phase_completed(Phase::Load, load);
        phase_started(Phase::FirstRequest);
        ThreadColdStart {
            kind: match (self.asked, prompt) {
                (Asked::ByARecovery, _) => StartKind::TakenOver,
                (Asked::ByADelivery, StoredPromptAtLoad::Absent) => StartKind::New,
                (Asked::ByADelivery, StoredPromptAtLoad::Present) => StartKind::Reloaded,
            },
            began: self.began,
            load,
            loaded,
        }
    }
}

#[derive(Debug)]
pub struct ThreadColdStart {
    kind: StartKind,
    began: Instant,
    load: Duration,
    loaded: Instant,
}

impl ThreadColdStart {
    pub fn ended_after_its_load(self, metrics: &RunMetrics) {
        self.completed(metrics, None);
    }

    fn completed(self, metrics: &RunMetrics, first_request: Option<Duration>) {
        let mut fields = vec![
            ("cold_start.kind", FieldValue::from(THREAD)),
            ("cold_start.start_kind", FieldValue::from(self.kind.name())),
            ("outcome", FieldValue::from(OK)),
            (Phase::Load.field(), milliseconds(self.load)),
        ];
        if let Some(took) = first_request {
            fields.push((Phase::FirstRequest.field(), milliseconds(took)));
        }
        write_event(COLD_START_COMPLETED, &fields);
        let service = metrics.service.as_str();
        let mut total = self.load;
        metrics.phases.observe(
            self.load.as_secs_f64(),
            &[service, THREAD, Phase::Load.name()],
        );
        if let Some(took) = first_request {
            total += took;
            metrics.phases.observe(
                took.as_secs_f64(),
                &[service, THREAD, Phase::FirstRequest.name()],
            );
        }
        for scope in ["total", "engine"] {
            metrics
                .cold_starts
                .observe(total.as_secs_f64(), &[service, THREAD, scope]);
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Occupied {
    Model,
    Tool,
    Review,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Split {
    pub(crate) model: Duration,
    pub(crate) tool: Duration,
    pub(crate) wait: Duration,
    pub(crate) engine: Duration,
}

pub(crate) fn split(total: Duration, occupied: &[(Occupied, Duration, Duration)]) -> Split {
    let mut edges: Vec<Duration> = occupied
        .iter()
        .flat_map(|(_, from, to)| [(*from).min(total), (*to).min(total)])
        .chain([Duration::ZERO, total])
        .collect();
    edges.sort();
    edges.dedup();
    let mut split = Split::default();
    for pair in edges.windows(2) {
        let [from, to] = pair else {
            continue;
        };
        let busy = occupied
            .iter()
            .filter(|(_, began, ended)| began <= from && ended >= to)
            .map(|(kind, _, _)| *kind)
            .min();
        let length = to.saturating_sub(*from);
        match busy {
            Some(Occupied::Model) => split.model += length,
            Some(Occupied::Tool) => split.tool += length,
            Some(Occupied::Review) => split.wait += length,
            None => split.engine += length,
        }
    }
    split
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Tokens {
    input_uncached: TokenCount,
    input_cache_read: TokenCount,
    input_cache_write: TokenCount,
    output: TokenCount,
}

impl Tokens {
    fn of(usage: &Usage) -> Tokens {
        let counted = |count: Option<TokenCount>| count.unwrap_or_default();
        Tokens {
            input_uncached: counted(usage.input_uncached),
            input_cache_read: counted(usage.cache_read),
            input_cache_write: counted(usage.cache_creation),
            output: usage.output,
        }
    }

    fn add(&mut self, more: Tokens) {
        self.input_uncached.0 = self.input_uncached.0.saturating_add(more.input_uncached.0);
        self.input_cache_read.0 = self
            .input_cache_read
            .0
            .saturating_add(more.input_cache_read.0);
        self.input_cache_write.0 = self
            .input_cache_write
            .0
            .saturating_add(more.input_cache_write.0);
        self.output.0 = self.output.0.saturating_add(more.output.0);
    }

    fn fields(self) -> [(&'static str, FieldValue); 4] {
        [
            (
                "tokens.input_uncached",
                FieldValue::from(self.input_uncached.0),
            ),
            (
                "tokens.input_cache_read",
                FieldValue::from(self.input_cache_read.0),
            ),
            (
                "tokens.input_cache_write",
                FieldValue::from(self.input_cache_write.0),
            ),
            ("tokens.output", FieldValue::from(self.output.0)),
        ]
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub(super) enum RunFailure {
    #[error("the run's model request failed and its turn ended with that error")]
    ModelRequestFailed,
    #[error("the run's thread was terminated for {0}")]
    Terminated(&'static str),
}

impl RunFailure {
    pub(super) fn of_a_termination(cause: &TerminationCause) -> RunFailure {
        RunFailure::Terminated(match cause {
            TerminationCause::Provider { .. } => "a provider's error",
            TerminationCause::InvalidSequence => "an invalid sequence",
            TerminationCause::InputCommitExhausted => "an input commit that ran out of attempts",
        })
    }

    fn code(self) -> &'static str {
        match self {
            RunFailure::ModelRequestFailed => "run_model_request_failed",
            RunFailure::Terminated(_) => "run_terminated",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RunOutcome {
    Idle,
    Yielded,
    Interrupted,
    CustodyLost,
    Failed(RunFailure),
}

impl RunOutcome {
    fn name(self) -> &'static str {
        match self {
            RunOutcome::Idle => "idle",
            RunOutcome::Yielded => "yielded",
            RunOutcome::Interrupted => "interrupted",
            RunOutcome::CustodyLost => "custody_lost",
            RunOutcome::Failed(_) => "failed",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Holder {
    Call(EventId),
    Review(ReviewToken),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RunAtLoad {
    Open,
    Absent,
}

struct Metering {
    span: HeldSpan,
    began: Instant,
    taken_over: bool,
    ran: Vec<(Occupied, Instant, Instant)>,
    open: BTreeMap<Holder, (Occupied, Instant)>,
    model_requests: i64,
    tool_calls: i64,
    tokens: Tokens,
    answered: Option<EventId>,
    waiting: Vec<EventId>,
    outcome: Option<RunOutcome>,
}

pub(super) struct RunMeter {
    metrics: RunMetrics,
    cold_start: Option<ThreadColdStart>,
    taken_over: Option<Instant>,
    link: Option<Traceparent>,
    run: Option<Metering>,
}

impl RunMeter {
    pub(super) fn new(
        metrics: RunMetrics,
        cold_start: Option<ThreadColdStart>,
        run: RunAtLoad,
    ) -> RunMeter {
        let taken_over = match run {
            RunAtLoad::Open => Some(cold_start.as_ref().map_or_else(now, |cold| cold.began)),
            RunAtLoad::Absent => None,
        };
        RunMeter {
            metrics,
            cold_start,
            taken_over,
            link: None,
            run: None,
        }
    }

    pub(super) fn forget_deliveries(&mut self) {
        self.link = None;
    }

    pub(super) fn delivered(&mut self, trace: Option<Traceparent>) {
        if self.link.is_none() {
            self.link = trace;
        }
    }

    pub(super) fn begin(&mut self, scope: &ThreadScope, answered: Option<EventId>) -> HeldSpan {
        let (began, taken_over) = match self.taken_over.take() {
            Some(loaded) => (loaded, true),
            None => (now(), false),
        };
        let span = start_root_span(
            RUN_SPAN,
            self.link.take(),
            &[
                ("session.id", FieldValue::from(scope.session.0.as_str())),
                ("thread.id", FieldValue::from(scope.thread.0.as_str())),
                ("workspace.id", FieldValue::from(scope.workspace.0.as_str())),
            ],
        );
        self.run = Some(Metering {
            span: span.clone(),
            began,
            taken_over,
            ran: Vec::new(),
            open: BTreeMap::new(),
            model_requests: 0,
            tool_calls: 0,
            tokens: Tokens::default(),
            answered,
            waiting: Vec::new(),
            outcome: None,
        });
        span
    }

    pub(super) fn asked(&mut self) {
        if let Some(cold) = self.cold_start.take() {
            let took = now().saturating_duration_since(cold.loaded);
            phase_completed(Phase::FirstRequest, took);
            cold.completed(&self.metrics, Some(took));
        }
        if let Some(run) = self.run.as_mut() {
            run.model_requests += 1;
        }
    }

    pub(super) fn used(&mut self, usage: &Usage) {
        if let Some(run) = self.run.as_mut() {
            run.tokens.add(Tokens::of(usage));
        }
    }

    pub(super) fn ran_the_model(&mut self, began: Instant, ended: Instant) {
        if let Some(run) = self.run.as_mut() {
            run.ran.push((Occupied::Model, began, ended));
        }
    }

    pub(super) fn call_began(&mut self, call: &EventId) {
        if let Some(run) = self.run.as_mut() {
            run.tool_calls += 1;
            run.open
                .insert(Holder::Call(call.clone()), (Occupied::Tool, now()));
        }
    }

    pub(super) fn call_ended(&mut self, call: &EventId) {
        self.close(Holder::Call(call.clone()));
    }

    pub(super) fn review_began(&mut self, review: ReviewToken) {
        if let Some(run) = self.run.as_mut() {
            run.open
                .insert(Holder::Review(review), (Occupied::Review, now()));
        }
    }

    pub(super) fn review_ended(&mut self, review: ReviewToken) {
        self.close(Holder::Review(review));
    }

    fn close(&mut self, holder: Holder) {
        if let Some(run) = self.run.as_mut()
            && let Some((kind, began)) = run.open.remove(&holder)
        {
            run.ran.push((kind, began, now()));
        }
    }

    pub(super) fn waits_on(&mut self, calls: &[EventId]) {
        if let Some(run) = self.run.as_mut() {
            run.waiting = calls.to_vec();
        }
    }

    pub(super) fn closed(&mut self, outcome: RunOutcome) {
        if let Some(run) = self.run.as_mut() {
            run.outcome = Some(outcome);
        }
    }

    pub(super) fn ended(&mut self, end: RunEnd, open: RunAtLoad) {
        let Some(mut run) = self.run.take() else {
            return;
        };
        let outcome = match (run.outcome.take(), end, open) {
            (Some(outcome), _, _) => Some(outcome),
            (None, RunEnd::Settled, RunAtLoad::Open) => Some(RunOutcome::Yielded),
            (None, RunEnd::Leaves(ThreadExit::CustodyLost), _) => Some(RunOutcome::CustodyLost),
            (None, RunEnd::Leaves(ThreadExit::Closed), _) => Some(RunOutcome::Interrupted),
            (None, _, _) => None,
        };
        if let Some(outcome) = outcome {
            self.record(&run, outcome);
        }
        run.span.end();
        self.settled();
    }

    pub(super) fn settled(&mut self) {
        if let Some(cold) = self.cold_start.take() {
            cold.completed(&self.metrics, None);
        }
    }

    fn record(&self, run: &Metering, outcome: RunOutcome) {
        let ended = now();
        let since = |at: Instant| at.saturating_duration_since(run.began);
        let occupied: Vec<(Occupied, Duration, Duration)> = run
            .ran
            .iter()
            .map(|(kind, began, until)| (*kind, since(*began), since(*until)))
            .chain(
                run.open
                    .values()
                    .map(|(kind, began)| (*kind, since(*began), since(ended))),
            )
            .collect();
        let total = since(ended);
        let split = split(total, &occupied);
        let mut fields = vec![
            ("model_ms", milliseconds(split.model)),
            ("tool_ms", milliseconds(split.tool)),
            ("wait_ms", milliseconds(split.wait)),
            ("model_requests", FieldValue::from(run.model_requests)),
            ("tool_calls", FieldValue::from(run.tool_calls)),
            ("outcome", FieldValue::from(outcome.name())),
        ];
        fields.extend(run.tokens.fields());
        if run.taken_over {
            fields.push(("run.taken_over", FieldValue::from(true)));
        }
        if let Some(answered) = &run.answered {
            fields.push((
                "run.answered.tool.use.event.id",
                FieldValue::from(answered.0.as_str()),
            ));
        }
        if !run.waiting.is_empty() {
            let waiting: Vec<&str> = run.waiting.iter().map(|call| call.0.as_str()).collect();
            fields.push((
                "run.waiting.tool.use.event.ids",
                FieldValue::from(waiting.join(",")),
            ));
        }
        run.span.in_scope(|| match outcome {
            RunOutcome::Failed(failure) => {
                write_failure(RUN_COMPLETED, failure.code(), Cause::of(&failure), &fields);
            }
            RunOutcome::Idle
            | RunOutcome::Yielded
            | RunOutcome::Interrupted
            | RunOutcome::CustodyLost => write_event(RUN_COMPLETED, &fields),
        });
        self.metrics.runs.observe(total.as_secs_f64(), &["total"]);
        self.metrics
            .runs
            .observe(split.engine.as_secs_f64(), &["engine"]);
    }
}

pub(crate) struct Chat {
    span: HeldSpan,
    settled: bool,
}

impl Chat {
    pub(crate) fn of(request: &ModelRequest<'_>) -> Chat {
        let (provider, model) = request
            .model
            .split_once(MODEL_SEPARATOR)
            .unwrap_or(("", request.model));
        let span = start_child_span(
            &format!("chat {model}"),
            &[
                (
                    "model_request.id",
                    FieldValue::from(request.request.0.as_str()),
                ),
                ("provider.id", FieldValue::from(provider)),
                ("model.id", FieldValue::from(model)),
            ],
        );
        Chat {
            span,
            settled: false,
        }
    }

    pub(crate) fn enters<F: Future>(&self, future: F) -> impl Future<Output = F::Output> + use<F> {
        self.span.enters(future)
    }

    pub(crate) fn completed(mut self, usage: &Usage) {
        let mut fields = vec![("outcome", FieldValue::from("completed"))];
        fields.extend(Tokens::of(usage).fields());
        self.span.set(&fields);
        self.settled = true;
    }

    pub(crate) fn failed(mut self) {
        self.span.set(&[("outcome", FieldValue::from("failed"))]);
        self.settled = true;
    }
}

impl Drop for Chat {
    fn drop(&mut self) {
        if !self.settled {
            self.span.set(&[("outcome", FieldValue::from("stopped"))]);
        }
        self.span.end();
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{Occupied, Split, split};

    fn seconds(from: u64, to: u64) -> (Duration, Duration) {
        (Duration::from_secs(from), Duration::from_secs(to))
    }

    #[test]
    fn a_run_is_split_without_overlap_with_the_model_before_tools_and_tools_before_reviews() {
        let at = |kind, (from, to)| (kind, from, to);
        let run = [
            at(Occupied::Model, seconds(0, 1)),
            at(Occupied::Tool, seconds(2, 5)),
            at(Occupied::Tool, seconds(4, 7)),
            at(Occupied::Review, seconds(6, 8)),
            at(Occupied::Model, seconds(6, 7)),
            at(Occupied::Model, seconds(9, 12)),
        ];
        assert_eq!(
            split(Duration::from_secs(10), &run),
            Split {
                model: Duration::from_secs(3),
                tool: Duration::from_secs(4),
                wait: Duration::from_secs(1),
                engine: Duration::from_secs(2),
            }
        );
    }
}
