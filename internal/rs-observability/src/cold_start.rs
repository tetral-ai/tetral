use std::time::{Duration, Instant};

use crate::metrics::Histogram;
use crate::telemetry::Telemetry;

const SERVICE_POD: &str = "service_pod";
const NEW: &str = "new";
const OK: &str = "ok";
const PHASES: [ColdStartPhase; 3] = [
    ColdStartPhase::Config,
    ColdStartPhase::Dependencies,
    ColdStartPhase::Ready,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColdStartPhase {
    Config,
    Dependencies,
    Ready,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColdStartFailure {
    ConfigError,
    StartupError,
}

pub struct ServiceColdStart {
    service: String,
    durations: [Duration; 3],
    current: usize,
    phase_started: Instant,
    finished: bool,
    phase_seconds: Histogram,
    total_seconds: Histogram,
}

impl ColdStartPhase {
    pub fn name(self) -> &'static str {
        match self {
            ColdStartPhase::Config => "config",
            ColdStartPhase::Dependencies => "dependencies",
            ColdStartPhase::Ready => "ready",
        }
    }
}

impl ColdStartFailure {
    pub fn code(self) -> &'static str {
        match self {
            ColdStartFailure::ConfigError => "config_error",
            ColdStartFailure::StartupError => "startup_error",
        }
    }
}

fn milliseconds(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn record_phase_started(phase: ColdStartPhase) {
    tracing::info!(
        cold_start.kind = SERVICE_POD,
        cold_start.phase = phase.name(),
        "cold_start.phase_started"
    );
}

fn record_phase_completed(phase: ColdStartPhase, elapsed: Duration) {
    let ms = milliseconds(elapsed);
    match phase {
        ColdStartPhase::Config => tracing::info!(
            cold_start.kind = SERVICE_POD,
            cold_start.phase = phase.name(),
            config_ms = ms,
            "cold_start.phase_completed"
        ),
        ColdStartPhase::Dependencies => tracing::info!(
            cold_start.kind = SERVICE_POD,
            cold_start.phase = phase.name(),
            dependencies_ms = ms,
            "cold_start.phase_completed"
        ),
        ColdStartPhase::Ready => tracing::info!(
            cold_start.kind = SERVICE_POD,
            cold_start.phase = phase.name(),
            ready_ms = ms,
            "cold_start.phase_completed"
        ),
    }
}

impl ServiceColdStart {
    pub fn begin(telemetry: &Telemetry, process_started: Instant) -> ServiceColdStart {
        let registry = telemetry.registry();
        let cold_start = ServiceColdStart {
            service: telemetry.service().to_owned(),
            durations: [Duration::ZERO; 3],
            current: 0,
            phase_started: process_started,
            finished: false,
            phase_seconds: registry.histogram(
                "cold_start_phase_seconds",
                "Duration of one completed cold start phase.",
                &["service", "kind", "phase"],
            ),
            total_seconds: registry.histogram(
                "cold_start_seconds",
                "Duration of a completed cold start, in total and Engine's part.",
                &["service", "kind", "scope"],
            ),
        };
        record_phase_started(PHASES[0]);
        cold_start
    }

    pub fn phase(&self) -> Option<ColdStartPhase> {
        if self.finished {
            None
        } else {
            PHASES.get(self.current).copied()
        }
    }

    pub fn end_phase(&mut self, phase: ColdStartPhase) {
        if self.phase() != Some(phase) {
            return;
        }
        self.complete_phase();
        match PHASES.get(self.current) {
            Some(next) => record_phase_started(*next),
            None => self.finish(OK),
        }
    }

    pub fn fail(&mut self, failure: ColdStartFailure) {
        if self.finished {
            return;
        }
        let index = self.current.min(PHASES.len() - 1);
        self.durations[index] = self.phase_started.elapsed();
        self.finish(failure.code());
    }

    fn complete_phase(&mut self) {
        let now = Instant::now();
        let elapsed = now.saturating_duration_since(self.phase_started);
        let phase = PHASES[self.current];
        self.durations[self.current] = elapsed;
        record_phase_completed(phase, elapsed);
        self.current += 1;
        self.phase_started = now;
    }

    fn finish(&mut self, outcome: &str) {
        self.finished = true;
        let [config, dependencies, ready] = self.durations;
        tracing::info!(
            cold_start.kind = SERVICE_POD,
            cold_start.start_kind = NEW,
            outcome = outcome,
            config_ms = milliseconds(config),
            dependencies_ms = milliseconds(dependencies),
            ready_ms = milliseconds(ready),
            "cold_start.completed"
        );
        if outcome != OK {
            return;
        }
        for (phase, duration) in PHASES.iter().zip(self.durations) {
            self.phase_seconds.observe(
                duration.as_secs_f64(),
                &[&self.service, SERVICE_POD, phase.name()],
            );
        }
        let total: Duration = self.durations.iter().sum();
        self.total_seconds
            .observe(total.as_secs_f64(), &[&self.service, SERVICE_POD, "total"]);
        self.total_seconds
            .observe(total.as_secs_f64(), &[&self.service, SERVICE_POD, "engine"]);
    }
}
