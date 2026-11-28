use std::path::{Path, PathBuf};

use tetral_observability::{MetricKind, MetricSample, Metrics};

const LARGEST_EXACT_INTEGER: u64 = (1 << 53) - 1;
const UNBOUNDED_LIMIT: u64 = 1 << 60;
const V2_FILES: (&str, &str) = ("memory.current", "memory.max");
const V1_FILES: (&str, &str) = (
    "memory/memory.usage_in_bytes",
    "memory/memory.limit_in_bytes",
);
const PLACEMENT_GAUGES: [&str; 4] = [
    "runtimepod_active_sessions",
    "runtimepod_session_capacity",
    "runtimepod_ready",
    "runtimepod_accepting_commands",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ContainerMemory {
    pub usage_bytes: u64,
    pub limit_bytes: u64,
}

#[derive(Clone)]
pub struct Placement {
    cgroup: PathBuf,
    metrics: Metrics,
}

impl Placement {
    pub fn new(cgroup: PathBuf, metrics: Metrics) -> Placement {
        Placement { cgroup, metrics }
    }

    pub async fn container_memory(&self) -> Option<ContainerMemory> {
        container_memory(&self.cgroup).await
    }

    pub async fn placement_text(&self) -> String {
        let mut samples: Vec<MetricSample> = self
            .metrics
            .samples()
            .into_iter()
            .filter(|sample| PLACEMENT_GAUGES.contains(&sample.family.as_str()))
            .collect();
        samples.extend(self.memory_samples().await);
        tetral_observability::render_metrics(&samples)
    }

    pub async fn metrics_text(&self) -> String {
        let mut samples = self.metrics.samples();
        samples.extend(self.memory_samples().await);
        tetral_observability::render_metrics(&samples)
    }

    async fn memory_samples(&self) -> Vec<MetricSample> {
        let Some(memory) = self.container_memory().await else {
            return Vec::new();
        };
        vec![
            gauge(
                "runtimepod_container_memory_usage_bytes",
                "Current container cgroup memory usage.",
                memory.usage_bytes,
            ),
            gauge(
                "runtimepod_container_memory_limit_bytes",
                "Finite container cgroup memory limit.",
                memory.limit_bytes,
            ),
        ]
    }
}

fn gauge(name: &str, help: &str, value: u64) -> MetricSample {
    MetricSample {
        name: name.to_owned(),
        family: name.to_owned(),
        help: help.to_owned(),
        kind: MetricKind::Gauge,
        labels: Vec::new(),
        value: value as f64,
    }
}

pub async fn container_memory(cgroup: &Path) -> Option<ContainerMemory> {
    for (usage, limit) in [V2_FILES, V1_FILES] {
        let read = (
            tokio::fs::read_to_string(cgroup.join(usage)).await,
            tokio::fs::read_to_string(cgroup.join(limit)).await,
        );
        if let (Ok(usage), Ok(limit)) = read {
            return reading(usage.trim(), limit.trim());
        }
    }
    None
}

fn reading(usage: &str, limit: &str) -> Option<ContainerMemory> {
    let digits = |text: &str| !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit());
    if !digits(usage) || !digits(limit) || limit.starts_with('0') {
        return None;
    }
    let usage_bytes: u64 = usage.parse().ok()?;
    let limit_bytes: u64 = limit.parse().ok()?;
    if usage_bytes > LARGEST_EXACT_INTEGER
        || limit_bytes > LARGEST_EXACT_INTEGER
        || limit_bytes >= UNBOUNDED_LIMIT
    {
        return None;
    }
    Some(ContainerMemory {
        usage_bytes,
        limit_bytes,
    })
}
