use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt::Write as _;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::time::Instant;

use crate::declarations::{
    LabelValues, MetricDeclaration, MetricKind, Tables, UndeclaredPolicy, bucket_bounds,
};

pub const REQUEST_DURATION_BUCKETS: [f64; 11] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];
pub const LONG_OPERATION_DURATION_BUCKETS: [f64; 12] = [
    0.1, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0, 1800.0,
];

#[derive(Clone, Debug, PartialEq)]
pub struct MetricSample {
    pub name: String,
    pub family: String,
    pub help: String,
    pub kind: MetricKind,
    pub labels: Vec<(String, String)>,
    pub value: f64,
}

#[derive(Debug, Default)]
struct Series {
    value: f64,
    waits: BTreeSet<(Instant, u64)>,
    count: u64,
    sum: f64,
    buckets: Vec<u64>,
}

#[derive(Debug)]
struct Family {
    name: String,
    help: String,
    kind: MetricKind,
    labels: Vec<String>,
    allowed: Vec<Option<HashSet<String>>>,
    buckets: Vec<f64>,
    series: BTreeMap<Vec<String>, Series>,
}

#[derive(Debug)]
struct RegistryState {
    families: Vec<Family>,
    waits_begun: u64,
}

#[derive(Debug)]
struct RegistryShared {
    tables: Arc<Tables>,
    policy: UndeclaredPolicy,
    state: Mutex<RegistryState>,
}

#[derive(Clone, Debug)]
pub struct MetricRegistry {
    shared: Arc<RegistryShared>,
}

#[derive(Clone, Debug)]
struct Handle {
    shared: Arc<RegistryShared>,
    family: usize,
}

#[derive(Clone, Debug)]
pub struct Counter {
    handle: Option<Handle>,
}

#[derive(Clone, Debug)]
pub struct Gauge {
    handle: Option<Handle>,
}

#[derive(Clone, Debug)]
pub struct Histogram {
    handle: Option<Handle>,
}

#[derive(Clone, Debug)]
pub struct OldestWait {
    handle: Option<Handle>,
}

#[derive(Debug)]
pub struct Wait {
    held: Option<(Handle, Vec<String>, (Instant, u64))>,
}

impl MetricRegistry {
    pub(crate) fn new(tables: Arc<Tables>, policy: UndeclaredPolicy) -> MetricRegistry {
        MetricRegistry {
            shared: Arc::new(RegistryShared {
                tables,
                policy,
                state: Mutex::new(RegistryState {
                    families: Vec::new(),
                    waits_begun: 0,
                }),
            }),
        }
    }

    pub fn counter(&self, name: &str, help: &str, labels: &[&str]) -> Counter {
        Counter {
            handle: self.register(name, help, MetricKind::Counter, labels),
        }
    }

    pub fn gauge(&self, name: &str, help: &str, labels: &[&str]) -> Gauge {
        Gauge {
            handle: self.register(name, help, MetricKind::Gauge, labels),
        }
    }

    pub fn histogram(&self, name: &str, help: &str, labels: &[&str]) -> Histogram {
        Histogram {
            handle: self.register(name, help, MetricKind::Histogram, labels),
        }
    }

    pub fn oldest_wait(&self, name: &str, help: &str, labels: &[&str]) -> OldestWait {
        OldestWait {
            handle: self.register(name, help, MetricKind::Gauge, labels),
        }
    }

    pub fn samples(&self) -> Vec<MetricSample> {
        let state = self
            .shared
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut samples = Vec::new();
        let read_at = Instant::now();
        for family in &state.families {
            for (values, series) in &family.series {
                let labels: Vec<(String, String)> = family
                    .labels
                    .iter()
                    .cloned()
                    .zip(values.iter().cloned())
                    .collect();
                let mut sample = |suffix: &str, labels: Vec<(String, String)>, value: f64| {
                    samples.push(MetricSample {
                        name: format!("{}{suffix}", family.name),
                        family: family.name.clone(),
                        help: family.help.clone(),
                        kind: family.kind,
                        labels,
                        value,
                    });
                };
                if family.kind != MetricKind::Histogram {
                    let value = series.waits.first().map_or(series.value, |(since, _)| {
                        read_at.saturating_duration_since(*since).as_secs_f64()
                    });
                    sample("", labels, value);
                    continue;
                }
                for (bound, count) in family.buckets.iter().zip(&series.buckets) {
                    let mut bucket_labels = labels.clone();
                    bucket_labels.push(("le".to_owned(), format_number(*bound)));
                    sample("_bucket", bucket_labels, *count as f64);
                }
                let mut infinite_labels = labels.clone();
                infinite_labels.push(("le".to_owned(), "+Inf".to_owned()));
                sample("_bucket", infinite_labels, series.count as f64);
                sample("_count", labels.clone(), series.count as f64);
                sample("_sum", labels, series.sum);
            }
        }
        samples
    }

    pub fn text(&self) -> String {
        render_metrics(&self.samples())
    }

    fn register(
        &self,
        name: &str,
        help: &str,
        kind: MetricKind,
        labels: &[&str],
    ) -> Option<Handle> {
        let Some(declared) = self.shared.tables.metric(name) else {
            self.refuse(format!(
                "undeclared metric family {name:?}; declare it in the service's observability.json"
            ));
            return None;
        };
        if declared.kind != kind || !same_label_names(declared, labels) {
            let declared_labels: Vec<&str> = declared.labels.keys().map(String::as_str).collect();
            self.refuse(format!(
                "metric family {name:?} is declared as a {} with labels {declared_labels:?}, not a {} with labels {labels:?}",
                declared.kind.as_str(),
                kind.as_str()
            ));
            return None;
        }
        let mut state = self
            .shared
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(index) = state.families.iter().position(|family| family.name == name) {
            let same_order = state.families[index]
                .labels
                .iter()
                .map(String::as_str)
                .eq(labels.iter().copied());
            drop(state);
            if !same_order {
                self.refuse(format!(
                    "metric family {name:?} registered with two label orders"
                ));
                return None;
            }
            return Some(Handle {
                shared: Arc::clone(&self.shared),
                family: index,
            });
        }
        let allowed = labels
            .iter()
            .map(|label| match declared.labels.get(*label) {
                Some(LabelValues::Values(values)) => Some(values.iter().cloned().collect()),
                _ => None,
            })
            .collect();
        let buckets = match (&declared.buckets, kind) {
            (Some(buckets), MetricKind::Histogram) => bucket_bounds(buckets).unwrap_or_default(),
            _ => Vec::new(),
        };
        state.families.push(Family {
            name: name.to_owned(),
            help: help.to_owned(),
            kind,
            labels: labels.iter().map(|label| (*label).to_owned()).collect(),
            allowed,
            buckets,
            series: BTreeMap::new(),
        });
        Some(Handle {
            shared: Arc::clone(&self.shared),
            family: state.families.len() - 1,
        })
    }

    fn refuse(&self, problem: String) {
        if self.shared.policy == UndeclaredPolicy::Panic {
            panic!("tetral-observability: {problem}");
        }
    }
}

fn same_label_names(declared: &MetricDeclaration, labels: &[&str]) -> bool {
    let named: BTreeSet<&str> = labels.iter().copied().collect();
    named.len() == labels.len()
        && named.len() == declared.labels.len()
        && named
            .iter()
            .all(|label| declared.labels.contains_key(*label))
}

impl Handle {
    fn update(&self, values: &[&str], change: impl FnOnce(&mut Series, &[f64])) {
        self.update_counting(values, |series, bounds, _| change(series, bounds));
    }

    fn update_counting(&self, values: &[&str], change: impl FnOnce(&mut Series, &[f64], &mut u64)) {
        let mut state = self
            .shared
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let RegistryState {
            families,
            waits_begun,
        } = &mut *state;
        let Some(family) = families.get_mut(self.family) else {
            return;
        };
        if values.len() != family.labels.len() {
            let name = family.name.clone();
            drop(state);
            if self.shared.policy == UndeclaredPolicy::Panic {
                panic!(
                    "tetral-observability: metric family {name:?} observed with the wrong label count"
                );
            }
            return;
        }
        let refused = family
            .allowed
            .iter()
            .zip(values)
            .any(|(allowed, value)| allowed.as_ref().is_some_and(|set| !set.contains(*value)));
        if refused {
            return;
        }
        let bucket_count = family.buckets.len();
        let series = family
            .series
            .entry(values.iter().map(|value| (*value).to_owned()).collect())
            .or_insert_with(|| Series {
                buckets: vec![0; bucket_count],
                ..Series::default()
            });
        change(series, &family.buckets, waits_begun);
    }
}

impl Counter {
    pub fn add(&self, delta: f64, labels: &[&str]) {
        if let Some(handle) = &self.handle
            && delta >= 0.0
        {
            handle.update(labels, |series, _| series.value += delta);
        }
    }
}

impl Gauge {
    pub fn set(&self, value: f64, labels: &[&str]) {
        if let Some(handle) = &self.handle
            && value.is_finite()
        {
            handle.update(labels, |series, _| series.value = value);
        }
    }

    pub fn add(&self, delta: f64, labels: &[&str]) {
        if let Some(handle) = &self.handle
            && delta.is_finite()
        {
            handle.update(labels, |series, _| series.value += delta);
        }
    }
}

impl Histogram {
    pub fn observe(&self, value: f64, labels: &[&str]) {
        if let Some(handle) = &self.handle
            && value.is_finite()
            && value >= 0.0
        {
            handle.update(labels, |series, bounds| {
                series.count += 1;
                series.sum += value;
                for (bucket, bound) in series.buckets.iter_mut().zip(bounds) {
                    if value <= *bound {
                        *bucket += 1;
                    }
                }
            });
        }
    }

    pub fn show(&self, labels: &[&str]) {
        if let Some(handle) = &self.handle {
            handle.update(labels, |_, _| {});
        }
    }
}

impl OldestWait {
    pub fn show(&self, labels: &[&str]) {
        if let Some(handle) = &self.handle {
            handle.update(labels, |_, _| {});
        }
    }

    pub fn begin(&self, labels: &[&str]) -> Wait {
        let Some(handle) = &self.handle else {
            return Wait { held: None };
        };
        let mut begun = None;
        handle.update_counting(labels, |series, _, waits_begun| {
            *waits_begun += 1;
            let wait = (Instant::now(), *waits_begun);
            series.waits.insert(wait);
            begun = Some(wait);
        });
        Wait {
            held: begun.map(|wait| {
                let labels = labels.iter().map(|label| (*label).to_owned()).collect();
                (handle.clone(), labels, wait)
            }),
        }
    }
}

impl Drop for Wait {
    fn drop(&mut self) {
        if let Some((handle, labels, wait)) = self.held.take() {
            let labels: Vec<&str> = labels.iter().map(String::as_str).collect();
            handle.update(&labels, |series, _| {
                series.waits.remove(&wait);
            });
        }
    }
}

pub fn render_metrics(samples: &[MetricSample]) -> String {
    let mut order: Vec<&str> = Vec::new();
    let mut by_family: BTreeMap<&str, Vec<&MetricSample>> = BTreeMap::new();
    for sample in samples {
        if !by_family.contains_key(sample.family.as_str()) {
            order.push(&sample.family);
        }
        by_family.entry(&sample.family).or_default().push(sample);
    }
    let mut text = String::new();
    for family in order {
        let Some(members) = by_family.get(family) else {
            continue;
        };
        let Some(first) = members.first() else {
            continue;
        };
        let help = if first.help.is_empty() {
            family
        } else {
            first.help.as_str()
        };
        let _ = write!(
            text,
            "# HELP {family} {help}\n# TYPE {family} {}\n",
            first.kind.as_str()
        );
        for sample in members {
            let _ = writeln!(
                text,
                "{}{} {}",
                sample.name,
                label_text(&sample.labels),
                format_number(sample.value)
            );
        }
    }
    text
}

fn label_text(labels: &[(String, String)]) -> String {
    if labels.is_empty() {
        return String::new();
    }
    let mut sorted: Vec<&(String, String)> = labels.iter().collect();
    sorted.sort_by(|left, right| left.0.cmp(&right.0));
    let parts: Vec<String> = sorted
        .iter()
        .map(|(name, value)| {
            let escaped = value
                .replace('\\', "\\\\")
                .replace('\n', "\\n")
                .replace('"', "\\\"");
            format!("{name}=\"{escaped}\"")
        })
        .collect();
    format!("{{{}}}", parts.join(","))
}

fn format_number(value: f64) -> String {
    if value.is_nan() {
        "NaN".to_owned()
    } else if value.is_infinite() {
        if value > 0.0 { "+Inf" } else { "-Inf" }.to_owned()
    } else {
        format!("{value}")
    }
}
