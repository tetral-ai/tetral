#![cfg(test)]

mod support;

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

use support::{options, recording};
use tetral_observability::{MetricRegistry, UndeclaredPolicy};
use tetral_runtime_testkit::{TestClock, run};

const OBSERVE_TEST_TABLE: &str = r#"{
  "service": "observe-test",
  "events": {},
  "operations": {},
  "metrics": {
    "observe_test_rejected_total": {"type": "counter", "audience": "operators", "labels": {"cause": ["capacity"]}},
    "observe_test_wait_seconds": {"type": "histogram", "audience": "operators", "labels": {"kind": ["lease"], "service": "service names"}, "buckets": [1, 2]},
    "observe_test_inflight": {"type": "gauge", "audience": "operators", "labels": {"operation": "operation names", "outcome": ["ok"]}},
    "observe_test_oldest_wait_seconds": {"type": "gauge", "audience": "operators", "labels": {"kind": ["lease", "renew"]}}
  },
  "spans": {}
}"#;

fn refused_creations(registry: &MetricRegistry) -> Vec<(&'static str, bool)> {
    let creations: [(&str, &dyn Fn()); 5] = [
        ("undeclared name", &|| {
            registry.counter("observe_test_undeclared_total", "Undeclared.", &["cause"]);
        }),
        ("another type", &|| {
            registry.gauge("observe_test_rejected_total", "Wrong type.", &["cause"]);
        }),
        ("other label name", &|| {
            registry.counter("observe_test_rejected_total", "Wrong label.", &["reason"]);
        }),
        ("a missing label", &|| {
            registry.histogram("observe_test_wait_seconds", "Missing label.", &["kind"]);
        }),
        ("a repeated label in place of a declared one", &|| {
            registry.gauge(
                "observe_test_inflight",
                "Repeated label.",
                &["operation", "operation"],
            );
        }),
    ];
    creations
        .into_iter()
        .map(|(name, create)| (name, catch_unwind(AssertUnwindSafe(create)).is_err()))
        .collect()
}

#[test]
fn the_registry_creates_only_declared_families_with_their_declared_shape() {
    let (strict, _) = recording(options(
        "observe-test",
        OBSERVE_TEST_TABLE,
        UndeclaredPolicy::Panic,
    ));
    let refused = refused_creations(strict.registry());
    let (lenient, _) = recording(options(
        "observe-test",
        OBSERVE_TEST_TABLE,
        UndeclaredPolicy::Record,
    ));
    let registry = lenient.registry();
    registry
        .counter("observe_test_undeclared_total", "Undeclared.", &["cause"])
        .add(1.0, &["capacity"]);
    let wait = registry.histogram(
        "observe_test_wait_seconds",
        "Declared.",
        &["service", "kind"],
    );
    wait.observe(1.5, &["observe-test", "lease"]);
    wait.observe(1.5, &["observe-test", "renew"]);
    registry
        .gauge(
            "observe_test_inflight",
            "Repeated label.",
            &["operation", "operation"],
        )
        .set(1.0, &["lease.renew", "lease.renew"]);
    registry
        .gauge(
            "observe_test_inflight",
            "Declared.",
            &["operation", "outcome"],
        )
        .set(2.0, &["lease.renew", "ok"]);
    let want = [
        "# HELP observe_test_wait_seconds Declared.",
        "# TYPE observe_test_wait_seconds histogram",
        r#"observe_test_wait_seconds_bucket{kind="lease",le="1",service="observe-test"} 0"#,
        r#"observe_test_wait_seconds_bucket{kind="lease",le="2",service="observe-test"} 1"#,
        r#"observe_test_wait_seconds_bucket{kind="lease",le="+Inf",service="observe-test"} 1"#,
        r#"observe_test_wait_seconds_count{kind="lease",service="observe-test"} 1"#,
        r#"observe_test_wait_seconds_sum{kind="lease",service="observe-test"} 1.5"#,
        "# HELP observe_test_inflight Declared.",
        "# TYPE observe_test_inflight gauge",
        r#"observe_test_inflight{operation="lease.renew",outcome="ok"} 2"#,
    ]
    .join("\n")
        + "\n";
    assert_eq!(
        (refused, registry.text()),
        (
            vec![
                ("undeclared name", true),
                ("another type", true),
                ("other label name", true),
                ("a missing label", true),
                ("a repeated label in place of a declared one", true),
            ],
            want
        )
    );
}

#[test]
fn a_measure_of_the_oldest_wait_gives_each_series_the_age_of_its_oldest_open_wait_when_it_is_read()
{
    run(TestClock::Paused, async {
        let (telemetry, _) = recording(options(
            "observe-test",
            OBSERVE_TEST_TABLE,
            UndeclaredPolicy::Panic,
        ));
        let registry = telemetry.registry();
        let oldest = registry.oldest_wait("observe_test_oldest_wait_seconds", "Oldest.", &["kind"]);
        oldest.show(&["lease"]);
        let read = || {
            registry
                .samples()
                .into_iter()
                .map(|sample| (sample.labels[0].1.clone(), sample.value))
                .collect::<Vec<_>>()
        };
        let of =
            |lease: f64, renew: f64| vec![("lease".to_owned(), lease), ("renew".to_owned(), renew)];
        let with_no_wait = read();

        let first = oldest.begin(&["lease"]);
        tokio::time::sleep(Duration::from_secs(4)).await;
        let second = oldest.begin(&["lease"]);
        let other = oldest.begin(&["renew"]);
        let refused = oldest.begin(&["sweep"]);
        tokio::time::sleep(Duration::from_secs(3)).await;
        let with_two_waits = read();
        tokio::time::sleep(Duration::from_secs(2)).await;
        let read_again = read();
        drop(first);
        let after_the_oldest_ended = read();
        drop(refused);
        drop(second);
        tokio::time::sleep(Duration::from_secs(1)).await;
        let after_every_wait_of_the_series_ended = read();
        drop(other);

        assert_eq!(
            (
                with_no_wait,
                with_two_waits,
                read_again,
                after_the_oldest_ended,
                after_every_wait_of_the_series_ended,
                read(),
            ),
            (
                vec![("lease".to_owned(), 0.0)],
                of(7.0, 3.0),
                of(9.0, 5.0),
                of(5.0, 5.0),
                of(0.0, 6.0),
                of(0.0, 0.0),
            )
        );
    });
}

#[test]
fn each_scrape_reads_the_resident_memory_of_the_process() {
    let (telemetry, _lines) = recording(options(
        "observe-test",
        OBSERVE_TEST_TABLE,
        UndeclaredPolicy::Panic,
    ));
    let resident: Vec<f64> = telemetry
        .metrics()
        .samples()
        .into_iter()
        .filter(|sample| sample.name == "process_rss_bytes")
        .map(|sample| sample.value)
        .collect();
    assert!(
        resident.len() == 1 && resident[0] > 1_048_576.0,
        "{resident:?}"
    );
}
