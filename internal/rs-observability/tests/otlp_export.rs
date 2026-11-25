#![cfg(test)]

mod support;

use support::{BUDGET, FAILURE_TABLE, config_from, next_span, options, recording, start_receiver};
use tetral_observability::{Traceparent, UndeclaredPolicy, observe, observe_continuing};
use tetral_runtime_testkit::{TestClock, run};

#[test]
fn the_endpoint_variable_exports_an_ended_span_to_the_otlp_receiver() {
    run(TestClock::Real, async {
        let mut receiver = start_receiver();
        let endpoint = format!("http://{}", receiver.address);
        let mut options = options("failure-test", FAILURE_TABLE, UndeclaredPolicy::Panic);
        options.config = config_from(&[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint.as_str()),
            ("TETRAL_TRACE_SAMPLE_RATIO", "1"),
        ]);
        let (telemetry, _lines) = recording(options);
        let trace_id = {
            let _installed = telemetry.install_scoped();
            let observation = observe("lease.renew", &[]);
            let trace_id = observation.traceparent().map(|parent| parent.trace_id());
            observation.end(None);
            trace_id
        };
        telemetry.shutdown(BUDGET);
        let received = next_span(&mut receiver).await.map(|span| span.trace_id);
        let _ = receiver.stop.send(());
        assert_eq!((received.is_some(), received), (true, trace_id));
    });
}

#[test]
fn a_sample_ratio_of_zero_exports_only_the_span_with_a_sampled_parent() {
    run(TestClock::Real, async {
        let mut receiver = start_receiver();
        let endpoint = format!("http://{}", receiver.address);
        let mut options = options("failure-test", FAILURE_TABLE, UndeclaredPolicy::Panic);
        options.config = config_from(&[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint.as_str()),
            ("TETRAL_TRACE_SAMPLE_RATIO", "0"),
        ]);
        let (telemetry, _lines) = recording(options);
        let parent = Traceparent::parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01");
        {
            let _installed = telemetry.install_scoped();
            observe("lease.renew", &[]).end(None);
            observe_continuing("lease.renew", &[], parent).end(None);
        }
        telemetry.shutdown(BUDGET);
        let first = next_span(&mut receiver).await.map(|span| span.trace_id);
        let more = receiver.spans.try_recv().ok().map(|span| span.trace_id);
        let _ = receiver.stop.send(());
        assert_eq!(
            (first, more),
            (parent.map(|parent| parent.trace_id()), None)
        );
    });
}
