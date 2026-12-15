use http_body_util::BodyExt;
use tetral_runtime_server::config::SessionCount;
use tetral_runtime_server::http_server::RuntimeHttp;
use tetral_runtime_server::state::{Readiness, runtime_state};
use tetral_runtime_testkit::runtime_harness::recorded_telemetry;
use tetral_runtime_testkit::{TestClock, run};

async fn answer(http: &RuntimeHttp, path: &str) -> (u16, String) {
    let response = http.route(path);
    let status = response.status().as_u16();
    let body = response
        .into_body()
        .collect()
        .await
        .map(|collected| String::from_utf8_lossy(&collected.to_bytes()).into_owned())
        .unwrap_or_default();
    (status, body)
}

fn gauge(page: &str, name: &str) -> Option<String> {
    page.lines()
        .find_map(|line| line.strip_prefix(&format!("{name} ")))
        .map(str::to_owned)
}

#[test]
fn the_http_server_answers_the_probes_and_the_metrics_before_and_after_the_runtime_is_ready() {
    run(TestClock::Paused, async {
        let recorded = recorded_telemetry();
        let metrics = recorded.telemetry.metrics();
        let (state, owner) = runtime_state(&metrics, SessionCount(256));
        let http = RuntimeHttp::new(state, metrics);
        let mut got = Vec::new();
        for readiness in [Readiness::NotReady, Readiness::Ready] {
            owner.set(readiness);
            let (metrics_status, page) = answer(&http, "/metrics").await;
            got.push((
                answer(&http, "/health").await,
                answer(&http, "/ready").await,
                metrics_status,
                gauge(&page, "runtime_ready"),
                gauge(&page, "runtime_session_capacity"),
                gauge(&page, "runtime_active_sessions"),
                answer(&http, "/metrics/placement").await,
            ));
        }
        let expected = |ready: bool| {
            (
                (200, r#"{"ok":true}"#.to_owned()),
                (
                    if ready { 200 } else { 503 },
                    format!(r#"{{"ready":{ready}}}"#),
                ),
                200,
                Some(if ready { "1" } else { "0" }.to_owned()),
                Some("256".to_owned()),
                Some("0".to_owned()),
                (404, "not found".to_owned()),
            )
        };
        assert_eq!(got, vec![expected(false), expected(true)]);
    });
}
