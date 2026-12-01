use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use serde_json::{Value, json};
use tetral_observability::{Cause, Metrics};
use tetral_runtime_core::answers::{ProxyReadiness, SdsState, TokenReviewAnswer};
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ports::TokenPort;
use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_service_client::AgentRuntimeServiceClient;
use tetral_runtime_kernel::{
    CommandFailure, Instant, ProcessPhase, Scope, TaskFailure, now, sleep,
};
use tetral_runtime_ports::token::KubernetesTokenPort;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_protocol::tetral::bridge::v1 as bridge;
use tetral_runtime_server::agent_runtime::{PodLevel, PodPorts, StartFailure, start_pod};
use tetral_runtime_server::config::{
    ConfigError, ConfigProblem, RuntimeConfig, bridge_method_policies,
};
use tetral_runtime_server::http_server::RuntimeHttp;
use tetral_runtime_server::lifecycle::LifecycleFailure;
use tetral_runtime_server::placement::Placement;
use tetral_runtime_server::state::{Readiness, RuntimeState};
use tetral_runtime_testkit::fake_bridge::{
    FakeBridge, FakeBridgeCalls, HeldCall, fake_bridge, panic_site,
};
use tetral_runtime_testkit::fake_proxy::FakeRoutingProxy;
use tetral_runtime_testkit::fake_tokens::FixedTokens;
use tetral_runtime_testkit::runtime_harness::{
    Recorded, process_start, recorded_telemetry, runtime_harness_config, shaped,
};
use tetral_runtime_testkit::{TestClock, run};
use tokio::sync::oneshot;
use tonic::Code;
use tonic::metadata::MetadataValue;

type FakeLevel<T> = PodLevel<FakeBridgeCalls, T, FakeRoutingProxy>;
type Started = tetral_runtime_kernel::Task<Result<(), CommandFailure>>;
type Sample = (String, Vec<(String, String)>, f64);
type MaterialStart = (
    Option<&'static str>,
    Option<ProcessPhase>,
    Vec<(Value, Value, Value)>,
    Vec<Value>,
);

mod command_pod;

const LOCAL: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
const REGISTER: &str = "RegisterRuntimeProcess";
const REPORT: &str = "ReportRuntimeProcess";

struct Pod {
    root: Scope,
    started: Started,
    bridge: FakeBridge,
    state: oneshot::Receiver<(RuntimeState, Metrics)>,
}

fn start(
    recorded: &Recorded,
    config: Result<RuntimeConfig, ConfigError>,
    proxy: FakeRoutingProxy,
) -> Pod {
    start_on(recorded, config, proxy, LOCAL)
}

fn start_on(
    recorded: &Recorded,
    config: Result<RuntimeConfig, ConfigError>,
    proxy: FakeRoutingProxy,
    grpc_listen: SocketAddr,
) -> Pod {
    start_with(
        recorded,
        config,
        proxy,
        grpc_listen,
        FixedTokens::outbound_only(),
    )
}

fn start_with<T: TokenPort>(
    recorded: &Recorded,
    config: Result<RuntimeConfig, ConfigError>,
    proxy: FakeRoutingProxy,
    grpc_listen: SocketAddr,
    tokens: T,
) -> Pod {
    let (calls, bridge) = fake_bridge(bridge_method_policies());
    let (state_sender, state) = oneshot::channel();
    let level =
        move |config: RuntimeConfig, metrics: &Metrics| -> Result<FakeLevel<T>, StartFailure> {
            let mut level = PodLevel::new(
                config,
                PodPorts {
                    calls,
                    tokens,
                    proxy,
                },
                metrics,
            );
            level.grpc_listen = grpc_listen;
            level.http_listen = LOCAL;
            level.cgroup = std::env::temp_dir().join("tetral-pod-start-no-cgroup");
            let _ = state_sender.send((level.state(), metrics.clone()));
            Ok(level)
        };
    let root = Scope::root();
    let started = root.spawn(start_pod(
        root.child(),
        process_start(&recorded.telemetry),
        config,
        level,
    ));
    Pod {
        root,
        started,
        bridge,
        state,
    }
}

fn ms(from: Instant, at: Instant) -> u128 {
    at.saturating_duration_since(from).as_millis()
}

fn failed(
    phase: ProcessPhase,
    failure: &dyn std::error::Error,
) -> Result<Result<(), CommandFailure>, TaskFailure> {
    Ok(Err(CommandFailure {
        phase,
        cause: Cause::of(failure),
    }))
}

async fn registration_attempts(
    bridge: &mut FakeBridge,
    started: Started,
    code: GrpcCode,
) -> (Vec<u128>, Result<Result<(), CommandFailure>, TaskFailure>) {
    let mut first = None;
    let mut times = Vec::new();
    let mut end = std::pin::pin!(started.join());
    loop {
        tokio::select! {
            biased;
            ended = &mut end => return (times, ended),
            call = bridge.next() => {
                let from = *first.get_or_insert(call.at);
                times.push(ms(from, call.at));
                assert_eq!(call.method, REGISTER, "the start sends only the registration");
                let _ = call.fail(code);
            }
        }
    }
}

#[test]
fn a_registration_answered_unavailable_is_sent_every_100_ms_until_4900_ms_and_one_answered_permission_denied_once_each_ending_the_start_with_its_code()
 {
    let mut got = Vec::new();
    for code in [GrpcCode::Unavailable, GrpcCode::PermissionDenied] {
        let recorded = recorded_telemetry();
        let _installed = recorded.telemetry.install_scoped();
        let (times, end) = run(TestClock::Paused, async {
            let mut pod = start(
                &recorded,
                Ok(runtime_harness_config(&[])),
                FakeRoutingProxy::ready(),
            );
            let ended = registration_attempts(&mut pod.bridge, pod.started, code).await;
            pod.root.close().await;
            ended
        });
        got.push((times, end, cause_classes(&recorded)));
    }
    assert_eq!(
        got,
        vec![
            (
                (0..50).map(|step| step * 100).collect::<Vec<u128>>(),
                failed(
                    ProcessPhase::Dependency,
                    &RuntimeFailure::BridgeCall(GrpcCode::Unavailable)
                ),
                vec![json!("unavailable")],
            ),
            (
                vec![0],
                failed(
                    ProcessPhase::Dependency,
                    &RuntimeFailure::BridgeCall(GrpcCode::PermissionDenied)
                ),
                vec![json!("permission_denied")],
            ),
        ]
    );
}

#[test]
fn a_held_registration_attempt_ends_the_start_at_the_one_deadline_of_the_operation() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut pod = start(
            &recorded,
            Ok(runtime_harness_config(&[])),
            FakeRoutingProxy::ready(),
        );
        let mut first = None;
        let mut held = None;
        while held.is_none() {
            let call = pod.bridge.next().await;
            let from = *first.get_or_insert(call.at);
            if ms(from, call.at) == 4_900 {
                held = Some(call);
            } else {
                let _ = call.fail(GrpcCode::Unavailable);
            }
        }
        let held = held.expect("the attempt at 4,900 ms is held");
        let end = pod.started.join().await;
        let first = first.expect("the first attempt is seen");
        let got = (
            ms(first, held.at),
            ms(first, now()),
            ms(held.at, now()),
            end,
            pod.bridge.try_next().is_none(),
        );
        drop(held);
        pod.root.close().await;
        assert_eq!(
            got,
            (
                4_900,
                5_000,
                100,
                failed(
                    ProcessPhase::Dependency,
                    &RuntimeFailure::BridgeCall(GrpcCode::DeadlineExceeded)
                ),
                true,
            )
        );
    });
}

#[test]
fn a_routing_proxy_that_never_reports_ready_ends_the_start_at_30000_ms_with_no_registration() {
    let mut got = Vec::new();
    for (profile, port, proxy) in [
        (
            "standard-routed",
            "19090",
            FakeRoutingProxy::answering(Ok(ProxyReadiness::NotReady), SdsState::BothUpdated),
        ),
        (
            "hardened",
            "9090",
            FakeRoutingProxy::answering(Ok(ProxyReadiness::Ready), SdsState::NotUpdated),
        ),
    ] {
        let recorded = recorded_telemetry();
        let _installed = recorded.telemetry.install_scoped();
        run(TestClock::Paused, async {
            let began = now();
            let config = runtime_harness_config(&[
                ("TETRAL_TRANSPORT_PROFILE", profile),
                ("TETRAL_RUNTIME_POD_GRPC_PORT", port),
            ]);
            let mut pod = start(&recorded, Ok(config), proxy);
            let end = pod.started.join().await;
            let elapsed = ms(began, now());
            let registered = pod.bridge.try_next().map(|call| call.method);
            pod.root.close().await;
            got.push((profile, elapsed, end, registered, start_records(&recorded)));
        });
    }
    let failure = LifecycleFailure::RoutingProxyNotReady(None);
    let records = vec![
        phase("cold_start.phase_started", "config"),
        phase("cold_start.phase_completed", "config"),
        phase("cold_start.phase_started", "dependencies"),
        workload_started(),
        cold_start_completed("startup_error"),
        json!({
            "event": "startup_failed",
            "operation": "startup",
            "component": "agent-runtime",
            "event.kind": "startup_failed",
            "kind": "startup_error",
            "message": "runtime startup failed",
            "startup.cause_category": "dependency_readiness",
            "startup.cause_class": "routing_proxy_not_ready",
            "error.class": "startup_error",
            "error.code": "startup_error",
            "error.message_safe": "runtime startup failed",
            "error.message": "the routing proxy did not become ready before its deadline",
        }),
    ];
    assert_eq!(
        got,
        vec![
            (
                "standard-routed",
                30_000,
                failed(ProcessPhase::Dependency, &failure),
                None,
                records.clone()
            ),
            (
                "hardened",
                30_000,
                failed(ProcessPhase::Dependency, &failure),
                None,
                records
            ),
        ]
    );
}

#[test]
fn each_routing_proxy_read_has_its_own_limit_so_two_600_ms_reads_register_at_1200_ms_and_a_read_over_1000_ms_fails_its_round()
 {
    let mut got = Vec::new();
    for (profile, port, readiness_ms, sds_ms) in [
        ("hardened", "9090", 600, 600),
        ("standard-routed", "19090", 600, 0),
        ("hardened", "9090", 1_100, 0),
        ("hardened", "9090", 600, 1_100),
    ] {
        let recorded = recorded_telemetry();
        let _installed = recorded.telemetry.install_scoped();
        run(TestClock::Paused, async {
            let began = now();
            let config = runtime_harness_config(&[
                ("TETRAL_TRANSPORT_PROFILE", profile),
                ("TETRAL_RUNTIME_POD_GRPC_PORT", port),
            ]);
            let mut pod = start(
                &recorded,
                Ok(config),
                FakeRoutingProxy::ready_after(
                    Duration::from_millis(readiness_ms),
                    Duration::from_millis(sds_ms),
                ),
            );
            let seen = tokio::select! {
                biased;
                Some(call) = pod.bridge.next_while_open() => (call.method, ms(began, now()), None),
                end = pod.started.join() => ("", ms(began, now()), Some(end)),
            };
            pod.root.close().await;
            got.push((profile, readiness_ms, sds_ms, seen));
        });
    }
    let not_ready = Some(failed(
        ProcessPhase::Dependency,
        &LifecycleFailure::RoutingProxyNotReady(None),
    ));
    assert_eq!(
        got,
        vec![
            (
                "hardened",
                600,
                600,
                ("RegisterRuntimeProcess", 1_200, None)
            ),
            (
                "standard-routed",
                600,
                0,
                ("RegisterRuntimeProcess", 600, None)
            ),
            ("hardened", 1_100, 0, ("", 30_000, not_ready.clone())),
            ("hardened", 600, 1_100, ("", 30_000, not_ready)),
        ]
    );
}

#[test]
fn a_configuration_error_writes_startup_failed_and_fails_the_cold_start_before_the_command_fails() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let error = ConfigError {
            key: "TETRAL_RUNTIME_POD_NAME".to_owned(),
            problem: ConfigProblem::Missing,
        };
        let pod = start(&recorded, Err(error.clone()), FakeRoutingProxy::ready());
        let end = pod.started.join().await;
        pod.root.close().await;
        assert_eq!(
            (end, start_records(&recorded)),
            (
                failed(ProcessPhase::Configuration, &error),
                vec![
                    phase("cold_start.phase_started", "config"),
                    json!({
                        "event": "startup_failed",
                        "operation": "startup",
                        "component": "agent-runtime",
                        "event.kind": "startup_failed",
                        "kind": "config_error",
                        "message": "TETRAL_RUNTIME_POD_NAME is required",
                        "startup.cause_category": "configuration",
                        "startup.config_problem": "TETRAL_RUNTIME_POD_NAME is required",
                        "error.class": "config_error",
                        "error.code": "config_error",
                        "error.message_safe": "configuration invalid",
                        "error.message": "TETRAL_RUNTIME_POD_NAME is required",
                    }),
                    cold_start_completed("config_error"),
                ],
            )
        );
    });
}

fn phase(event: &str, phase: &str) -> Value {
    let mut record = json!({
        "event": event,
        "operation": "cold_start",
        "cold_start.kind": "service_pod",
        "cold_start.phase": phase,
    });
    if event == "cold_start.phase_completed" {
        record[format!("{phase}_ms")] = json!(true);
    }
    record
}

fn cold_start_completed(outcome: &str) -> Value {
    json!({
        "event": "cold_start.completed",
        "operation": "cold_start",
        "cold_start.kind": "service_pod",
        "cold_start.start_kind": "new",
        "outcome": outcome,
        "config_ms": true,
        "dependencies_ms": true,
        "ready_ms": true,
    })
}

fn workload_started() -> Value {
    json!({
        "event": "workload.started",
        "operation": "workload.lifecycle",
        "component": "workload",
        "event.kind": "started",
        "listener.transport": "tcp",
        "readiness.state": "ready",
    })
}

fn start_records(recorded: &Recorded) -> Vec<Value> {
    recorded.telemetry.flush_records(Duration::from_secs(5));
    recorded
        .lines
        .records()
        .into_iter()
        .filter(|record| {
            record["msg"].as_str().is_some_and(|event| {
                event.starts_with("runtime_process")
                    || event.starts_with("cold_start")
                    || event == "workload.started"
                    || event == "startup_failed"
            })
        })
        .map(shaped)
        .collect()
}

fn cause_classes(recorded: &Recorded) -> Vec<Value> {
    start_records(recorded)
        .into_iter()
        .filter(|record| record["event"] == "startup_failed")
        .map(|record| record["startup.cause_class"].clone())
        .collect()
}

fn committed_registration(call: HeldCall) {
    let request: bridge::RegisterRuntimeProcessRequest = call.request();
    let _ = call.answer(&bridge::RegisterRuntimeProcessResponse {
        runtime_process_id: request.runtime_process_id,
        registration_order: 1,
        registration_receipt: "receipt-1".to_owned(),
    });
}

fn report_answer(call: HeldCall) {
    let request: bridge::ReportRuntimeProcessRequest = call.request();
    let _ = call.answer(&bridge::ReportRuntimeProcessResponse {
        runtime_process_id: request.runtime_process_id,
        phase: request.phase,
        current: true,
    });
}

fn start_failure(
    end: Result<Result<(), CommandFailure>, TaskFailure>,
    recorded: &Recorded,
) -> (Option<ProcessPhase>, Vec<(Value, Value, Value)>) {
    let phase = match end {
        Ok(Err(failure)) => Some(failure.phase),
        _ => None,
    };
    let records = start_records(recorded)
        .into_iter()
        .filter(|record| record["event"] == "startup_failed")
        .map(|record| {
            (
                record["error.code"].clone(),
                record["startup.cause_category"].clone(),
                record["startup.cause_class"].clone(),
            )
        })
        .collect();
    (phase, records)
}

#[test]
fn a_grpc_address_in_use_ends_the_start_in_the_listener_phase_with_the_listener_code() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let taken = tokio::net::TcpListener::bind(LOCAL)
            .await
            .expect("the test binds a port of its own");
        let address = taken.local_addr().expect("the bound port has an address");
        let pod = start_on(
            &recorded,
            Ok(runtime_harness_config(&[])),
            FakeRoutingProxy::ready(),
            address,
        );
        let end = pod.started.join().await;
        pod.root.close().await;
        drop(taken);
        assert_eq!(
            start_failure(end, &recorded),
            (
                Some(ProcessPhase::Listener),
                vec![(json!("startup_error"), json!("listener"), json!("listener"))]
            )
        );
    });
}

#[test]
fn a_first_report_that_bridge_rejects_as_stale_ends_the_start_with_the_code_of_that_status() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut pod = start(
            &recorded,
            Ok(runtime_harness_config(&[])),
            FakeRoutingProxy::ready(),
        );
        committed_registration(pod.bridge.next().await);
        let report = pod.bridge.next().await;
        assert_eq!(report.method, REPORT);
        let _ = report.fail(GrpcCode::FailedPrecondition);
        let end = pod.started.join().await;
        pod.root.close().await;
        assert_eq!(
            start_failure(end, &recorded),
            (
                Some(ProcessPhase::Dependency),
                vec![(
                    json!("startup_error"),
                    json!("dependency_readiness"),
                    json!("failed_precondition")
                )]
            )
        );
    });
}

async fn ready(http: &RuntimeHttp) -> u16 {
    http.route("/ready").await.status().as_u16()
}

#[test]
fn reports_keep_the_pod_ready_a_10000_ms_gap_takes_it_out_and_a_stale_answer_ends_the_process() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut pod = start(
            &recorded,
            Ok(runtime_harness_config(&[])),
            FakeRoutingProxy::ready(),
        );
        let (state, metrics) = (&mut pod.state)
            .await
            .expect("the level hands out the pod's state");
        let http = RuntimeHttp::new(
            state,
            Placement::new(
                std::env::temp_dir().join("tetral-pod-start-no-cgroup"),
                metrics,
            ),
        );
        let register = pod.bridge.next().await;
        assert_eq!(register.method, REGISTER);
        let process = register
            .request::<bridge::RegisterRuntimeProcessRequest>()
            .runtime_process_id;
        committed_registration(register);
        let first = pod.bridge.next().await;
        let accepting_at = first.at;
        let mut reports = vec![(0, first.remaining.map(|deadline| ms(first.at, deadline)))];
        let mut ready_seen = vec![("before the first report commits", ready(&http).await)];
        report_answer(first);
        sleep(Duration::from_millis(1)).await;
        ready_seen.push(("after the first report commits", ready(&http).await));
        let mut held = Vec::new();
        loop {
            let call = pod.bridge.next().await;
            assert_eq!(call.method, REPORT);
            let at = ms(accepting_at, call.at);
            reports.push((at, call.remaining.map(|deadline| ms(call.at, deadline))));
            match at {
                2_000 | 4_000 | 6_000 => report_answer(call),
                8_000..=16_000 => {
                    held.push(call);
                    if at == 16_000 {
                        sleep(Duration::from_millis(1)).await;
                        ready_seen.push(("10000 ms after the last commit", ready(&http).await));
                    }
                }
                18_000 => {
                    held.clear();
                    report_answer(call);
                    sleep(Duration::from_millis(1)).await;
                    ready_seen.push(("after the next commit", ready(&http).await));
                }
                _ => {
                    let _ = call.fail(GrpcCode::FailedPrecondition);
                    break;
                }
            }
        }
        let end = pod.started.join().await;
        let after_end = pod.bridge.try_next().map(|call| call.method);
        pod.root.close().await;
        let lifecycle = start_records(&recorded);
        let samples: Vec<Sample> = recorded
            .telemetry
            .metrics()
            .samples()
            .into_iter()
            .filter(|sample| {
                sample.family == "cold_start_seconds" && sample.name.ends_with("_count")
            })
            .map(|sample| (sample.name, sample.labels, sample.value))
            .collect();
        let lifecycle_record = |event: &str, extra: Value| {
            let mut record = json!({
                "event": event,
                "operation": event,
                "component": "runtime-lifecycle",
                "runtime.process.id": process.as_str(),
            });
            if let (Some(record), Some(extra)) = (record.as_object_mut(), extra.as_object()) {
                record.extend(extra.clone());
            }
            record
        };
        let engine_sample = |scope: &str| {
            (
                "cold_start_seconds_count".to_owned(),
                vec![
                    ("service".to_owned(), "agent-runtime".to_owned()),
                    ("kind".to_owned(), "service_pod".to_owned()),
                    ("scope".to_owned(), scope.to_owned()),
                ],
                1.0,
            )
        };
        assert_eq!(
            (lifecycle, samples),
            (
                vec![
                    phase("cold_start.phase_started", "config"),
                    phase("cold_start.phase_completed", "config"),
                    phase("cold_start.phase_started", "dependencies"),
                    workload_started(),
                    phase("cold_start.phase_completed", "dependencies"),
                    phase("cold_start.phase_started", "ready"),
                    lifecycle_record(
                        "runtime_process_accepting",
                        json!({"runtime.process.phase": "accepting"})
                    ),
                    phase("cold_start.phase_completed", "ready"),
                    cold_start_completed("ok"),
                    json!({
                        "event": "runtime_process_report_failed",
                        "operation": "runtime_process.report",
                        "component": "agent-runtime",
                        "event.kind": "runtime_process_report_failed",
                        "failed.count": 1,
                        "message": "runtime process report failed",
                        "error.class": "dependency_error",
                        "error.code": "runtime_process_report_failed",
                        "error.message_safe": "runtime process report failed",
                        "error.message": "a Bridge call ended with the gRPC status DeadlineExceeded",
                    }),
                    lifecycle_record(
                        "runtime_process_freshness_expired",
                        json!({"runtime.process.freshness_ms": 10_000})
                    ),
                    lifecycle_record(
                        "runtime_process_report_recovered",
                        json!({"event.kind": "runtime_process_report_recovered", "failed.count": 5}),
                    ),
                ],
                vec![engine_sample("engine"), engine_sample("total")],
            )
        );
        let every_2000: Vec<(u128, Option<u128>)> =
            (0..=10).map(|step| (step * 2_000, Some(1_000))).collect();
        assert_eq!(
            (reports, ready_seen, end, after_end),
            (
                every_2000,
                vec![
                    ("before the first report commits", 503),
                    ("after the first report commits", 200),
                    ("10000 ms after the last commit", 503),
                    ("after the next commit", 200),
                ],
                failed(ProcessPhase::Wait, &LifecycleFailure::Stale),
                None,
            )
        );
    });
}

async fn next_call(bridge: &mut FakeBridge) -> HeldCall {
    tokio::time::timeout(Duration::from_secs(5), bridge.next())
        .await
        .expect("the pod sends its next call")
}

#[test]
fn a_report_answered_unavailable_is_sent_again_100_ms_later_with_the_same_request_and_another_failure_ends_it_at_once()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut pod = start(
            &recorded,
            Ok(runtime_harness_config(&[])),
            FakeRoutingProxy::ready(),
        );
        let (state, metrics) = (&mut pod.state)
            .await
            .expect("the level hands out the pod's state");
        let http = RuntimeHttp::new(
            state,
            Placement::new(
                std::env::temp_dir().join("tetral-pod-start-no-cgroup"),
                metrics,
            ),
        );
        committed_registration(next_call(&mut pod.bridge).await);
        let first = next_call(&mut pod.bridge).await;
        let accepting_at = first.at;
        let mut calls = Vec::new();
        let mut ready_seen = Vec::new();
        let mut call = first;
        loop {
            assert_eq!(call.method, REPORT);
            let at = ms(accepting_at, call.at);
            calls.push((
                at,
                call.remaining.map(|deadline| ms(accepting_at, deadline)),
                call.request::<bridge::ReportRuntimeProcessRequest>(),
            ));
            match at {
                0 | 2_100 => {
                    let _ = call.fail(GrpcCode::Unavailable);
                    sleep(Duration::from_millis(50)).await;
                    ready_seen.push((at + 50, ready(&http).await));
                }
                100 | 2_200 => {
                    report_answer(call);
                    sleep(Duration::from_millis(1)).await;
                    ready_seen.push((at + 1, ready(&http).await));
                }
                4_100 => {
                    let _ = call.fail(GrpcCode::PermissionDenied);
                }
                _ => {
                    let _ = call.fail(GrpcCode::FailedPrecondition);
                    break;
                }
            }
            call = next_call(&mut pod.bridge).await;
        }
        let end = pod.started.join().await;
        pod.root.close().await;
        let requests: Vec<_> = calls
            .iter()
            .map(|(_, _, request)| request.clone())
            .collect();
        let times: Vec<_> = calls
            .iter()
            .map(|(at, deadline, _)| (*at, *deadline))
            .collect();
        assert_eq!(
            (times, ready_seen, end),
            (
                vec![
                    (0, Some(1_000)),
                    (100, Some(1_000)),
                    (2_100, Some(3_100)),
                    (2_200, Some(3_100)),
                    (4_100, Some(5_100)),
                    (6_100, Some(7_100)),
                ],
                vec![(50, 503), (101, 200), (2_150, 200), (2_201, 200)],
                failed(ProcessPhase::Wait, &LifecycleFailure::Stale),
            )
        );
        assert!(
            requests.windows(2).all(|pair| pair[0] == pair[1]),
            "every attempt sends the same request: {requests:?}"
        );
    });
}

const JOB_RUNNER: &str = "system:serviceaccount:tetral-system:job-runner";

async fn cleanup_call(address: SocketAddr, token: Option<&str>) -> (Code, String) {
    let mut client = AgentRuntimeServiceClient::connect(format!("http://{address}"))
        .await
        .expect("the test client connects");
    let mut request = tonic::Request::new(agent_runtime::CleanupSessionRequest::default());
    if let Some(token) = token {
        let value: MetadataValue<_> = format!("Bearer {token}")
            .parse()
            .expect("a bearer value is ASCII");
        request.metadata_mut().append("authorization", value);
    }
    match client.cleanup_session(request).await {
        Ok(_) => (Code::Ok, String::new()),
        Err(status) => (status.code(), status.message().to_owned()),
    }
}

async fn accept_call(
    address: SocketAddr,
    request: agent_runtime::AcceptInputRequest,
) -> Result<&'static str, (Code, String)> {
    let mut client = AgentRuntimeServiceClient::connect(format!("http://{address}"))
        .await
        .expect("the test client connects");
    let mut request = tonic::Request::new(request);
    let value: MetadataValue<_> = "Bearer token".parse().expect("a bearer value is ASCII");
    request.metadata_mut().append("authorization", value);
    match client.accept_input(request).await {
        Ok(response) => Ok(match response.into_inner().outcome {
            Some(agent_runtime::accept_input_response::Outcome::Accepted(_)) => "accepted",
            Some(agent_runtime::accept_input_response::Outcome::Duplicate(_)) => "duplicate",
            Some(agent_runtime::accept_input_response::Outcome::Rejected(_)) | None => "rejected",
        }),
        Err(status) => Err((status.code(), status.message().to_owned())),
    }
}

fn delivery(
    config: &RuntimeConfig,
    process: &str,
    session: &str,
) -> agent_runtime::AcceptInputRequest {
    let mut request = command_pod::input_request(
        session,
        "sthr_1",
        "rin_1",
        &command_pod::messages_command(&["hello"]),
    );
    request.target_runtime_id = config.pod.uid.clone();
    request.runtime_process_id = process.to_owned();
    request
}

async fn next_command_call(bridge: &mut FakeBridge) -> HeldCall {
    loop {
        let call = next_call(bridge).await;
        if call.method != REPORT {
            return call;
        }
        report_answer(call);
    }
}

fn calls_beside_reports(bridge: &mut FakeBridge) -> Vec<&'static str> {
    let mut methods = Vec::new();
    while let Some(call) = bridge.try_next() {
        if call.method == REPORT {
            report_answer(call);
        } else {
            methods.push(call.method);
        }
    }
    methods
}

async fn delivered_with_its_load(
    pod: &mut Pod,
    address: SocketAddr,
    request: agent_runtime::AcceptInputRequest,
) -> (&'static str, Result<&'static str, (Code, String)>) {
    let call = pod.root.spawn(accept_call(address, request));
    let load = next_command_call(&mut pod.bridge).await;
    let method = load.method;
    let _ = load.answer(&command_pod::thread_load("sthr_1", "main"));
    let answer = call.join().await.expect("the delivery's task ends");
    (method, answer)
}

async fn readiness_becomes(state: &RuntimeState, readiness: Readiness) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while state.readiness() != readiness {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the pod's readiness changes");
}

fn free_address() -> SocketAddr {
    std::net::TcpListener::bind(LOCAL)
        .and_then(|listener| listener.local_addr())
        .expect("the test finds a free local port")
}

#[test]
fn an_authorized_call_is_refused_while_the_pod_is_not_fresh_and_reaches_the_handlers_after_a_committed_report()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let address = free_address();
        let config = runtime_harness_config(&[
            ("TETRAL_RUNTIME_REPORT_INTERVAL_MS", "1100"),
            ("TETRAL_RUNTIME_PROCESS_FRESHNESS_MS", "2000"),
        ]);
        let mut pod = start_with(
            &recorded,
            Ok(config.clone()),
            FakeRoutingProxy::ready(),
            address,
            FixedTokens::answering(Ok(TokenReviewAnswer::Authenticated {
                username: JOB_RUNNER.to_owned(),
                audiences: vec!["tetral-internal-grpc".to_owned()],
            })),
        );
        let (state, _metrics) = (&mut pod.state)
            .await
            .expect("the level hands out the pod's state");
        let registration = next_call(&mut pod.bridge).await;
        let process = registration
            .request::<bridge::RegisterRuntimeProcessRequest>()
            .runtime_process_id;
        committed_registration(registration);
        let first = next_call(&mut pod.bridge).await;
        assert_eq!(first.method, REPORT);
        let mut answers = vec![
            (
                "unauthorized before the first report commits",
                cleanup_call(address, None).await,
            ),
            (
                "before the first report commits",
                cleanup_call(address, Some("token")).await,
            ),
        ];
        let before_any_commit = accept_call(address, delivery(&config, &process, "sesn_1")).await;
        report_answer(first);
        readiness_becomes(&state, Readiness::Ready).await;
        answers.push((
            "after the first report commits",
            cleanup_call(address, Some("token")).await,
        ));
        readiness_becomes(&state, Readiness::NotReady).await;
        answers.push((
            "after the freshness passes without a commit",
            cleanup_call(address, Some("token")).await,
        ));
        let while_not_fresh = accept_call(address, delivery(&config, &process, "sesn_1")).await;
        let mut next = next_call(&mut pod.bridge).await;
        while let Some(later) = pod.bridge.try_next() {
            next = later;
        }
        report_answer(next);
        readiness_becomes(&state, Readiness::Ready).await;
        answers.push((
            "after the next commit",
            cleanup_call(address, Some("token")).await,
        ));
        let after_the_next_commit =
            delivered_with_its_load(&mut pod, address, delivery(&config, &process, "sesn_1")).await;
        pod.root.close().await;
        let not_ready = (Code::FailedPrecondition, "runtime not ready".to_owned());
        let invalid = (Code::InvalidArgument, "invalid internal request".to_owned());
        let first_records: Vec<(Value, Value)> = recorded
            .lines
            .records()
            .into_iter()
            .filter(|record| record["msg"] == "internal.grpc.request")
            .take(2)
            .map(|record| {
                (
                    record["grpc.code"].clone(),
                    record["caller.service_account"].clone(),
                )
            })
            .collect();
        assert_eq!(
            (before_any_commit, while_not_fresh, after_the_next_commit),
            (
                Err((Code::FailedPrecondition, "runtime not ready".to_owned())),
                Err((Code::FailedPrecondition, "runtime not ready".to_owned())),
                ("LoadContext", Ok("accepted")),
            )
        );
        assert_eq!(
            (answers, first_records),
            (
                vec![
                    (
                        "unauthorized before the first report commits",
                        (Code::Unauthenticated, "unauthenticated".to_owned())
                    ),
                    ("before the first report commits", not_ready.clone()),
                    ("after the first report commits", invalid.clone()),
                    ("after the freshness passes without a commit", not_ready),
                    ("after the next commit", invalid),
                ],
                vec![
                    (json!("Unauthenticated"), json!("")),
                    (
                        json!("FailedPrecondition"),
                        json!("tetral-system/job-runner")
                    ),
                ],
            )
        );
    });
}

#[test]
fn a_registration_attempt_that_panics_writes_one_task_defect_and_the_next_attempt_follows_100_ms_later()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut pod = start(
            &recorded,
            Ok(runtime_harness_config(&[])),
            FakeRoutingProxy::ready(),
        );
        let first = next_call(&mut pod.bridge).await;
        let first_at = first.at;
        let _ = first.panic();
        let second = next_call(&mut pod.bridge).await;
        let registrations = (ms(first_at, second.at), second.method);
        committed_registration(second);
        let report = next_call(&mut pod.bridge).await;
        let report_method = report.method;
        report_answer(report);
        sleep(Duration::from_millis(1)).await;
        pod.root.close().await;
        let (file, line) = panic_site();
        let defects: Vec<Value> = recorded
            .lines
            .records()
            .into_iter()
            .filter(|record| record["msg"] == "task.defect")
            .map(shaped)
            .collect();
        assert_eq!(
            ((registrations.0, registrations.1, report_method), defects),
            (
                (100, REGISTER, REPORT),
                vec![json!({
                        "event": "task.defect",
                        "event.kind": "task.defect",
                "operation": "task",
                        "component": "runtime-lifecycle",
                        "error.class": "defect",
                        "error.code": "panic",
                        "error.message_safe": "internal defect",
                        "code.file.path": file,
                        "code.line.number": line,
                    })],
            )
        );
    });
}

struct MaterialFiles {
    directory: std::path::PathBuf,
}

impl MaterialFiles {
    fn holding(name: &str, reviewer: Option<&str>, certificate: &str) -> MaterialFiles {
        let directory = std::env::temp_dir().join(format!(
            "tetral-pod-start-material-{name}-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&directory).expect("the test creates its folder");
        std::fs::write(directory.join("outbound"), "outbound-token\n")
            .expect("the test writes the outbound token");
        if let Some(reviewer) = reviewer {
            std::fs::write(directory.join("reviewer"), reviewer)
                .expect("the test writes the reviewer token");
        }
        std::fs::write(directory.join("ca.crt"), certificate).expect("the test writes the CA file");
        MaterialFiles { directory }
    }

    fn tokens(&self) -> KubernetesTokenPort {
        KubernetesTokenPort::new(
            self.directory.join("outbound"),
            self.directory.join("reviewer"),
            self.directory.join("ca.crt"),
            "https://kubernetes.default.svc",
        )
        .expect("the test's API server address is an https URL")
    }
}

impl Drop for MaterialFiles {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

fn started_with_material(name: &str, reviewer: Option<&str>, certificate: &str) -> MaterialStart {
    let files = MaterialFiles::holding(name, reviewer, certificate);
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let mut pod = start_with(
            &recorded,
            Ok(runtime_harness_config(&[])),
            FakeRoutingProxy::ready(),
            LOCAL,
            files.tokens(),
        );
        let mut end = std::pin::pin!(pod.started.join());
        let outcome = tokio::select! {
            biased;
            ended = &mut end => (None, Some(ended)),
            Some(call) = pod.bridge.next_while_open() => (Some(call.method), None),
        };
        pod.root.close().await;
        let ended = outcome.1.map(|ended| {
            let messages = start_records(&recorded)
                .into_iter()
                .filter(|record| record["event"] == "startup_failed")
                .map(|record| record["error.message"].clone())
                .collect();
            (start_failure(ended, &recorded), messages)
        });
        let ((phase, records), messages) = ended.unwrap_or_default();
        (outcome.0, phase, records, messages)
    })
}

#[test]
fn the_start_reads_the_reviewer_token_and_the_ca_before_it_registers_and_ends_when_either_is_unusable()
 {
    let refused = |message: &str| {
        (
            None,
            Some(ProcessPhase::Dependency),
            vec![(
                json!("startup_error"),
                json!("dependency_readiness"),
                json!("token_review_unavailable"),
            )],
            vec![json!(message)],
        )
    };
    assert_eq!(
        vec![
            started_with_material("no-reviewer", None, "a certificate\n"),
            started_with_material("blank-reviewer", Some(" \n"), "a certificate\n"),
            started_with_material("empty-ca", Some("reviewer-token\n"), " \n"),
            started_with_material("usable", Some("reviewer-token\n"), "a certificate\n"),
        ],
        vec![
            refused("the reviewer token cannot be read"),
            refused("the reviewer token cannot be read"),
            refused("the API server's CA certificate cannot be read: the file is empty"),
            (Some(REGISTER), None, Vec::new(), Vec::new()),
        ]
    );
}

#[test]
fn a_pod_set_to_two_sessions_reads_its_capacity_as_two_and_refuses_a_delivery_for_a_third_before_any_load()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let address = free_address();
        let config = runtime_harness_config(&[("TETRAL_RUNTIME_MAX_LOCAL_SESSIONS", "2")]);
        let mut pod = start_with(
            &recorded,
            Ok(config.clone()),
            FakeRoutingProxy::ready(),
            address,
            FixedTokens::answering(Ok(TokenReviewAnswer::Authenticated {
                username: JOB_RUNNER.to_owned(),
                audiences: vec!["tetral-internal-grpc".to_owned()],
            })),
        );
        let (state, metrics) = (&mut pod.state)
            .await
            .expect("the level hands out the pod's state");
        let registration = next_call(&mut pod.bridge).await;
        let process = registration
            .request::<bridge::RegisterRuntimeProcessRequest>()
            .runtime_process_id;
        committed_registration(registration);
        report_answer(next_call(&mut pod.bridge).await);
        readiness_becomes(&state, Readiness::Ready).await;
        let held = (
            delivered_with_its_load(&mut pod, address, delivery(&config, &process, "sesn_1")).await,
            delivered_with_its_load(&mut pod, address, delivery(&config, &process, "sesn_2")).await,
        );
        let third = tokio::time::timeout(
            Duration::from_secs(5),
            accept_call(address, delivery(&config, &process, "sesn_3")),
        )
        .await;
        let loads = calls_beside_reports(&mut pod.bridge);
        let page = Placement::new(
            std::env::temp_dir().join("tetral-pod-start-no-cgroup"),
            metrics,
        )
        .placement_text()
        .await;
        let series: Vec<&str> = page
            .lines()
            .filter(|line| {
                line.starts_with("runtime_session_capacity ")
                    || line.starts_with("runtime_active_sessions ")
            })
            .collect();
        assert_eq!(
            (held, third, loads, series),
            (
                (
                    ("LoadContext", Ok("accepted")),
                    ("LoadContext", Ok("accepted"))
                ),
                Ok(Err((
                    Code::ResourceExhausted,
                    "local runtime capacity exceeded".to_owned()
                ))),
                vec![],
                vec!["runtime_session_capacity 2", "runtime_active_sessions 2"],
            )
        );
        pod.root.close().await;
    });
}
