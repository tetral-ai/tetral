use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use serde_json::{Value, json};
use tetral_observability::{Cause, Metrics};
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ports::TokenPort;
use tetral_runtime_grpc::tetral::agent_runtime::v1::agent_runtime_service_client::AgentRuntimeServiceClient;
use tetral_runtime_kernel::{
    CommandFailure, Instant, Mark, ProcessPhase, Scope, TaskFailure, now, sleep,
};
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_runtime::v1 as agent_runtime;
use tetral_runtime_server::config::{
    ConfigError, ConfigProblem, RuntimeConfig, agent_controller_method_policies,
};
use tetral_runtime_server::http_server::RuntimeHttp;
use tetral_runtime_server::lifecycle::LifecycleFailure;
use tetral_runtime_server::server::{ServerLevel, ServerPorts, StartFailure, start_server};
use tetral_runtime_server::state::{Readiness, RuntimeState};
use tetral_runtime_testkit::fake_agent_controller::{
    FakeAgentController, FakeAgentControllerCalls, HeldCall, fake_agent_controller, panic_site,
};
use tetral_runtime_testkit::fake_gateway::{FakeGatewayStreams, fake_gateway};
use tetral_runtime_testkit::role_keys::shared_keys;
use tetral_runtime_testkit::runtime_harness::{
    FLUSH_BUDGET, Recorded, process_start, recorded_telemetry, runtime_harness_config, shaped,
};
use tetral_runtime_testkit::stored_thread::{TurnWrites, apart_from_turn_writes};
use tetral_runtime_testkit::{TestClock, run};
use tokio::sync::oneshot;
use tonic::Code;
use tonic::metadata::MetadataValue;

type FakeLevel<T> = ServerLevel<FakeAgentControllerCalls, T, FakeGatewayStreams>;
type Started = tetral_runtime_kernel::Task<Result<(), CommandFailure>>;
type Sample = (String, Vec<(String, String)>, f64);

mod runtime_commands;

const LOCAL: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
const REGISTER: &str = "RegisterRuntimeProcess";
const REPORT: &str = "ReportRuntimeProcess";

struct Running {
    root: Scope,
    started: Started,
    agent_controller: FakeAgentController,
    state: oneshot::Receiver<(RuntimeState, Metrics)>,
    termination: Mark,
}

fn start(recorded: &Recorded, config: Result<RuntimeConfig, ConfigError>) -> Running {
    start_on(recorded, config, LOCAL)
}

fn start_on(
    recorded: &Recorded,
    config: Result<RuntimeConfig, ConfigError>,
    grpc_listen: SocketAddr,
) -> Running {
    start_with(
        recorded,
        config,
        grpc_listen,
        shared_keys().runtime_tokens(),
    )
}

fn start_with<T: TokenPort>(
    recorded: &Recorded,
    config: Result<RuntimeConfig, ConfigError>,
    grpc_listen: SocketAddr,
    tokens: T,
) -> Running {
    let root = Scope::root();
    let (calls, agent_controller) = fake_agent_controller(agent_controller_method_policies());
    let (agent_controller, _taking_turn_writes) = apart_from_turn_writes(
        &root.spawner(),
        agent_controller,
        TurnWrites::HeldUnanswered,
    );
    let (state_sender, state) = oneshot::channel();
    let level = move |_: &tetral_runtime_kernel::Spawner,
                      config: RuntimeConfig,
                      metrics: &Metrics|
          -> Result<FakeLevel<T>, StartFailure> {
        let ports = ServerPorts {
            calls,
            tokens,
            gateway: fake_gateway().0,
            scripts: tetral_runtime_ports::script_host::ScriptHost::absent(),
            connector: tetral_runtime_ports::mcp_connector::McpConnector::absent(),
        };
        let mut level = ServerLevel::new(config, ports, metrics);
        level.grpc_listen = grpc_listen;
        level.http_listen = LOCAL;
        let _ = state_sender.send((level.state(), metrics.clone()));
        Ok(level)
    };
    let start = process_start(&recorded.telemetry);
    let termination = start.termination.clone();
    let started = root.spawn(start_server(root.child(), start, config, level));
    Running {
        root,
        started,
        agent_controller,
        state,
        termination,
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
    agent_controller: &mut FakeAgentController,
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
            call = agent_controller.next() => {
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
            let mut runtime = start(&recorded, Ok(runtime_harness_config(&[])));
            let ended =
                registration_attempts(&mut runtime.agent_controller, runtime.started, code).await;
            runtime.root.close().await;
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
                    &RuntimeFailure::AgentControllerCall(GrpcCode::Unavailable)
                ),
                vec![json!("unavailable")],
            ),
            (
                vec![0],
                failed(
                    ProcessPhase::Dependency,
                    &RuntimeFailure::AgentControllerCall(GrpcCode::PermissionDenied)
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
        let mut runtime = start(&recorded, Ok(runtime_harness_config(&[])));
        let mut first = None;
        let mut held = None;
        while held.is_none() {
            let call = runtime.agent_controller.next().await;
            let from = *first.get_or_insert(call.at);
            if ms(from, call.at) == 4_900 {
                held = Some(call);
            } else {
                let _ = call.fail(GrpcCode::Unavailable);
            }
        }
        let held = held.expect("the attempt at 4,900 ms is held");
        let end = runtime.started.join().await;
        let first = first.expect("the first attempt is seen");
        let got = (
            ms(first, held.at),
            ms(first, now()),
            ms(held.at, now()),
            end,
            runtime.agent_controller.try_next().is_none(),
        );
        drop(held);
        runtime.root.close().await;
        assert_eq!(
            got,
            (
                4_900,
                5_000,
                100,
                failed(
                    ProcessPhase::Dependency,
                    &RuntimeFailure::AgentControllerCall(GrpcCode::DeadlineExceeded)
                ),
                true,
            )
        );
    });
}

#[test]
fn a_configuration_error_writes_startup_failed_and_fails_the_cold_start_before_the_command_fails() {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let error = ConfigError {
            key: "TETRAL_RUNTIME_ID".to_owned(),
            problem: ConfigProblem::Missing,
        };
        let runtime = start(&recorded, Err(error.clone()));
        let end = runtime.started.join().await;
        runtime.root.close().await;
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
                        "message": "TETRAL_RUNTIME_ID is required",
                        "startup.cause_category": "configuration",
                        "startup.config_problem": "TETRAL_RUNTIME_ID is required",
                        "error.class": "config_error",
                        "error.code": "config_error",
                        "error.message_safe": "configuration invalid",
                        "error.message": "TETRAL_RUNTIME_ID is required",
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
        "cold_start.kind": "service",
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
        "cold_start.kind": "service",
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
    let request: agent_controller::RegisterRuntimeProcessRequest = call.request();
    let _ = call.answer(&agent_controller::RegisterRuntimeProcessResponse {
        runtime_process_id: request.runtime_process_id,
        registration_order: 1,
        registration_receipt: "receipt-1".to_owned(),
    });
}

fn report_answer(call: HeldCall) {
    let request: agent_controller::ReportRuntimeProcessRequest = call.request();
    let _ = call.answer(&agent_controller::ReportRuntimeProcessResponse {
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
        let runtime = start_on(&recorded, Ok(runtime_harness_config(&[])), address);
        let end = runtime.started.join().await;
        runtime.root.close().await;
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
fn a_first_report_that_agent_controller_rejects_as_stale_ends_the_start_with_the_code_of_that_status()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut runtime = start(&recorded, Ok(runtime_harness_config(&[])));
        committed_registration(runtime.agent_controller.next().await);
        let report = runtime.agent_controller.next().await;
        assert_eq!(report.method, REPORT);
        let _ = report.fail(GrpcCode::FailedPrecondition);
        let end = runtime.started.join().await;
        runtime.root.close().await;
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

#[test]
fn a_first_report_held_past_its_deadline_is_sent_again_100_ms_later_until_the_5000_ms_of_the_registration_and_one_answered_makes_the_runtime_ready()
 {
    let mut got = Vec::new();
    for answered in [None, Some(1_100)] {
        let recorded = recorded_telemetry();
        let _installed = recorded.telemetry.install_scoped();
        got.push(run(TestClock::Paused, async {
            let mut runtime = start(&recorded, Ok(runtime_harness_config(&[])));
            let (state, metrics) = (&mut runtime.state)
                .await
                .expect("the level hands out the runtime's state");
            let http = RuntimeHttp::new(state, metrics);
            committed_registration(next_call(&mut runtime.agent_controller).await);
            let mut first = None;
            let mut attempts = Vec::new();
            let mut held = Vec::new();
            let mut end = std::pin::pin!(runtime.started.join());
            let ended = loop {
                tokio::select! {
                    biased;
                    ended = &mut end => break Some(ended),
                    call = runtime.agent_controller.next() => {
                        assert_eq!(call.method, REPORT);
                        let from = *first.get_or_insert(call.at);
                        let at = ms(from, call.at);
                        attempts.push((at, call.remaining.map(|deadline| ms(from, deadline))));
                        if Some(at) == answered {
                            report_answer(call);
                            sleep(Duration::from_millis(1)).await;
                            break None;
                        }
                        held.push(call);
                    }
                }
            };
            let readiness = ready(&http).await;
            drop(held);
            runtime.root.close().await;
            (attempts, readiness, ended)
        }));
    }
    assert_eq!(
        got,
        vec![
            (
                vec![
                    (0, Some(1_000)),
                    (1_100, Some(2_100)),
                    (2_200, Some(3_200)),
                    (3_300, Some(4_300)),
                    (4_400, Some(5_000)),
                ],
                503,
                Some(failed(
                    ProcessPhase::Dependency,
                    &RuntimeFailure::AgentControllerCall(GrpcCode::DeadlineExceeded)
                )),
            ),
            (vec![(0, Some(1_000)), (1_100, Some(2_100))], 200, None),
        ]
    );
}

async fn ready(http: &RuntimeHttp) -> u16 {
    http.route("/ready").status().as_u16()
}

#[test]
fn reports_keep_the_runtime_ready_a_10000_ms_gap_takes_it_out_and_a_stale_answer_ends_the_process()
{
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut runtime = start(&recorded, Ok(runtime_harness_config(&[])));
        let (state, metrics) = (&mut runtime.state)
            .await
            .expect("the level hands out the runtime's state");
        let http = RuntimeHttp::new(state, metrics);
        let register = runtime.agent_controller.next().await;
        assert_eq!(register.method, REGISTER);
        let process = register
            .request::<agent_controller::RegisterRuntimeProcessRequest>()
            .runtime_process_id;
        committed_registration(register);
        let first = runtime.agent_controller.next().await;
        let accepting_at = first.at;
        let mut reports = vec![(0, first.remaining.map(|deadline| ms(first.at, deadline)))];
        let mut ready_seen = vec![("before the first report commits", ready(&http).await)];
        report_answer(first);
        sleep(Duration::from_millis(1)).await;
        ready_seen.push(("after the first report commits", ready(&http).await));
        let mut held = Vec::new();
        loop {
            let call = runtime.agent_controller.next().await;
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
        let end = runtime.started.join().await;
        let after_end = runtime.agent_controller.try_next().map(|call| call.method);
        runtime.root.close().await;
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
                    ("kind".to_owned(), "service".to_owned()),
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
                        "error.message": "an Agent Controller call ended with the gRPC status DeadlineExceeded",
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

async fn next_call(agent_controller: &mut FakeAgentController) -> HeldCall {
    tokio::time::timeout(Duration::from_secs(5), agent_controller.next())
        .await
        .expect("the Runtime sends its next call")
}

#[test]
fn a_report_answered_unavailable_is_sent_again_100_ms_later_with_the_same_request_and_another_failure_ends_it_at_once()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let mut runtime = start(&recorded, Ok(runtime_harness_config(&[])));
        let (state, metrics) = (&mut runtime.state)
            .await
            .expect("the level hands out the runtime's state");
        let http = RuntimeHttp::new(state, metrics);
        committed_registration(next_call(&mut runtime.agent_controller).await);
        let first = next_call(&mut runtime.agent_controller).await;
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
                call.request::<agent_controller::ReportRuntimeProcessRequest>(),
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
            call = next_call(&mut runtime.agent_controller).await;
        }
        let end = runtime.started.join().await;
        runtime.root.close().await;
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
                    (100, Some(1_100)),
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
    let value: MetadataValue<_> = format!("Bearer {}", shared_keys().token("agent-controller"))
        .parse()
        .expect("a bearer value is ASCII");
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
    let mut request = runtime_commands::input_request(
        session,
        "sthr_1",
        "rin_1",
        &runtime_commands::messages_command(&["hello"]),
    );
    request.target_runtime_id = config.runtime_id.clone();
    request.runtime_process_id = process.to_owned();
    request
}

async fn next_command_call(agent_controller: &mut FakeAgentController) -> HeldCall {
    loop {
        let call = next_call(agent_controller).await;
        if call.method != REPORT {
            return call;
        }
        report_answer(call);
    }
}

fn calls_beside_reports(agent_controller: &mut FakeAgentController) -> Vec<&'static str> {
    let mut methods = Vec::new();
    while let Some(call) = agent_controller.try_next() {
        if call.method == REPORT {
            report_answer(call);
        } else {
            methods.push(call.method);
        }
    }
    methods
}

async fn delivered_with_its_load(
    runtime: &mut Running,
    address: SocketAddr,
    request: agent_runtime::AcceptInputRequest,
) -> (&'static str, Result<&'static str, (Code, String)>) {
    let call = runtime.root.spawn(accept_call(address, request));
    let load = next_command_call(&mut runtime.agent_controller).await;
    let method = load.method;
    let _ = load.answer(&runtime_commands::thread_load("sthr_1", "main"));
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
    .expect("the Runtime's readiness changes");
}

fn free_address() -> SocketAddr {
    std::net::TcpListener::bind(LOCAL)
        .and_then(|listener| listener.local_addr())
        .expect("the test finds a free local port")
}

#[test]
fn an_authorized_call_is_refused_while_the_runtime_is_not_fresh_and_reaches_the_handlers_after_a_committed_report()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let address = free_address();
        let config = runtime_harness_config(&[
            ("TETRAL_RUNTIME_REPORT_INTERVAL_MS", "1100"),
            ("TETRAL_RUNTIME_PROCESS_FRESHNESS_MS", "2000"),
        ]);
        let mut runtime = start_with(
            &recorded,
            Ok(config.clone()),
            address,
            shared_keys().runtime_tokens(),
        );
        let (state, _metrics) = (&mut runtime.state)
            .await
            .expect("the level hands out the runtime's state");
        let registration = next_call(&mut runtime.agent_controller).await;
        let process = registration
            .request::<agent_controller::RegisterRuntimeProcessRequest>()
            .runtime_process_id;
        committed_registration(registration);
        let first = next_call(&mut runtime.agent_controller).await;
        assert_eq!(first.method, REPORT);
        let mut answers = vec![
            (
                "unauthorized before the first report commits",
                cleanup_call(address, None).await,
            ),
            (
                "before the first report commits",
                cleanup_call(address, Some(&shared_keys().token("agent-controller"))).await,
            ),
        ];
        let before_any_commit = accept_call(address, delivery(&config, &process, "sesn_1")).await;
        report_answer(first);
        readiness_becomes(&state, Readiness::Ready).await;
        answers.push((
            "after the first report commits",
            cleanup_call(address, Some(&shared_keys().token("agent-controller"))).await,
        ));
        readiness_becomes(&state, Readiness::NotReady).await;
        answers.push((
            "after the freshness passes without a commit",
            cleanup_call(address, Some(&shared_keys().token("agent-controller"))).await,
        ));
        let while_not_fresh = accept_call(address, delivery(&config, &process, "sesn_1")).await;
        let mut next = next_call(&mut runtime.agent_controller).await;
        while let Some(later) = runtime.agent_controller.try_next() {
            next = later;
        }
        report_answer(next);
        readiness_becomes(&state, Readiness::Ready).await;
        answers.push((
            "after the next commit",
            cleanup_call(address, Some(&shared_keys().token("agent-controller"))).await,
        ));
        let after_the_next_commit =
            delivered_with_its_load(&mut runtime, address, delivery(&config, &process, "sesn_1"))
                .await;
        runtime.root.close().await;
        let not_ready = (Code::FailedPrecondition, "runtime not ready".to_owned());
        let invalid = (Code::InvalidArgument, "invalid internal request".to_owned());
        let first_records: Vec<(Value, Value)> = recorded
            .lines
            .records()
            .into_iter()
            .filter(|record| record["msg"] == "internal.grpc.request")
            .take(2)
            .map(|record| (record["grpc.code"].clone(), record["caller.role"].clone()))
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
                    (json!("FailedPrecondition"), json!("agent-controller")),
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
        let mut runtime = start(&recorded, Ok(runtime_harness_config(&[])));
        let first = next_call(&mut runtime.agent_controller).await;
        let first_at = first.at;
        let _ = first.panic();
        let second = next_call(&mut runtime.agent_controller).await;
        let registrations = (ms(first_at, second.at), second.method);
        committed_registration(second);
        let report = next_call(&mut runtime.agent_controller).await;
        let report_method = report.method;
        report_answer(report);
        sleep(Duration::from_millis(1)).await;
        runtime.root.close().await;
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

#[test]
fn a_runtime_set_to_two_sessions_reads_its_capacity_as_two_and_refuses_a_delivery_for_a_third_before_any_load()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let address = free_address();
        let config = runtime_harness_config(&[("TETRAL_RUNTIME_CAPACITY", "2")]);
        let mut runtime = start_with(
            &recorded,
            Ok(config.clone()),
            address,
            shared_keys().runtime_tokens(),
        );
        let (state, metrics) = (&mut runtime.state)
            .await
            .expect("the level hands out the runtime's state");
        let registration = next_call(&mut runtime.agent_controller).await;
        let process = registration
            .request::<agent_controller::RegisterRuntimeProcessRequest>()
            .runtime_process_id;
        committed_registration(registration);
        report_answer(next_call(&mut runtime.agent_controller).await);
        readiness_becomes(&state, Readiness::Ready).await;
        let held = (
            delivered_with_its_load(&mut runtime, address, delivery(&config, &process, "sesn_1"))
                .await,
            delivered_with_its_load(&mut runtime, address, delivery(&config, &process, "sesn_2"))
                .await,
        );
        let third = tokio::time::timeout(
            Duration::from_secs(5),
            accept_call(address, delivery(&config, &process, "sesn_3")),
        )
        .await;
        let loads = calls_beside_reports(&mut runtime.agent_controller);
        let page = metrics.text();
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
        runtime.root.close().await;
    });
}

fn settled_load(input: &str) -> agent_controller::LoadContextResponse {
    let part = r#"{"text":"hello","type":"text"}"#;
    let mut load = runtime_commands::thread_load("sthr_1", "main");
    load.entries = vec![agent_controller::LoadedEntry {
        sequence: 1,
        kind: "user".to_owned(),
        source: Some("user".to_owned()),
        input_key: Some(format!("{input}:0")),
        parts_json: vec![part.to_owned()],
        content_bytes: part.len() as i64,
        ..agent_controller::LoadedEntry::default()
    }];
    load
}

fn reported_phase(call: &HeldCall) -> (&'static str, &'static str) {
    let request: agent_controller::ReportRuntimeProcessRequest = call.request();
    let phase = match agent_controller::RuntimeProcessPhase::try_from(request.phase) {
        Ok(agent_controller::RuntimeProcessPhase::Accepting) => "accepting",
        Ok(agent_controller::RuntimeProcessPhase::Draining) => "draining",
        _ => "another phase",
    };
    (call.method, phase)
}

fn shutdown_records(recorded: &Recorded) -> Vec<Value> {
    recorded.telemetry.flush_records(FLUSH_BUDGET);
    recorded
        .lines
        .records()
        .into_iter()
        .filter(|record| {
            [
                "runtime_process_draining",
                "runtime_binding_handoff_committed",
                "runtime_binding_handoff_incomplete",
                "shutdown_drain_timeout",
            ]
            .iter()
            .any(|event| record["msg"] == *event)
        })
        .map(|record| {
            json!([
                record["msg"],
                record["runtime.process.phase"],
                record["session.id"],
                record["binding.id"],
                record["binding.generation"],
                record["operation.id"],
                record["handoff.id"],
                record["error.class"],
            ])
        })
        .collect()
}

async fn in_service(
    recorded: &Recorded,
    address: SocketAddr,
    drain_timeout_ms: &str,
) -> (Running, RuntimeConfig, String) {
    let config = runtime_harness_config(&[
        ("TETRAL_RUNTIME_REPORT_INTERVAL_MS", "1100"),
        ("TETRAL_RUNTIME_PROCESS_FRESHNESS_MS", "2000"),
        ("TETRAL_RUNTIME_DRAIN_TIMEOUT_MS", drain_timeout_ms),
    ]);
    let mut runtime = start_with(
        recorded,
        Ok(config.clone()),
        address,
        shared_keys().runtime_tokens(),
    );
    let (state, _metrics) = (&mut runtime.state)
        .await
        .expect("the level hands out the runtime's state");
    let registration = next_call(&mut runtime.agent_controller).await;
    let process = registration
        .request::<agent_controller::RegisterRuntimeProcessRequest>()
        .runtime_process_id;
    committed_registration(registration);
    report_answer(next_call(&mut runtime.agent_controller).await);
    readiness_becomes(&state, Readiness::Ready).await;
    (runtime, config, process)
}

#[test]
fn a_termination_takes_the_runtime_out_of_service_reports_it_draining_before_it_releases_a_binding_and_ends_the_command_once_its_session_is_handed_over()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let address = free_address();
        let (mut runtime, config, process) = in_service(&recorded, address, "5000").await;
        let call = runtime
            .root
            .spawn(accept_call(address, delivery(&config, &process, "sesn_1")));
        let load = next_command_call(&mut runtime.agent_controller).await;
        let _ = load.answer(&settled_load("rin_1"));
        let delivered = call.join().await.expect("the delivery's task ends");
        let before = calls_beside_reports(&mut runtime.agent_controller);

        runtime.termination.set();
        let report = next_call(&mut runtime.agent_controller).await;
        let first_after = reported_phase(&report);
        let while_draining = accept_call(address, delivery(&config, &process, "sesn_2")).await;
        let unreleased = runtime.agent_controller.try_next().map(|call| call.method);
        report_answer(report);
        let release = next_command_call(&mut runtime.agent_controller).await;
        let asked: agent_controller::ReleaseRuntimeBindingRequest = release.request();
        let released = (
            release.method,
            asked.session_id.clone(),
            asked.binding_id.clone(),
            asked.binding_generation,
            asked.runtime_process_id == process,
        );
        let _ = release.answer(&agent_controller::ReleaseRuntimeBindingResponse {
            operation_id: asked.operation_id,
            handoff_id: "handoff_1".to_owned(),
            ..Default::default()
        });
        let ended = tokio::time::timeout(Duration::from_secs(5), runtime.started.join()).await;
        let after = calls_beside_reports(&mut runtime.agent_controller);
        runtime.root.close().await;
        assert_eq!(
            (delivered, before, first_after, while_draining, unreleased),
            (
                Ok("duplicate"),
                vec![],
                (REPORT, "draining"),
                Err((Code::FailedPrecondition, "runtime not ready".to_owned())),
                None,
            )
        );
        assert_eq!(
            (released, ended, after, shutdown_records(&recorded)),
            (
                (
                    "ReleaseRuntimeBinding",
                    "sesn_1".to_owned(),
                    "bind_sesn_1".to_owned(),
                    1,
                    true
                ),
                Ok(Ok(Ok(()))),
                vec![],
                vec![
                    json!([
                        "runtime_process_draining",
                        "draining",
                        null,
                        null,
                        null,
                        null,
                        null,
                        null
                    ]),
                    json!([
                        "runtime_binding_handoff_committed",
                        null,
                        "sesn_1",
                        "bind_sesn_1",
                        1,
                        "release_bind_sesn_1_1",
                        "handoff_1",
                        null,
                    ]),
                ],
            )
        );
    });
}

#[test]
fn a_termination_whose_release_agent_controller_refuses_keeps_its_session_and_the_command_fails_with_the_handoff_recorded_as_incomplete()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let address = free_address();
        let (mut runtime, config, process) = in_service(&recorded, address, "5000").await;
        let call = runtime
            .root
            .spawn(accept_call(address, delivery(&config, &process, "sesn_1")));
        let load = next_command_call(&mut runtime.agent_controller).await;
        let _ = load.answer(&settled_load("rin_1"));
        let delivered = call.join().await.expect("the delivery's task ends");

        runtime.termination.set();
        report_answer(next_call(&mut runtime.agent_controller).await);
        let release = next_command_call(&mut runtime.agent_controller).await;
        let released = release.method;
        let _ = release.fail(GrpcCode::FailedPrecondition);
        let ended = tokio::time::timeout(Duration::from_secs(5), runtime.started.join()).await;
        let phase = match ended {
            Ok(Ok(Err(failure))) => Some(failure.phase),
            _ => None,
        };
        let after = calls_beside_reports(&mut runtime.agent_controller);
        runtime.root.close().await;
        assert_eq!(
            (
                delivered,
                released,
                phase,
                after,
                shutdown_records(&recorded)
            ),
            (
                Ok("duplicate"),
                "ReleaseRuntimeBinding",
                Some(ProcessPhase::Wait),
                vec![],
                vec![
                    json!([
                        "runtime_process_draining",
                        "draining",
                        null,
                        null,
                        null,
                        null,
                        null,
                        null
                    ]),
                    json!([
                        "runtime_binding_handoff_incomplete",
                        null,
                        "sesn_1",
                        "bind_sesn_1",
                        1,
                        "release_bind_sesn_1_1",
                        null,
                        "shutdown_error",
                    ]),
                ],
            )
        );
    });
}

#[test]
fn a_session_whose_step_does_not_end_within_the_drain_time_is_not_released_and_the_command_fails_with_the_drain_recorded_as_timed_out()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let address = free_address();
        let (mut runtime, config, process) = in_service(&recorded, address, "400").await;
        let delivered =
            delivered_with_its_load(&mut runtime, address, delivery(&config, &process, "sesn_1"))
                .await;

        runtime.termination.set();
        let report = next_call(&mut runtime.agent_controller).await;
        let first_after = reported_phase(&report);
        report_answer(report);
        let ended = tokio::time::timeout(Duration::from_secs(5), runtime.started.join()).await;
        let phase = match ended {
            Ok(Ok(Err(failure))) => Some(failure.phase),
            _ => None,
        };
        let after = calls_beside_reports(&mut runtime.agent_controller);
        runtime.root.close().await;
        assert_eq!(
            (
                delivered,
                first_after,
                phase,
                after,
                shutdown_records(&recorded)
            ),
            (
                ("LoadContext", Ok("accepted")),
                (REPORT, "draining"),
                Some(ProcessPhase::Wait),
                vec![],
                vec![
                    json!([
                        "runtime_process_draining",
                        "draining",
                        null,
                        null,
                        null,
                        null,
                        null,
                        null
                    ]),
                    json!([
                        "shutdown_drain_timeout",
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        "shutdown_error",
                    ]),
                ],
            )
        );
    });
}
