use std::collections::BTreeSet;
use std::time::Duration;

use serde_json::{Value, json};
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_kernel::{Scope, race};
use tetral_runtime_ports::agent_controller_calls::{
    AgentControllerCalls, GrpcAgentControllerCalls,
};
use tetral_runtime_ports::agent_controller_methods::{AwaitToolCall, LoadContext, WriteEvent};
use tetral_runtime_ports::gateway_client::{
    EncodedProviderRequest, GatewayClientError, GrpcGatewayClient, GrpcProviderEvents,
    ProviderEvents, ProviderStreams,
};
use tetral_runtime_ports::peer_call::CallIds;
use tetral_runtime_ports::peer_channel::{Peer, PeerChannel};
use tetral_runtime_ports::token::RoleTokens;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_server::config::agent_controller_method_policies;
use tetral_runtime_testkit::retiring_server::{ArrivedCall, FullListener, RetiringServer};
use tetral_runtime_testkit::role_keys::shared_keys;
use tetral_runtime_testkit::runtime_harness::{Recorded, recorded_telemetry, shaped};
use tetral_runtime_testkit::{TestClock, run};

const HANDED_OFF: &str = "runtime_peer_connection_handed_off";
const CALL_FAILED: &str = "runtime_peer_call_failed";
const CALL_ABANDONED: &str = "runtime_peer_call_abandoned";

fn gateway_at(scope: &Scope, address: &str) -> GrpcGatewayClient<RoleTokens> {
    GrpcGatewayClient::new(
        PeerChannel::open(&scope.spawner(), Peer::ProviderGateway, address).unwrap(),
        shared_keys().runtime_tokens(),
    )
}

fn agent_controller_at(
    scope: &Scope,
    address: &str,
    load_limit: Duration,
) -> GrpcAgentControllerCalls<RoleTokens> {
    GrpcAgentControllerCalls::new(
        PeerChannel::open(&scope.spawner(), Peer::AgentController, address).unwrap(),
        agent_controller_method_policies()
            .with_override("LoadContext", load_limit)
            .unwrap(),
        shared_keys().runtime_tokens(),
    )
}

fn asked_by(session: &str) -> EncodedProviderRequest {
    EncodedProviderRequest::of(&gateway::ProviderRequest {
        session_id: session.to_owned(),
        ..Default::default()
    })
    .unwrap()
    .identified(CallIds {
        session: session.to_owned(),
        model_request: format!("request-{session}"),
        ..CallIds::default()
    })
}

fn thinking() -> gateway::ProviderStreamEvent {
    gateway::ProviderStreamEvent {
        payload: Some(gateway::provider_stream_event::Payload::ThinkingStarted(
            Default::default(),
        )),
        ..Default::default()
    }
}

fn finish() -> gateway::ProviderStreamEvent {
    gateway::ProviderStreamEvent {
        payload: Some(gateway::provider_stream_event::Payload::Finish(
            Default::default(),
        )),
        ..Default::default()
    }
}

async fn frames(mut events: GrpcProviderEvents) -> Result<usize, GatewayClientError> {
    let mut count = 0;
    while let Some(event) = events.next().await {
        event?;
        count += 1;
    }
    Ok(count)
}

fn finishes(call: ArrivedCall) {
    let mut open = call.open();
    open.send(&finish());
    open.finish();
}

fn written(write: &str) -> agent_controller::WriteEventRequest {
    agent_controller::WriteEventRequest {
        scope: Some(agent_controller::RuntimeScope {
            workspace_id: "workspace-1".to_owned(),
            session_id: "session-1".to_owned(),
            session_thread_id: "thread-1".to_owned(),
            ..Default::default()
        }),
        runtime_write_id: write.to_owned(),
        ..Default::default()
    }
}

fn recorded(recorded: &Recorded, event: &str) -> Vec<Value> {
    recorded
        .lines
        .records()
        .into_iter()
        .filter(|record| record["event"] == event)
        .map(shaped)
        .collect()
}

#[test]
fn requests_asked_of_a_retiring_gateway_connection_arrive_once_on_one_new_connection_while_its_open_stream_ends_whole()
 {
    let records = recorded_telemetry();
    let _installed = records.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let scope = Scope::root();
        let mut server = RetiringServer::start().await;
        let address = server.address.to_string();
        let client = gateway_at(&scope, &format!("dns:///{address}"));
        let (first, arrived) =
            tokio::join!(client.stream_provider_request(asked_by("first")), async {
                let call = server.call().await;
                assert_eq!(call.connection, 1);
                let mut open = call.open();
                open.send(&thinking());
                open
            });
        let mut first = first.unwrap();
        first.next().await.unwrap().unwrap();
        server.connection().await.retire().await;

        let siblings = ["second", "third", "fourth"].map(|session| {
            let client = client.clone();
            scope.spawn(async move {
                frames(client.stream_provider_request(asked_by(session)).await?).await
            })
        });
        let mut places = Vec::new();
        for _ in 0..siblings.len() {
            let call = server.call().await;
            places.push((
                call.connection,
                call.method().to_owned(),
                call.head.uri.authority().map(ToString::to_string),
                call.header("user-agent").map(str::to_owned),
            ));
            finishes(call);
        }
        let mut ended = Vec::new();
        for sibling in siblings {
            ended.push(sibling.join().await.unwrap());
        }
        let mut arrived = arrived;
        arrived.send(&finish());
        arrived.finish();
        let place = (
            2,
            "StreamProviderRequest".to_owned(),
            Some(address),
            Some("tonic/0.14.9".to_owned()),
        );
        assert_eq!(
            (
                places,
                ended,
                frames(first).await,
                server.calls_left(),
                server.connections_left(),
            ),
            (vec![place; 3], vec![Ok(1); 3], Ok(1), 0, 1)
        );
    });
    records.telemetry.flush_records(Duration::from_secs(10));
    let handed = recorded(&records, HANDED_OFF);
    assert_eq!(
        (
            handed.first().cloned(),
            recorded(&records, CALL_FAILED),
            recorded(&records, CALL_ABANDONED),
        ),
        (
            Some(json!({
                "event": HANDED_OFF,
                "component": "agent-runtime",
                "peer.service": "provider-gateway",
                "grpc.method": "StreamProviderRequest",
                "connection.generation": 1,
                "handoff.count": 1,
                "delivery": "not_sent",
                "remote.acknowledged": false,
                "output.started": false,
                "session.id": "second",
                "model_request.id": "request-second",
                "operation": HANDED_OFF,
            })),
            vec![],
            vec![]
        )
    );
}

#[test]
fn a_write_asked_while_a_pending_command_holds_a_retiring_agent_controller_connection_is_stored_once_and_the_command_is_still_answered()
 {
    run(TestClock::RealOnOneThread, async {
        let scope = Scope::root();
        let mut server = RetiringServer::start().await;
        let calls =
            agent_controller_at(&scope, &server.address.to_string(), Duration::from_secs(30));
        let waiting = scope.spawn(
            calls.call::<AwaitToolCall>(agent_controller::AwaitToolCallRequest::default(), None),
        );
        let command = server.call().await;
        server.connection().await.retire().await;
        let (stored, place) =
            tokio::join!(calls.call::<WriteEvent>(written("write-1"), None), async {
                let call = server.call().await;
                let place = (call.connection, call.method().to_owned());
                let timed = call.header("grpc-timeout").is_some();
                call.answer(&agent_controller::WriteEventResponse::default());
                (place, timed)
            });
        command.answer(&agent_controller::AwaitToolCallResponse::default());
        assert_eq!(
            (
                stored,
                place,
                waiting.join().await.unwrap(),
                server.calls_left(),
            ),
            (
                Ok(agent_controller::WriteEventResponse::default()),
                ((2, "WriteEvent".to_owned()), true),
                Ok(agent_controller::AwaitToolCallResponse::default()),
                0
            )
        );
    });
}

#[test]
fn requests_that_the_gateway_took_and_then_cancelled_are_sent_once_and_each_is_recorded_under_the_default_limits()
 {
    let records = recorded_telemetry();
    let _installed = records.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let scope = Scope::root();
        let mut server = RetiringServer::start().await;
        let client = gateway_at(&scope, &server.address.to_string());
        let (unanswered, ()) = tokio::join!(
            client.stream_provider_request(asked_by("unanswered")),
            async {
                server.call().await.cancel();
            }
        );
        let (opened, ()) = tokio::join!(client.stream_provider_request(asked_by("begun")), async {
            let mut open = server.call().await.open();
            open.send(&thinking());
            tokio::task::yield_now().await;
            open.cancel();
        });
        let mut events = opened.unwrap();
        let mut heard = Vec::new();
        while let Some(event) = events.next().await {
            heard.push(event.map(|event| event.payload.is_some()));
            if heard.last().is_some_and(Result::is_err) {
                break;
            }
        }
        assert_eq!(
            (unanswered.err(), heard, server.calls_left()),
            (
                Some(GatewayClientError::Cancelled),
                vec![Ok(true), Err(GatewayClientError::Cancelled)],
                0
            )
        );
    });
    records.telemetry.flush_records(Duration::from_secs(10));
    let failed = |session: &str, delivery: &str, acknowledged: bool, started: bool| {
        json!({
            "event": CALL_FAILED,
            "component": "agent-runtime",
            "peer.service": "provider-gateway",
            "grpc.method": "StreamProviderRequest",
            "connection.generation": 1,
            "handoff.count": 0,
            "delivery": delivery,
            "remote.acknowledged": acknowledged,
            "output.started": started,
            "caller.cancelled": false,
            "rpc.grpc.status_code": 1,
            "rpc.grpc.status_name": "Canceled",
            "session.id": session,
            "model_request.id": format!("request-{session}"),
            "operation": CALL_FAILED,
            "error.class": "dependency_error",
            "error.code": "canceled",
            "error.message": "the call to the peer ended with the gRPC status Canceled",
            "error.message_safe": "a call to an Engine service ended without a known outcome",
        })
    };
    assert_eq!(
        (
            recorded(&records, CALL_FAILED),
            recorded(&records, HANDED_OFF)
        ),
        (
            vec![
                failed("unanswered", "unknown", false, false),
                failed("begun", "acknowledged", true, true),
            ],
            vec![]
        )
    );
}

#[test]
fn a_returned_request_that_finds_no_new_connection_fails_as_unavailable_and_arrives_nowhere() {
    run(TestClock::RealOnOneThread, async {
        let scope = Scope::root();
        let mut server = RetiringServer::start().await;
        let calls =
            agent_controller_at(&scope, &server.address.to_string(), Duration::from_secs(30));
        let waiting = scope.spawn(
            calls.call::<AwaitToolCall>(agent_controller::AwaitToolCallRequest::default(), None),
        );
        let command = server.call().await;
        server.stop_accepting().await;
        server.connection().await.retire().await;
        let stored = calls.call::<WriteEvent>(written("write-1"), None).await;
        command.answer(&agent_controller::AwaitToolCallResponse::default());
        assert_eq!(
            (
                stored,
                waiting.join().await.unwrap().is_ok(),
                server.calls_left()
            ),
            (
                Err(RuntimeFailure::AgentControllerCall(GrpcCode::Unavailable)),
                true,
                0
            )
        );
    });
}

#[test]
fn a_caller_that_expired_or_stopped_while_its_connection_was_dialed_is_never_sent() {
    let records = recorded_telemetry();
    let _installed = records.telemetry.install_scoped();
    run(TestClock::RealOnOneThread, async {
        let scope = Scope::root();
        let full = FullListener::start().await;
        let calls = agent_controller_at(
            &scope,
            &full.address().to_string(),
            Duration::from_millis(50),
        );
        let session = Scope::root();
        let signal = session.signal();
        let asked = calls.clone();
        let stopped = session.spawn(async move {
            race(&signal, asked.call::<WriteEvent>(written("stopped"), None))
                .await
                .is_err()
        });
        let expired = calls
            .call::<LoadContext>(agent_controller::LoadContextRequest::default(), None)
            .await;
        session.close().await;
        let stopped = stopped.join().await.unwrap();
        let mut server = full.serve();
        let (stored, write) =
            tokio::join!(calls.call::<WriteEvent>(written("after"), None), async {
                let call = server.call().await;
                let method = call.method().to_owned();
                call.answer(&agent_controller::WriteEventResponse::default());
                method
            });
        assert_eq!(
            (expired, stopped, stored.is_ok(), write, server.calls_left()),
            (
                Err(RuntimeFailure::AgentControllerCall(
                    GrpcCode::DeadlineExceeded
                )),
                true,
                true,
                "WriteEvent".to_owned(),
                0
            )
        );
    });
    records.telemetry.flush_records(Duration::from_secs(10));
    let seen: BTreeSet<(String, String, String, bool)> = [CALL_FAILED, CALL_ABANDONED]
        .into_iter()
        .flat_map(|event| recorded(&records, event))
        .map(|record| {
            let text = |key: &str| record[key].as_str().unwrap_or_default().to_owned();
            (
                text("event"),
                text("grpc.method"),
                text("delivery"),
                record["caller.cancelled"] == true,
            )
        })
        .collect();
    assert_eq!(
        seen,
        BTreeSet::from([
            (
                CALL_FAILED.to_owned(),
                "LoadContext".to_owned(),
                "not_sent".to_owned(),
                false
            ),
            (
                CALL_ABANDONED.to_owned(),
                "WriteEvent".to_owned(),
                "not_sent".to_owned(),
                true
            ),
        ])
    );
}
