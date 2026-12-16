use std::collections::BTreeMap;
use std::time::Duration;

use prost::Message;
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_kernel::{Scope, Stopped, TaskFailure, race};
use tetral_runtime_ports::agent_controller_calls::{
    AgentControllerCalls, GrpcAgentControllerCalls,
};
use tetral_runtime_ports::agent_controller_methods::{
    AppendRuntimeNotification, LoadContext, ReadInputContent,
};
use tetral_runtime_ports::gateway_client::{
    EncodedProviderRequest, GrpcGatewayClient, ProviderStreams,
};
use tetral_runtime_ports::peer_channel::{Peer, PeerChannel};
use tetral_runtime_ports::transport::agent_controller_message_bounds;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_server::config::{agent_controller_method_policies, parse_config};
use tetral_runtime_testkit::held_server::HeldGrpcServer;
use tetral_runtime_testkit::role_keys::shared_keys;
use tetral_runtime_testkit::runtime_harness::runtime_settings;
use tetral_runtime_testkit::sized_messages::{SizedAnswers, padded};
use tetral_runtime_testkit::{TestClock, run};

fn environment(
    agent_controller_address: &str,
    overrides: &[(&str, &str)],
) -> BTreeMap<String, String> {
    let mut values = runtime_settings(overrides);
    values.insert(
        "TETRAL_AGENT_CONTROLLER_GRPC_ADDR".to_owned(),
        agent_controller_address.to_owned(),
    );
    values
}

fn grpc_timeout(value: &str) -> Duration {
    let (amount, unit) = value.split_at(value.len() - 1);
    let amount: u64 = amount.parse().unwrap();
    match unit {
        "H" => Duration::from_secs(amount * 3_600),
        "M" => Duration::from_secs(amount * 60),
        "S" => Duration::from_secs(amount),
        "m" => Duration::from_millis(amount),
        "u" => Duration::from_micros(amount),
        "n" => Duration::from_nanos(amount),
        _ => panic!("a grpc-timeout has an unknown unit"),
    }
}

#[test]
fn a_held_load_context_carries_its_overridden_deadline_fails_the_caller_and_is_cancelled_at_the_server()
 {
    run(TestClock::Real, async {
        let mut server = HeldGrpcServer::start().await;
        let address = server.address.to_string();
        let config = parse_config(&environment(
            &address,
            &[("TETRAL_AGENT_CONTROLLER_LOAD_CONTEXT_TIMEOUT_MS", "50")],
        ))
        .unwrap();
        let peers = Scope::root();
        let calls = GrpcAgentControllerCalls::new(
            PeerChannel::open(
                &peers.spawner(),
                Peer::AgentController,
                &config.agent_controller_address,
            )
            .unwrap(),
            config.agent_controller_policies,
            shared_keys().runtime_tokens(),
        );
        let (answer, held) = tokio::join!(
            calls.call::<LoadContext>(agent_controller::LoadContextRequest::default(), None),
            server.next()
        );
        let carried = grpc_timeout(held.grpc_timeout.as_deref().unwrap());
        let path = held.path.clone();
        held.cancelled().await;
        assert_eq!(
            (
                path.as_str(),
                carried > Duration::ZERO && carried <= Duration::from_millis(50),
                answer
            ),
            (
                "/tetral.agent_controller.v1.AgentControllerService/LoadContext",
                true,
                Err(RuntimeFailure::AgentControllerCall(
                    GrpcCode::DeadlineExceeded
                ))
            )
        );
    });
}

enum End {
    Close,
    Drop,
}

fn open_calls_end_with_their_session_scope(
    end: End,
) -> (Result<(), TaskFailure>, Result<(), TaskFailure>) {
    run(TestClock::Real, async {
        let mut agent_controller_server = HeldGrpcServer::start().await;
        let mut gateway_server = HeldGrpcServer::start().await;
        let beyond_the_test = agent_controller_method_policies()
            .with_override("ReadInputContent", Duration::from_secs(3600))
            .unwrap();
        let peers = Scope::root();
        let calls = GrpcAgentControllerCalls::new(
            PeerChannel::open(
                &peers.spawner(),
                Peer::AgentController,
                &agent_controller_server.address.to_string(),
            )
            .unwrap(),
            beyond_the_test,
            shared_keys().runtime_tokens(),
        );
        let gateway = GrpcGatewayClient::new(
            PeerChannel::open(
                &peers.spawner(),
                Peer::ProviderGateway,
                &format!("dns:///{}", gateway_server.address),
            )
            .unwrap(),
            shared_keys().runtime_tokens(),
        );
        let session = Scope::root();
        let agent_controller_signal = session.signal();
        let gateway_signal = session.signal();
        let agent_controller_task = session.spawn(async move {
            let ended = race(
                &agent_controller_signal,
                calls.call::<ReadInputContent>(
                    agent_controller::ReadInputContentRequest::default(),
                    None,
                ),
            )
            .await;
            assert!(matches!(ended, Err(Stopped)));
        });
        let gateway_task = session.spawn(async move {
            let ended = race(
                &gateway_signal,
                gateway.stream_provider_request(
                    EncodedProviderRequest::of(&gateway::ProviderRequest::default())
                        .expect("an empty request is within the bound"),
                ),
            )
            .await;
            assert!(matches!(ended, Err(Stopped)));
        });
        let agent_controller_call = agent_controller_server.next().await;
        let gateway_call = gateway_server.next().await;
        match end {
            End::Close => session.close().await,
            End::Drop => drop(session),
        }
        agent_controller_call.cancelled().await;
        gateway_call.cancelled().await;
        (
            agent_controller_task.join().await,
            gateway_task.join().await,
        )
    })
}

#[test]
fn the_close_of_a_session_scope_cancels_its_open_agent_controller_call_and_gateway_stream() {
    assert_eq!(
        open_calls_end_with_their_session_scope(End::Close),
        (Ok(()), Ok(()))
    );
}

#[test]
fn the_drop_of_a_session_scope_cancels_its_open_agent_controller_call_and_gateway_stream() {
    assert_eq!(
        open_calls_end_with_their_session_scope(End::Drop),
        (Err(TaskFailure::Aborted), Err(TaskFailure::Aborted))
    );
}

#[test]
fn a_read_of_what_is_stored_and_an_ordinary_write_pass_at_their_own_sizes_and_fail_one_byte_over() {
    run(TestClock::Real, async {
        let read = agent_controller_message_bounds("LoadContext");
        let continued = agent_controller_message_bounds("ReadInputContent");
        let write = agent_controller_message_bounds("AppendRuntimeNotification");
        let answer = std::sync::Arc::new(std::sync::Mutex::new(0_usize));
        let sized = std::sync::Arc::clone(&answer);
        let server = SizedAnswers::start(move |method| {
            let bytes = *sized
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match method {
                "LoadContext" => padded(bytes, |text| agent_controller::LoadContextResponse {
                    continuation: text,
                    ..Default::default()
                })
                .encode_to_vec(),
                "ReadInputContent" => {
                    padded(bytes, |text| agent_controller::ReadInputContentResponse {
                        outcome: Some(
                            agent_controller::read_input_content_response::Outcome::Page(
                                agent_controller::InputContentPage {
                                    continuation: text,
                                    ..Default::default()
                                },
                            ),
                        ),
                    })
                    .encode_to_vec()
                }
                _ => Vec::new(),
            }
        })
        .await;
        let peers = Scope::root();
        let calls = GrpcAgentControllerCalls::new(
            PeerChannel::open(
                &peers.spawner(),
                Peer::AgentController,
                &server.address.to_string(),
            )
            .unwrap(),
            agent_controller_method_policies(),
            shared_keys().runtime_tokens(),
        );
        let answers_with = |bytes: usize| {
            *answer
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = bytes;
        };
        let mut received = Vec::new();
        for bytes in [read.receive, read.receive + 1] {
            answers_with(bytes);
            received.push(
                calls
                    .call::<LoadContext>(agent_controller::LoadContextRequest::default(), None)
                    .await
                    .map(|loaded| loaded.encoded_len()),
            );
        }
        for bytes in [continued.receive, continued.receive + 1] {
            answers_with(bytes);
            received.push(
                calls
                    .call::<ReadInputContent>(
                        agent_controller::ReadInputContentRequest::default(),
                        None,
                    )
                    .await
                    .map(|page| page.encoded_len()),
            );
        }
        answers_with(0);
        let before = server.received().len();
        let mut sent = Vec::new();
        for bytes in [write.send, write.send + 1] {
            let notice = padded(bytes, |text| {
                agent_controller::AppendRuntimeNotificationRequest {
                    text,
                    ..Default::default()
                }
            });
            sent.push(
                calls
                    .call::<AppendRuntimeNotification>(notice, None)
                    .await
                    .map(|stored| stored.encoded_len()),
            );
        }
        let refused = |code| Err(RuntimeFailure::AgentControllerCall(code));
        assert_eq!(
            (
                (read.receive, continued.receive, write.send),
                received,
                sent,
                server.received()[before..].to_vec()
            ),
            (
                (64 << 20, 64 << 20, 4 << 20),
                vec![
                    Ok(read.receive),
                    refused(GrpcCode::OutOfRange),
                    Ok(continued.receive),
                    refused(GrpcCode::OutOfRange),
                ],
                vec![Ok(0), refused(GrpcCode::Internal)],
                vec![("AppendRuntimeNotification".to_owned(), write.send)],
            )
        );
    });
}
