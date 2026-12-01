use std::collections::BTreeMap;
use std::time::Duration;

use tetral_runtime_core::bridge_methods::{LoadContext, ReadAgentMail};
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ports::{BridgeCalls, GatewayClient};
use tetral_runtime_kernel::{Scope, Stopped, TaskFailure, race};
use tetral_runtime_ports::bridge_calls::GrpcBridgeCalls;
use tetral_runtime_ports::gateway_client::GrpcGatewayClient;
use tetral_runtime_ports::transport::internal_channel;
use tetral_runtime_protocol::tetral::agent_controller::v1 as bridge;
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_server::config::{bridge_method_policies, parse_config};
use tetral_runtime_testkit::held_server::HeldGrpcServer;
use tetral_runtime_testkit::role_keys::shared_keys;
use tetral_runtime_testkit::runtime_harness::runtime_settings;
use tetral_runtime_testkit::{TestClock, run};

fn environment(bridge_address: &str, overrides: &[(&str, &str)]) -> BTreeMap<String, String> {
    let mut values = runtime_settings(overrides);
    values.insert(
        "TETRAL_AGENT_CONTROLLER_GRPC_ADDR".to_owned(),
        bridge_address.to_owned(),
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
        let calls = GrpcBridgeCalls::new(
            internal_channel(&config.bridge_address).unwrap(),
            config.bridge_policies,
            shared_keys().runtime_tokens(),
        );
        let (answer, held) = tokio::join!(
            calls.call::<LoadContext>(bridge::LoadContextRequest::default(), None),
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
                Err(RuntimeFailure::BridgeCall(GrpcCode::DeadlineExceeded))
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
        let mut bridge_server = HeldGrpcServer::start().await;
        let mut gateway_server = HeldGrpcServer::start().await;
        let beyond_the_test = bridge_method_policies()
            .with_override("ReadAgentMail", Duration::from_secs(3600))
            .unwrap();
        let calls = GrpcBridgeCalls::new(
            internal_channel(&bridge_server.address.to_string()).unwrap(),
            beyond_the_test,
            shared_keys().runtime_tokens(),
        );
        let gateway = GrpcGatewayClient::new(
            internal_channel(&format!("dns:///{}", gateway_server.address)).unwrap(),
            shared_keys().runtime_tokens(),
        );
        let session = Scope::root();
        let bridge_signal = session.signal();
        let gateway_signal = session.signal();
        let bridge_task = session.spawn(async move {
            let ended = race(
                &bridge_signal,
                calls.call::<ReadAgentMail>(bridge::ReadAgentMailRequest::default(), None),
            )
            .await;
            assert!(matches!(ended, Err(Stopped)));
        });
        let gateway_task = session.spawn(async move {
            let ended = race(
                &gateway_signal,
                gateway.stream_provider_request(gateway::ProviderRequest::default()),
            )
            .await;
            assert!(matches!(ended, Err(Stopped)));
        });
        let bridge_call = bridge_server.next().await;
        let gateway_call = gateway_server.next().await;
        match end {
            End::Close => session.close().await,
            End::Drop => drop(session),
        }
        bridge_call.cancelled().await;
        gateway_call.cancelled().await;
        (bridge_task.join().await, gateway_task.join().await)
    })
}

#[test]
fn the_close_of_a_session_scope_cancels_its_open_bridge_call_and_gateway_stream() {
    assert_eq!(
        open_calls_end_with_their_session_scope(End::Close),
        (Ok(()), Ok(()))
    );
}

#[test]
fn the_drop_of_a_session_scope_cancels_its_open_bridge_call_and_gateway_stream() {
    assert_eq!(
        open_calls_end_with_their_session_scope(End::Drop),
        (Err(TaskFailure::Aborted), Err(TaskFailure::Aborted))
    );
}
