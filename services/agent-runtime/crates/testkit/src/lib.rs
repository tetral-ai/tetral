pub mod fake_agent_controller;
pub mod fake_gateway;
pub mod fake_reviewer;
pub mod held_server;
pub mod role_keys;
pub mod runtime_harness;
pub mod sized_messages;
pub mod stored_thread;
pub mod vectors;

use std::future::Future;
use std::sync::Once;
use std::time::Duration;

use tetral_runtime_core::ports::reviewer_port::UnavailableReviewer;
use tetral_runtime_core::session::{BINDINGS_PER_CHECK, RegistrySettings, SessionCapacity};
use tetral_runtime_ports::agent_controller_adapter::AgentControllerAdapter;
use tetral_runtime_ports::agent_controller_calls::AgentControllerCalls;
use tetral_runtime_ports::agent_controller_policy::EncodedBytes;
use tetral_runtime_ports::gateway_client::ProviderStreams;
use tetral_runtime_ports::model_adapter::GatewayModel;
use tetral_runtime_ports::transport::runtime_command_message_bytes;

use tetral_observability as _;
use tetral_runtime_grpc as _;
use tetral_runtime_protocol as _;
use tetral_runtime_server as _;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TestClock {
    Paused,
    Real,
    RealOnOneThread,
}

fn capture_panic_locations() {
    static INSTALLED: Once = Once::new();
    INSTALLED.call_once(|| {
        let report = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            tetral_runtime_kernel::capture_panic_location(info);
            report(info);
        }));
    });
}

pub fn run<F: Future>(clock: TestClock, future: F) -> F::Output {
    capture_panic_locations();
    let runtime = match clock {
        TestClock::Paused => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build(),
        TestClock::Real => tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build(),
        TestClock::RealOnOneThread => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build(),
    }
    .expect("a test runtime is built from fixed settings");
    runtime.block_on(future)
}

pub const DEVELOPER_MESSAGE_BUDGET: tetral_runtime_core::ids::ByteCount =
    tetral_runtime_core::ids::ByteCount(80_000);

pub fn registry_settings() -> RegistrySettings {
    RegistrySettings {
        capacity: SessionCapacity(256),
        bindings_per_check: BINDINGS_PER_CHECK,
        thread_sweep_interval: Duration::from_millis(60_000),
        thread_idle: Duration::from_millis(1_800_000),
        provider_stream_limit: Duration::from_millis(1_800_000),
        developer_message_budget: DEVELOPER_MESSAGE_BUDGET,
    }
}

pub fn agent_controller_adapter<B: AgentControllerCalls>(calls: B) -> AgentControllerAdapter<B> {
    AgentControllerAdapter::new(
        calls,
        EncodedBytes(runtime_command_message_bytes() as u64),
        DEVELOPER_MESSAGE_BUDGET,
    )
}

pub fn session_ports<B: AgentControllerCalls, G: ProviderStreams>(
    calls: B,
    gateway: G,
) -> (
    AgentControllerAdapter<B>,
    GatewayModel<B, G>,
    UnavailableReviewer,
) {
    (
        agent_controller_adapter(calls.clone()),
        GatewayModel::new(calls, gateway),
        UnavailableReviewer,
    )
}
