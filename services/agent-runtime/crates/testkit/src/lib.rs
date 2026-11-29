pub mod fake_bridge;
pub mod fake_proxy;
pub mod fake_tokens;
pub mod held_server;
pub mod pod_harness;
pub mod vectors;

use std::future::Future;
use std::sync::Once;

use tetral_observability as _;
use tetral_runtime_grpc as _;
use tetral_runtime_pod as _;
use tetral_runtime_protocol as _;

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
