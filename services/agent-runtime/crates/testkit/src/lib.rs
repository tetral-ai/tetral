use std::future::Future;

use tetral_observability as _;
use tetral_runtime_core as _;
use tetral_runtime_grpc as _;
use tetral_runtime_kernel as _;
use tetral_runtime_pod as _;
use tetral_runtime_ports as _;
use tetral_runtime_protocol as _;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TestClock {
    Paused,
    Real,
}

pub fn run<F: Future>(clock: TestClock, future: F) -> F::Output {
    let runtime = match clock {
        TestClock::Paused => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build(),
        TestClock::Real => tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build(),
    }
    .expect("a test runtime is built from fixed settings");
    runtime.block_on(future)
}
