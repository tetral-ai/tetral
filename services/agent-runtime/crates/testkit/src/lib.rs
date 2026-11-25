use std::future::Future;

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
