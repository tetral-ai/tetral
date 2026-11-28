use std::time::Duration;

use tetral_runtime_core::answers::{ProxyReadiness, SdsState};
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::ports::RoutingProxyPort;
use tetral_runtime_kernel::sleep;

#[derive(Clone)]
pub struct FakeRoutingProxy {
    readiness: Result<ProxyReadiness, RuntimeFailure>,
    sds: SdsState,
    readiness_read: Duration,
    sds_read: Duration,
}

impl FakeRoutingProxy {
    pub fn ready() -> FakeRoutingProxy {
        FakeRoutingProxy::answering(Ok(ProxyReadiness::Ready), SdsState::BothUpdated)
    }

    pub fn answering(
        readiness: Result<ProxyReadiness, RuntimeFailure>,
        sds: SdsState,
    ) -> FakeRoutingProxy {
        FakeRoutingProxy {
            readiness,
            sds,
            readiness_read: Duration::ZERO,
            sds_read: Duration::ZERO,
        }
    }

    pub fn ready_after(readiness_read: Duration, sds_read: Duration) -> FakeRoutingProxy {
        FakeRoutingProxy {
            readiness_read,
            sds_read,
            ..FakeRoutingProxy::ready()
        }
    }
}

impl RoutingProxyPort for FakeRoutingProxy {
    async fn readiness(&self) -> Result<ProxyReadiness, RuntimeFailure> {
        sleep(self.readiness_read).await;
        self.readiness.clone()
    }

    async fn sds_state(&self) -> Result<SdsState, RuntimeFailure> {
        sleep(self.sds_read).await;
        Ok(self.sds)
    }
}
