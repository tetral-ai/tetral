use tetral_runtime_core::answers::{ProxyReadiness, SdsState};
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::ports::RoutingProxyPort;

#[derive(Clone)]
pub struct FakeRoutingProxy {
    readiness: Result<ProxyReadiness, RuntimeFailure>,
    sds: SdsState,
}

impl FakeRoutingProxy {
    pub fn ready() -> FakeRoutingProxy {
        FakeRoutingProxy {
            readiness: Ok(ProxyReadiness::Ready),
            sds: SdsState::BothUpdated,
        }
    }

    pub fn answering(
        readiness: Result<ProxyReadiness, RuntimeFailure>,
        sds: SdsState,
    ) -> FakeRoutingProxy {
        FakeRoutingProxy { readiness, sds }
    }
}

impl RoutingProxyPort for FakeRoutingProxy {
    async fn readiness(&self) -> Result<ProxyReadiness, RuntimeFailure> {
        self.readiness.clone()
    }

    async fn sds_state(&self) -> Result<SdsState, RuntimeFailure> {
        Ok(self.sds)
    }
}
