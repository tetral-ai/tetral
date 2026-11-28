use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use bytes::Bytes;
use http::{Method, Request, header};
use http_body_util::Full;
use serde::Deserialize;
use tetral_observability::Cause;
use tetral_runtime_core::answers::{ProxyReadiness, SdsState};
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::ports::RoutingProxyPort;
use tetral_runtime_kernel::{now, within};
use tokio::net::TcpStream;

use crate::http1::{Answer, exchange};

const READINESS_PORT: u16 = 15021;
const STATS_PORT: u16 = 15000;
const READINESS_PATH: &str = "/healthz/ready";
const STATS_PATH: &str = "/stats?format=json&filter=^sds\\.tetral\\.runtime\\.direct_(leaf|validation)\\.update_success$";
const SDS_UPDATES: [&str; 2] = [
    "sds.tetral.runtime.direct_leaf.update_success",
    "sds.tetral.runtime.direct_validation.update_success",
];
const READ_TIMEOUT: Duration = Duration::from_millis(1_000);
const STATS_BODY_LIMIT: usize = 16_384;
const LARGEST_SAFE_INTEGER: u64 = (1 << 53) - 1;

#[derive(Clone)]
pub struct EnvoyRoutingProxy {
    readiness: SocketAddr,
    stats: SocketAddr,
}

#[derive(Debug, thiserror::Error)]
enum ReadError {
    #[error("the routing proxy did not answer within its time")]
    DeadlinePassed,
    #[error("the connection to the routing proxy failed: {0}")]
    Connect(std::io::Error),
    #[error(transparent)]
    Exchange(#[from] crate::http1::ExchangeError),
    #[error("the request cannot be built: {0}")]
    Request(http::Error),
}

#[derive(Deserialize)]
struct Stats {
    stats: Vec<serde_json::Value>,
}

impl EnvoyRoutingProxy {
    pub fn sidecar() -> EnvoyRoutingProxy {
        EnvoyRoutingProxy {
            readiness: SocketAddr::new(Ipv4Addr::LOCALHOST.into(), READINESS_PORT),
            stats: SocketAddr::new(Ipv4Addr::LOCALHOST.into(), STATS_PORT),
        }
    }

    async fn get(
        address: SocketAddr,
        path: &'static str,
        limit: usize,
    ) -> Result<Answer, ReadError> {
        let read = async {
            let stream = TcpStream::connect(address)
                .await
                .map_err(ReadError::Connect)?;
            let request = Request::builder()
                .method(Method::GET)
                .uri(path)
                .header(header::HOST, address.to_string())
                .body(Full::new(Bytes::new()))
                .map_err(ReadError::Request)?;
            Ok(exchange(stream, request, limit).await?)
        };
        within(now() + READ_TIMEOUT, read)
            .await
            .unwrap_or(Err(ReadError::DeadlinePassed))
    }
}

fn both_updated(body: &[u8]) -> bool {
    let Ok(parsed) = serde_json::from_slice::<Stats>(body) else {
        return false;
    };
    let mut seen: Vec<&str> = Vec::new();
    for stat in &parsed.stats {
        let (Some(name), Some(value)) = (
            stat.get("name").and_then(serde_json::Value::as_str),
            stat.get("value").and_then(serde_json::Value::as_u64),
        ) else {
            return false;
        };
        let Some(required) = SDS_UPDATES.iter().find(|required| **required == name) else {
            return false;
        };
        if value == 0 || value > LARGEST_SAFE_INTEGER || seen.contains(required) {
            return false;
        }
        seen.push(required);
    }
    seen.len() == SDS_UPDATES.len()
}

impl RoutingProxyPort for EnvoyRoutingProxy {
    async fn readiness(&self) -> Result<ProxyReadiness, RuntimeFailure> {
        let answer = EnvoyRoutingProxy::get(self.readiness, READINESS_PATH, STATS_BODY_LIMIT)
            .await
            .map_err(|error| RuntimeFailure::RoutingProxyNotReady(Cause::of(&error)))?;
        Ok(if answer.status.is_success() {
            ProxyReadiness::Ready
        } else {
            ProxyReadiness::NotReady
        })
    }

    async fn sds_state(&self) -> Result<SdsState, RuntimeFailure> {
        let answer = EnvoyRoutingProxy::get(self.stats, STATS_PATH, STATS_BODY_LIMIT)
            .await
            .map_err(|error| RuntimeFailure::RoutingProxyNotReady(Cause::of(&error)))?;
        Ok(
            if answer.status.is_success() && both_updated(&answer.body) {
                SdsState::BothUpdated
            } else {
                SdsState::NotUpdated
            },
        )
    }
}
