use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use bytes::Bytes;
use http::{Method, Request, StatusCode, header};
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
const ROUTING_PROXY: &str = include_str!("../../../routing-proxy.json");
const READ_TIMEOUT: Duration = Duration::from_millis(1_000);
const STATS_BODY_LIMIT: usize = 16_384;
const LARGEST_SAFE_INTEGER: u64 = (1 << 53) - 1;

#[derive(Clone)]
pub struct EnvoyRoutingProxy {
    readiness: SocketAddr,
    stats: SocketAddr,
    stats_path: String,
    sds_updates: Vec<String>,
}

#[derive(Deserialize)]
struct RoutingProxyNames {
    direct_tls_sds_resources: Vec<String>,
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
        EnvoyRoutingProxy::at(
            SocketAddr::new(Ipv4Addr::LOCALHOST.into(), READINESS_PORT),
            SocketAddr::new(Ipv4Addr::LOCALHOST.into(), STATS_PORT),
        )
    }

    pub fn at(readiness: SocketAddr, stats: SocketAddr) -> EnvoyRoutingProxy {
        let names: RoutingProxyNames = match serde_json::from_str(ROUTING_PROXY) {
            Ok(names) => names,
            Err(error) => panic!("the embedded routing-proxy.json does not parse: {error}"),
        };
        let sds_updates: Vec<String> = names
            .direct_tls_sds_resources
            .iter()
            .map(|resource| format!("sds.{resource}.update_success"))
            .collect();
        let alternatives: Vec<String> = sds_updates
            .iter()
            .map(|update| update.replace('.', "\\."))
            .collect();
        EnvoyRoutingProxy {
            readiness,
            stats,
            stats_path: format!("/stats?format=json&filter=^({})$", alternatives.join("|")),
            sds_updates,
        }
    }

    async fn get(address: SocketAddr, path: &str, limit: usize) -> Result<Answer, ReadError> {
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

fn both_updated(body: &[u8], sds_updates: &[String]) -> bool {
    let Ok(parsed) = serde_json::from_slice::<Stats>(body) else {
        return false;
    };
    let mut seen: Vec<&String> = Vec::new();
    for stat in &parsed.stats {
        let (Some(name), Some(value)) = (
            stat.get("name").and_then(serde_json::Value::as_str),
            stat.get("value").and_then(serde_json::Value::as_u64),
        ) else {
            return false;
        };
        let Some(required) = sds_updates.iter().find(|required| *required == name) else {
            return false;
        };
        if value == 0 || value > LARGEST_SAFE_INTEGER || seen.contains(&required) {
            return false;
        }
        seen.push(required);
    }
    seen.len() == sds_updates.len()
}

impl RoutingProxyPort for EnvoyRoutingProxy {
    async fn readiness(&self) -> Result<ProxyReadiness, RuntimeFailure> {
        let answer = EnvoyRoutingProxy::get(self.readiness, READINESS_PATH, STATS_BODY_LIMIT)
            .await
            .map_err(|error| RuntimeFailure::RoutingProxyNotReady(Cause::of(&error)))?;
        Ok(if answer.status == StatusCode::OK {
            ProxyReadiness::Ready
        } else {
            ProxyReadiness::NotReady
        })
    }

    async fn sds_state(&self) -> Result<SdsState, RuntimeFailure> {
        let answer = EnvoyRoutingProxy::get(self.stats, &self.stats_path, STATS_BODY_LIMIT)
            .await
            .map_err(|error| RuntimeFailure::RoutingProxyNotReady(Cause::of(&error)))?;
        Ok(
            if answer.status.is_success() && both_updated(&answer.body, &self.sds_updates) {
                SdsState::BothUpdated
            } else {
                SdsState::NotUpdated
            },
        )
    }
}
