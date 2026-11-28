use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use tetral_runtime_core::answers::{ProxyReadiness, SdsState};
use tetral_runtime_core::ports::RoutingProxyPort;
use tetral_runtime_ports::routing_proxy::EnvoyRoutingProxy;
use tetral_runtime_testkit::{TestClock, run};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const ROUTING_PROXY: &str = include_str!("../../../routing-proxy.json");

struct Answering {
    address: SocketAddr,
    paths: Arc<Mutex<Vec<String>>>,
}

async fn answering(status: &'static str, body: String) -> Answering {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("the test binds a local port");
    let address = listener.local_addr().expect("a bound port has an address");
    let paths = Arc::new(Mutex::new(Vec::new()));
    let seen = paths.clone();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut request = Vec::new();
            let mut buffer = [0_u8; 1024];
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                match stream.read(&mut buffer).await {
                    Ok(0) | Err(_) => break,
                    Ok(read) => request.extend_from_slice(&buffer[..read]),
                }
            }
            let line = String::from_utf8_lossy(&request);
            let path = line.split(' ').nth(1).unwrap_or_default().to_owned();
            seen.lock().expect("the paths are not poisoned").push(path);
            let answer = format!(
                "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(answer.as_bytes()).await;
            let _ = stream.shutdown().await;
        }
    });
    Answering { address, paths }
}

fn updates() -> Vec<String> {
    let names: Value = serde_json::from_str(ROUTING_PROXY).expect("routing-proxy.json parses");
    names["direct_tls_sds_resources"]
        .as_array()
        .expect("the file lists the SDS resources")
        .iter()
        .map(|resource| {
            format!(
                "sds.{}.update_success",
                resource.as_str().expect("a resource is named")
            )
        })
        .collect()
}

fn stats(values: &[(&str, u64)]) -> String {
    json!({"stats": values.iter().map(|(name, value)| json!({"name": name, "value": value})).collect::<Vec<_>>()})
        .to_string()
}

#[test]
fn the_routing_proxy_port_reads_readiness_and_the_updates_of_the_two_named_sds_resources() {
    run(TestClock::Real, async {
        let updates = updates();
        let (leaf, validation) = (updates[0].as_str(), updates[1].as_str());
        let cases: Vec<(&str, &'static str, &'static str, String)> = vec![
            (
                "both updated",
                "200 OK",
                "200 OK",
                stats(&[(leaf, 1), (validation, 2)]),
            ),
            ("one missing", "200 OK", "200 OK", stats(&[(leaf, 1)])),
            (
                "one never updated",
                "200 OK",
                "200 OK",
                stats(&[(leaf, 1), (validation, 0)]),
            ),
            (
                "stats refused",
                "503 Service Unavailable",
                "503 Service Unavailable",
                stats(&[(leaf, 1), (validation, 1)]),
            ),
            (
                "ready without content",
                "204 No Content",
                "203 Non-Authoritative Information",
                stats(&[(leaf, 1), (validation, 1)]),
            ),
        ];
        let mut got = Vec::new();
        let mut paths = Vec::new();
        for (name, readiness_status, stats_status, body) in cases {
            let readiness = answering(readiness_status, String::new()).await;
            let stats = answering(stats_status, body).await;
            let port = EnvoyRoutingProxy::at(readiness.address, stats.address);
            got.push((
                name,
                port.readiness().await.ok(),
                port.sds_state().await.ok(),
            ));
            paths.extend(readiness.paths.lock().expect("not poisoned").drain(..));
            paths.extend(stats.paths.lock().expect("not poisoned").drain(..));
        }
        assert_eq!(
            got,
            vec![
                (
                    "both updated",
                    Some(ProxyReadiness::Ready),
                    Some(SdsState::BothUpdated)
                ),
                (
                    "one missing",
                    Some(ProxyReadiness::Ready),
                    Some(SdsState::NotUpdated)
                ),
                (
                    "one never updated",
                    Some(ProxyReadiness::Ready),
                    Some(SdsState::NotUpdated)
                ),
                (
                    "stats refused",
                    Some(ProxyReadiness::NotReady),
                    Some(SdsState::NotUpdated)
                ),
                (
                    "ready without content",
                    Some(ProxyReadiness::NotReady),
                    Some(SdsState::BothUpdated)
                ),
            ]
        );
        let filter = format!(
            "/stats?format=json&filter=^({}|{})$",
            leaf.replace('.', "\\."),
            validation.replace('.', "\\.")
        );
        assert_eq!(
            paths,
            ["/healthz/ready", filter.as_str()]
                .into_iter()
                .cycle()
                .take(10)
                .collect::<Vec<_>>()
        );
    });
}
