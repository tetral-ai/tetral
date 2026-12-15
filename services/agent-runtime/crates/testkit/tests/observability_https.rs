use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

use opentelemetry_proto::tonic::collector::trace::v1::trace_service_server::{
    TraceService, TraceServiceServer,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use tetral_runtime_testkit::{TestClock, run};
use tokio::sync::{mpsc, oneshot};
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Identity, Server, ServerTlsConfig};
use tonic::{Request, Response, Status};

const BUDGET: Duration = Duration::from_secs(20);

const CALLERS: [&[&str]; 2] = [&[], &["--from-task"]];

const START_ERROR: &str = "Error: Start(SpanExport(";

struct Receiver {
    names: mpsc::UnboundedSender<String>,
}

#[tonic::async_trait]
impl TraceService for Receiver {
    async fn export(
        &self,
        request: Request<ExportTraceServiceRequest>,
    ) -> Result<Response<ExportTraceServiceResponse>, Status> {
        for resource in &request.get_ref().resource_spans {
            for scope in &resource.scope_spans {
                for span in &scope.spans {
                    let _ = self.names.send(span.name.clone());
                }
            }
        }
        Ok(Response::new(ExportTraceServiceResponse::default()))
    }
}

struct Authority {
    trusted: PathBuf,
    identity: Identity,
}

fn authority(directory: &PathBuf) -> Authority {
    let mut root = CertificateParams::new(Vec::<String>::new()).expect("the root parameters");
    root.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let root_key = KeyPair::generate().expect("a root key");
    let root_certificate = root.self_signed(&root_key).expect("the root certificate");
    let issuer = Issuer::new(root, root_key);
    let server_key = KeyPair::generate().expect("a server key");
    let server_certificate = CertificateParams::new(vec!["localhost".to_owned()])
        .expect("the server parameters")
        .signed_by(&server_key, &issuer)
        .expect("the server certificate");
    fs::create_dir_all(directory).expect("the certificate directory is created");
    let trusted = directory.join("trusted.pem");
    fs::write(&trusted, root_certificate.pem()).expect("the trusted root is written");
    Authority {
        trusted,
        identity: Identity::from_pem(server_certificate.pem(), server_key.serialize_pem()),
    }
}

#[test]
fn an_https_collector_that_the_platform_trusts_receives_the_span_of_each_caller() {
    run(TestClock::Real, async {
        let directory = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join("observability-https")
            .join(std::process::id().to_string());
        let authority = authority(&directory);
        let incoming = TcpIncoming::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .expect("a loopback port binds");
        let port = incoming.local_addr().expect("the bound port").port();
        let (names, mut received) = mpsc::unbounded_channel();
        let (stop, stopped) = oneshot::channel::<()>();
        let server = Server::builder()
            .tls_config(ServerTlsConfig::new().identity(authority.identity))
            .expect("the server takes the TLS identity")
            .serve_with_incoming_shutdown(
                TraceServiceServer::new(Receiver { names }),
                incoming,
                async move {
                    let _ = stopped.await;
                },
            );
        tokio::spawn(server);
        let mut results = Vec::new();
        for caller in CALLERS {
            let trusted = authority.trusted.clone();
            let probe = tokio::task::spawn_blocking(move || {
                Command::new(env!("CARGO_BIN_EXE_observability-export-probe"))
                    .args(caller)
                    .env_clear()
                    .env("SSL_CERT_FILE", trusted)
                    .env(
                        "OTEL_EXPORTER_OTLP_ENDPOINT",
                        format!("https://localhost:{port}"),
                    )
                    .env("TETRAL_TRACE_SAMPLE_RATIO", "1")
                    .output()
                    .expect("the probe starts")
            })
            .await
            .expect("the probe's wait ends");
            let name = tokio::time::timeout(BUDGET, received.recv())
                .await
                .ok()
                .flatten();
            results.push((
                caller,
                probe.status.success(),
                name,
                String::from_utf8_lossy(&probe.stderr).into_owned(),
            ));
        }
        let _ = stop.send(());
        let _ = fs::remove_dir_all(&directory);
        let span = Some("probe.export".to_owned());
        assert!(
            results
                .iter()
                .all(|(_, started, name, _)| *started && *name == span),
            "{results:#?}"
        );
    });
}

#[test]
fn a_start_fails_for_each_caller_when_the_span_exporter_cannot_be_built_and_succeeds_when_it_can() {
    let directory = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("observability-untrusted")
        .join(std::process::id().to_string());
    let roots = directory.join("roots");
    fs::create_dir_all(&roots).expect("the empty root directory is created");
    let empty = directory.join("empty.pem");
    fs::write(&empty, "").expect("the empty root file is written");
    let start = |caller: &[&str], endpoint: &str| {
        let output = Command::new(env!("CARGO_BIN_EXE_observability-export-probe"))
            .args(caller)
            .env_clear()
            .env("SSL_CERT_FILE", &empty)
            .env("SSL_CERT_DIR", &roots)
            .env("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint)
            .env("TETRAL_TRACE_SAMPLE_RATIO", "0")
            .output()
            .expect("the probe starts");
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        (
            output.status.code(),
            stderr.starts_with(START_ERROR),
            stderr,
        )
    };
    let mut results = Vec::new();
    for caller in CALLERS {
        results.push((
            caller,
            start(caller, "https://localhost:4317"),
            start(caller, "http://127.0.0.1:4317"),
        ));
    }
    let _ = fs::remove_dir_all(&directory);
    assert!(
        results
            .iter()
            .all(|(_, untrusted, plain)| (untrusted.0, untrusted.1, plain.0)
                == (Some(1), true, Some(0))),
        "{results:#?}"
    );
}
