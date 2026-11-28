use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use http::{Method, Request, Uri, header};
use http_body_util::Full;
use rustls::{ClientConfig, RootCertStore};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, ServerName};
use serde::{Deserialize, Serialize};
use tetral_observability::Cause;
use tetral_runtime_core::answers::TokenReviewAnswer;
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::ids::BearerToken;
use tetral_runtime_core::ports::TokenPort;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use crate::http1::exchange;

const TOKEN_REVIEW_PATH: &str = "/apis/authentication.k8s.io/v1/tokenreviews";
const JOB_RUNNER_AUDIENCE: &str = "tetral-internal-grpc";
const HTTPS_PORT: u16 = 443;

#[derive(Clone)]
pub struct KubernetesTokenPort {
    outbound_token_path: PathBuf,
    reviewer_token_path: PathBuf,
    api_ca_cert_path: PathBuf,
    api_server: Uri,
}

#[derive(Debug, thiserror::Error)]
enum ReviewError {
    #[error("the API server address is not an https URL with a host")]
    Address,
    #[error("the reviewer token cannot be read")]
    ReviewerToken,
    #[error("the API server's CA certificate cannot be read: {0}")]
    Certificate(String),
    #[error("the connection to the API server failed: {0}")]
    Connect(std::io::Error),
    #[error("the review answered HTTP {0}")]
    Status(u16),
    #[error("the review answer does not parse: {0}")]
    Answer(serde_json::Error),
    #[error(transparent)]
    Exchange(#[from] crate::http1::ExchangeError),
    #[error("the review request cannot be built: {0}")]
    Request(http::Error),
}

#[derive(Debug, thiserror::Error)]
enum TokenError {
    #[error("the token file cannot be read: {0}")]
    Read(std::io::Error),
    #[error("the token file is empty or holds whitespace")]
    Shape,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ReviewRequest<'a> {
    api_version: &'static str,
    kind: &'static str,
    spec: ReviewSpec<'a>,
}

#[derive(Serialize)]
struct ReviewSpec<'a> {
    token: &'a str,
    audiences: [&'static str; 1],
}

#[derive(Deserialize, Default)]
struct ReviewAnswer {
    #[serde(default)]
    status: ReviewStatus,
}

#[derive(Deserialize, Default)]
struct ReviewStatus {
    #[serde(default)]
    authenticated: bool,
    #[serde(default)]
    audiences: Vec<String>,
    #[serde(default)]
    user: ReviewUser,
}

#[derive(Deserialize, Default)]
struct ReviewUser {
    #[serde(default)]
    username: String,
}

async fn read_token(path: &PathBuf) -> Result<String, TokenError> {
    let text = tokio::fs::read_to_string(path)
        .await
        .map_err(TokenError::Read)?;
    let token = text.trim();
    if token.is_empty() || token.chars().any(char::is_whitespace) {
        return Err(TokenError::Shape);
    }
    Ok(token.to_owned())
}

impl KubernetesTokenPort {
    pub fn new(
        outbound_token_path: PathBuf,
        reviewer_token_path: PathBuf,
        api_ca_cert_path: PathBuf,
        api_server: &str,
    ) -> Result<KubernetesTokenPort, RuntimeFailure> {
        let api_server: Uri = api_server.trim_end_matches('/').parse().map_err(|_| {
            RuntimeFailure::TokenReviewUnavailable(Cause::of(&ReviewError::Address))
        })?;
        if api_server.scheme_str() != Some("https") || api_server.host().is_none() {
            return Err(RuntimeFailure::TokenReviewUnavailable(Cause::of(
                &ReviewError::Address,
            )));
        }
        Ok(KubernetesTokenPort {
            outbound_token_path,
            reviewer_token_path,
            api_ca_cert_path,
            api_server,
        })
    }

    async fn connector(&self) -> Result<TlsConnector, ReviewError> {
        let pem = tokio::fs::read(&self.api_ca_cert_path)
            .await
            .map_err(|error| ReviewError::Certificate(error.to_string()))?;
        let mut roots = RootCertStore::empty();
        for certificate in CertificateDer::pem_slice_iter(&pem) {
            let certificate =
                certificate.map_err(|error| ReviewError::Certificate(error.to_string()))?;
            roots
                .add(certificate)
                .map_err(|error| ReviewError::Certificate(error.to_string()))?;
        }
        if roots.is_empty() {
            return Err(ReviewError::Certificate("no certificate".to_owned()));
        }
        let config =
            ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()
                .map_err(|error| ReviewError::Certificate(error.to_string()))?
                .with_root_certificates(roots)
                .with_no_client_auth();
        Ok(TlsConnector::from(Arc::new(config)))
    }

    async fn material(&self) -> Result<(), ReviewError> {
        read_token(&self.reviewer_token_path)
            .await
            .map_err(|_| ReviewError::ReviewerToken)?;
        let certificate = tokio::fs::read_to_string(&self.api_ca_cert_path)
            .await
            .map_err(|error| ReviewError::Certificate(error.to_string()))?;
        if certificate.trim().is_empty() {
            return Err(ReviewError::Certificate("the file is empty".to_owned()));
        }
        Ok(())
    }

    async fn review_once(&self, token: &str) -> Result<TokenReviewAnswer, ReviewError> {
        let reviewer = read_token(&self.reviewer_token_path)
            .await
            .map_err(|_| ReviewError::ReviewerToken)?;
        let Some(host) = self.api_server.host() else {
            return Err(ReviewError::Address);
        };
        let host = host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_owned();
        let port = self.api_server.port_u16().unwrap_or(HTTPS_PORT);
        let prefix = self.api_server.path().trim_end_matches('/');
        let connector = self.connector().await?;
        let server_name = ServerName::try_from(host.clone()).map_err(|_| ReviewError::Address)?;
        let tcp = TcpStream::connect((host.as_str(), port))
            .await
            .map_err(ReviewError::Connect)?;
        let tls = connector
            .connect(server_name, tcp)
            .await
            .map_err(ReviewError::Connect)?;
        let body = match serde_json::to_vec(&ReviewRequest {
            api_version: "authentication.k8s.io/v1",
            kind: "TokenReview",
            spec: ReviewSpec {
                token,
                audiences: [JOB_RUNNER_AUDIENCE],
            },
        }) {
            Ok(body) => body,
            Err(error) => panic!("a TokenReview request does not serialize: {error}"),
        };
        let authority = match self.api_server.port_u16() {
            Some(port) => format!("{host}:{port}"),
            None => host.clone(),
        };
        let request = Request::builder()
            .method(Method::POST)
            .uri(format!("{prefix}{TOKEN_REVIEW_PATH}"))
            .header(header::HOST, authority)
            .header(header::AUTHORIZATION, format!("bearer {reviewer}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Full::new(Bytes::from(body)))
            .map_err(ReviewError::Request)?;
        let answer = exchange(tls, request, usize::MAX).await?;
        if !answer.status.is_success() {
            return Err(ReviewError::Status(answer.status.as_u16()));
        }
        let parsed: ReviewAnswer =
            serde_json::from_slice(&answer.body).map_err(ReviewError::Answer)?;
        if !parsed.status.authenticated {
            return Ok(TokenReviewAnswer::NotAuthenticated);
        }
        Ok(TokenReviewAnswer::Authenticated {
            username: parsed.status.user.username,
            audiences: parsed.status.audiences,
        })
    }
}

impl TokenPort for KubernetesTokenPort {
    async fn outbound_token(&self) -> Result<BearerToken, RuntimeFailure> {
        read_token(&self.outbound_token_path)
            .await
            .map(BearerToken)
            .map_err(|error| RuntimeFailure::OutboundTokenUnreadable(Cause::of(&error)))
    }

    async fn review_material(&self) -> Result<(), RuntimeFailure> {
        self.material()
            .await
            .map_err(|error| RuntimeFailure::TokenReviewUnavailable(Cause::of(&error)))
    }

    async fn review(&self, token: BearerToken) -> Result<TokenReviewAnswer, RuntimeFailure> {
        self.review_once(&token.0)
            .await
            .map_err(|error| RuntimeFailure::TokenReviewUnavailable(Cause::of(&error)))
    }
}
