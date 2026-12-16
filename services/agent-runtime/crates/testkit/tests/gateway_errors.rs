use std::net::{Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};

use prost::Message;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_grpc::tetral::provider_gateway::v1::provider_gateway_service_server::{
    ProviderGatewayService, ProviderGatewayServiceServer,
};
use tetral_runtime_kernel::{Scope, race};
use tetral_runtime_ports::gateway_client::{
    CredentialRefusal, EncodedProviderRequest, GatewayClientError, GrpcGatewayClient,
    LimitsFailure, ProviderEvents, ProviderStreams,
};
use tetral_runtime_ports::peer_channel::{Peer, PeerChannel};
use tetral_runtime_ports::token::RoleTokens;
use tetral_runtime_ports::transport::gateway_message_bounds;
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_protocol::tetral::provider_gateway::v1::provider_stream_event;
use tetral_runtime_testkit::role_keys::shared_keys;
use tetral_runtime_testkit::sized_messages::padded;
use tetral_runtime_testkit::{TestClock, run};
use tokio::net::TcpListener;
use tonic::codegen::tokio_stream::{self, Stream};
use tonic::{Code, Request, Response, Status};

type Events = Pin<Box<dyn Stream<Item = Result<gateway::ProviderStreamEvent, Status>> + Send>>;

#[derive(Clone, Default)]
struct AnsweringGateway {
    received: Arc<Mutex<Vec<String>>>,
    sized: Arc<Mutex<Vec<usize>>>,
}

fn status_of(request_id: &str) -> Option<Status> {
    let (when, code) = request_id.split_once(':')?;
    let code = Code::from_i32(code.parse().ok()?);
    (when == "refuse" || when == "midstream")
        .then(|| Status::new(code, "the test's Gateway status"))
}

#[tonic::async_trait]
impl ProviderGatewayService for AnsweringGateway {
    type StreamProviderRequestStream = Events;

    async fn stream_provider_request(
        &self,
        request: Request<gateway::ProviderRequest>,
    ) -> Result<Response<Events>, Status> {
        let request = request.into_inner();
        if request.request_id == "sized" {
            self.sized
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(request.encoded_len());
        }
        let request_id = request.request_id;
        self.received
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request_id.clone());
        let status = status_of(&request_id);
        if request_id.starts_with("refuse:") {
            return Err(status.unwrap_or_else(|| Status::unknown("the test's Gateway status")));
        }
        let event_of = request_id
            .strip_prefix("event-of:")
            .and_then(|bytes| bytes.parse::<usize>().ok());
        let first = Ok(match event_of {
            Some(bytes) => padded(bytes, |text| gateway::ProviderStreamEvent {
                payload: Some(provider_stream_event::Payload::TextComplete(
                    gateway::ProviderTextCompletePayload {
                        text,
                        ..Default::default()
                    },
                )),
                ..Default::default()
            }),
            None => gateway::ProviderStreamEvent::default(),
        });
        let events: Vec<Result<gateway::ProviderStreamEvent, Status>> = match status {
            Some(status) => vec![first, Err(status)],
            None => vec![first],
        };
        Ok(Response::new(Box::pin(tokio_stream::iter(events))))
    }

    async fn describe_model_limits(
        &self,
        request: Request<gateway::DescribeModelLimitsRequest>,
    ) -> Result<Response<gateway::DescribeModelLimitsResponse>, Status> {
        let model = request.into_inner().model.unwrap_or_default().model_id;
        match model.split_once(':') {
            Some(("refuse", reason)) => Err(Status::failed_precondition(reason)),
            Some(("status", code)) => Err(Status::new(
                Code::from_i32(code.parse().unwrap_or_default()),
                "the test's Gateway status",
            )),
            _ => Ok(Response::new(gateway::DescribeModelLimitsResponse {
                context_window_tokens: 272_000,
                input_limit_tokens: Some(240_000),
                output_token_limit: 128_000,
                native_context_window_tokens: 1_050_000,
            })),
        }
    }
}

async fn serve(gateway: AnsweringGateway, scope: &Scope) -> SocketAddr {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("the test Gateway binds a local port");
    let address = listener
        .local_addr()
        .expect("the test Gateway's port is known");
    let signal = scope.signal();
    drop(scope.spawn(async move {
        let stopped = async move {
            let _ = race(&signal, std::future::pending::<()>()).await;
        };
        let _ = tonic::transport::Server::builder()
            .serve_with_incoming_shutdown(
                ProviderGatewayServiceServer::new(gateway).max_decoding_message_size(usize::MAX),
                tonic::transport::server::TcpIncoming::from(listener),
                stopped,
            )
            .await;
    }));
    address
}

fn request(request_id: &str) -> gateway::ProviderRequest {
    gateway::ProviderRequest {
        request_id: request_id.to_owned(),
        ..Default::default()
    }
}

async fn ended(
    client: &GrpcGatewayClient<RoleTokens>,
    request: gateway::ProviderRequest,
) -> Result<usize, GatewayClientError> {
    let encoded = EncodedProviderRequest::of(&request)?;
    let mut events = client.stream_provider_request(encoded).await?;
    let mut count = 0;
    while let Some(event) = events.next().await {
        event?;
        count += 1;
    }
    Ok(count)
}

fn classes(error: GatewayClientError) -> (&'static str, bool, bool) {
    (error.code(), error.retryable(), error.fatal())
}

#[test]
fn each_gateway_status_takes_the_class_of_its_failure_and_a_request_or_an_event_passes_at_its_bound_and_is_a_protocol_error_one_byte_over()
 {
    run(TestClock::RealOnOneThread, async {
        let scope = Scope::root();
        let gateway = AnsweringGateway::default();
        let address = serve(gateway.clone(), &scope).await;
        let client = GrpcGatewayClient::new(
            PeerChannel::open(
                &scope.spawner(),
                Peer::ProviderGateway,
                &format!("dns:///{address}"),
            )
            .expect("the test address is a target"),
            shared_keys().runtime_tokens(),
        );
        let bounds = gateway_message_bounds();
        let sized = |bytes: usize| {
            padded(bytes, |text| gateway::ProviderRequest {
                request_id: "sized".to_owned(),
                model_request_id: text,
                ..Default::default()
            })
        };
        let refused = |code: Code| format!("refuse:{}", code as i32);
        let midstream = |code: Code| format!("midstream:{}", code as i32);
        let mut seen = vec![
            (
                "a request of the bound",
                ended(&client, sized(bounds.send)).await.map_err(classes),
            ),
            (
                "a request one byte above the bound",
                ended(&client, sized(bounds.send + 1))
                    .await
                    .map_err(classes),
            ),
        ];
        for (name, request_id) in [
            ("a legal request", "legal".to_owned()),
            ("invalid argument", refused(Code::InvalidArgument)),
            ("capacity", refused(Code::ResourceExhausted)),
            ("unavailable", refused(Code::Unavailable)),
            ("past its deadline", refused(Code::DeadlineExceeded)),
            ("cancelled", refused(Code::Cancelled)),
            ("internal", refused(Code::Internal)),
            ("permission denied", refused(Code::PermissionDenied)),
            ("internal in the stream", midstream(Code::Internal)),
            ("unavailable in the stream", midstream(Code::Unavailable)),
            (
                "an event of the bound",
                format!("event-of:{}", bounds.receive),
            ),
            (
                "an event one byte above the bound",
                format!("event-of:{}", bounds.receive + 1),
            ),
            ("a legal request after them", "legal".to_owned()),
        ] {
            seen.push((
                name,
                ended(&client, request(&request_id)).await.map_err(classes),
            ));
        }
        let received = gateway
            .received
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let sized = gateway
            .sized
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        scope.close().await;
        let protocol = Err(("gateway_protocol_error", false, true));
        let unavailable = Err(("gateway_unavailable", true, false));
        assert_eq!(
            ((bounds.send, bounds.receive), seen, sized, received.len()),
            (
                (64 << 20, 32 << 20),
                vec![
                    ("a request of the bound", Ok(1)),
                    ("a request one byte above the bound", protocol),
                    ("a legal request", Ok(1)),
                    ("invalid argument", protocol),
                    ("capacity", unavailable),
                    ("unavailable", unavailable),
                    ("past its deadline", unavailable),
                    ("cancelled", Err(("gateway_cancelled", false, false))),
                    ("internal", Err(("gateway_stream_error", false, true))),
                    (
                        "permission denied",
                        Err(("gateway_stream_error", false, false))
                    ),
                    (
                        "internal in the stream",
                        Err(("gateway_stream_error", false, true))
                    ),
                    ("unavailable in the stream", unavailable),
                    ("an event of the bound", Ok(1)),
                    ("an event one byte above the bound", protocol),
                    ("a legal request after them", Ok(1)),
                ],
                vec![bounds.send],
                14,
            )
        );
    });
}

fn limits_of(model: &str) -> gateway::DescribeModelLimitsRequest {
    gateway::DescribeModelLimitsRequest {
        request_kind: gateway::ProviderRequestKind::CompactionSummary.into(),
        model: Some(gateway::ModelRef {
            provider_id: "openai".to_owned(),
            model_id: model.to_owned(),
            variant: String::new(),
        }),
        ..Default::default()
    }
}

#[test]
fn a_refusal_of_model_limits_for_want_of_a_credential_keeps_its_reason_and_every_other_status_is_a_failure_of_its_class()
 {
    run(TestClock::RealOnOneThread, async {
        let scope = Scope::root();
        let address = serve(AnsweringGateway::default(), &scope).await;
        let client = GrpcGatewayClient::new(
            PeerChannel::open(
                &scope.spawner(),
                Peer::ProviderGateway,
                &format!("dns:///{address}"),
            )
            .expect("the test address is a target"),
            shared_keys().runtime_tokens(),
        );
        let mut seen = Vec::new();
        for model in [
            "gpt-6",
            "refuse:credential_required",
            "refuse:credential_unavailable",
            "refuse:provider_unavailable",
            "refuse:platform_keys_exhausted",
            "refuse:credential_required ",
            &format!("status:{}", Code::PermissionDenied as i32),
            &format!("status:{}", Code::Unavailable as i32),
        ] {
            let described = client.describe_model_limits(limits_of(model)).await;
            seen.push((
                model.to_owned(),
                described.map(|limits| (limits.context_window_tokens, limits.input_limit_tokens)),
            ));
        }
        scope.close().await;
        let refused = |refusal| Err(LimitsFailure::Refused(refusal));
        assert_eq!(
            (
                seen,
                [
                    CredentialRefusal::CredentialRequired,
                    CredentialRefusal::CredentialUnavailable,
                    CredentialRefusal::ProviderUnavailable,
                ]
                .map(CredentialRefusal::reason),
            ),
            (
                vec![
                    ("gpt-6".to_owned(), Ok((272_000, Some(240_000)))),
                    (
                        "refuse:credential_required".to_owned(),
                        refused(CredentialRefusal::CredentialRequired)
                    ),
                    (
                        "refuse:credential_unavailable".to_owned(),
                        refused(CredentialRefusal::CredentialUnavailable)
                    ),
                    (
                        "refuse:provider_unavailable".to_owned(),
                        refused(CredentialRefusal::ProviderUnavailable)
                    ),
                    (
                        "refuse:platform_keys_exhausted".to_owned(),
                        Err(LimitsFailure::Failed(GatewayClientError::Stream(
                            GrpcCode::FailedPrecondition
                        )))
                    ),
                    (
                        "refuse:credential_required ".to_owned(),
                        Err(LimitsFailure::Failed(GatewayClientError::Stream(
                            GrpcCode::FailedPrecondition
                        )))
                    ),
                    (
                        format!("status:{}", Code::PermissionDenied as i32),
                        Err(LimitsFailure::Failed(GatewayClientError::Stream(
                            GrpcCode::PermissionDenied
                        )))
                    ),
                    (
                        format!("status:{}", Code::Unavailable as i32),
                        Err(LimitsFailure::Failed(GatewayClientError::Unavailable(
                            GrpcCode::Unavailable
                        )))
                    ),
                ],
                [
                    "credential_required",
                    "credential_unavailable",
                    "provider_unavailable"
                ],
            )
        );
    });
}

#[derive(Debug, Default)]
struct CountedRequest {
    request: gateway::ProviderRequest,
    encodings: std::sync::atomic::AtomicUsize,
}

impl prost::Message for CountedRequest {
    fn encode_raw(&self, buffer: &mut impl bytes::BufMut) {
        self.encodings
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.request.encode_raw(buffer);
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: prost::encoding::WireType,
        buffer: &mut impl bytes::Buf,
        context: prost::encoding::DecodeContext,
    ) -> Result<(), prost::DecodeError> {
        self.request.merge_field(tag, wire_type, buffer, context)
    }

    fn encoded_len(&self) -> usize {
        self.request.encoded_len()
    }

    fn clear(&mut self) {
        self.request.clear();
    }
}

#[test]
fn a_model_request_is_encoded_once_and_those_bytes_are_what_the_gateway_receives() {
    run(TestClock::RealOnOneThread, async {
        let scope = Scope::root();
        let gateway = AnsweringGateway::default();
        let address = serve(gateway.clone(), &scope).await;
        let client = GrpcGatewayClient::new(
            PeerChannel::open(
                &scope.spawner(),
                Peer::ProviderGateway,
                &format!("dns:///{address}"),
            )
            .expect("the test address is a target"),
            shared_keys().runtime_tokens(),
        );
        let counted = CountedRequest {
            request: request("counted"),
            ..Default::default()
        };
        let encoded = EncodedProviderRequest::of(&counted).expect("a small request is in bound");
        let bytes = encoded.bytes().to_vec();
        let mut events = client
            .stream_provider_request(encoded)
            .await
            .expect("the test Gateway takes the request");
        while let Some(event) = events.next().await {
            event.expect("the test Gateway's stream ends clean");
        }
        let received = gateway
            .received
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        scope.close().await;
        assert_eq!(
            (
                counted.encodings.load(std::sync::atomic::Ordering::SeqCst),
                bytes == prost::Message::encode_to_vec(&request("counted")),
                received,
            ),
            (1, true, vec!["counted".to_owned()])
        );
    });
}
