use std::net::{Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};

use tetral_runtime_grpc::tetral::provider_gateway::v1::provider_gateway_service_server::{
    ProviderGatewayService, ProviderGatewayServiceServer,
};
use tetral_runtime_kernel::{Scope, race};
use tetral_runtime_ports::gateway_client::{
    EncodedProviderRequest, GatewayClientError, GrpcGatewayClient, ProviderEvents, ProviderStreams,
};
use tetral_runtime_ports::token::RoleTokens;
use tetral_runtime_ports::transport::{gateway_message_bounds, internal_channel};
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_protocol::tetral::provider_gateway::v1::provider_stream_event;
use tetral_runtime_testkit::role_keys::shared_keys;
use tetral_runtime_testkit::{TestClock, run};
use tokio::net::TcpListener;
use tonic::codegen::tokio_stream::{self, Stream};
use tonic::{Code, Request, Response, Status};

type Events = Pin<Box<dyn Stream<Item = Result<gateway::ProviderStreamEvent, Status>> + Send>>;

#[derive(Clone, Default)]
struct AnsweringGateway {
    received: Arc<Mutex<Vec<String>>>,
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
        let request_id = request.into_inner().request_id;
        self.received
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request_id.clone());
        let status = status_of(&request_id);
        if request_id.starts_with("refuse:") {
            return Err(status.unwrap_or_else(|| Status::unknown("the test's Gateway status")));
        }
        let first = Ok(if request_id == "oversize-event" {
            gateway::ProviderStreamEvent {
                payload: Some(provider_stream_event::Payload::TextComplete(
                    gateway::ProviderTextCompletePayload {
                        text: "x".repeat(gateway_message_bounds().receive),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            }
        } else {
            gateway::ProviderStreamEvent::default()
        });
        let events: Vec<Result<gateway::ProviderStreamEvent, Status>> = match status {
            Some(status) => vec![first, Err(status)],
            None => vec![first],
        };
        Ok(Response::new(Box::pin(tokio_stream::iter(events))))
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
                ProviderGatewayServiceServer::new(gateway),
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
fn each_gateway_status_takes_the_class_of_its_failure_and_a_request_above_the_bound_is_a_protocol_error_that_never_leaves()
 {
    run(TestClock::RealOnOneThread, async {
        let scope = Scope::root();
        let gateway = AnsweringGateway::default();
        let address = serve(gateway.clone(), &scope).await;
        let client = GrpcGatewayClient::new(
            internal_channel(&format!("dns:///{address}")).expect("the test address is a target"),
            shared_keys().runtime_tokens(),
        );
        let oversize = gateway::ProviderRequest {
            request_id: "oversize".to_owned(),
            model_request_id: "x".repeat(gateway_message_bounds().send),
            ..Default::default()
        };
        let refused = |code: Code| format!("refuse:{}", code as i32);
        let midstream = |code: Code| format!("midstream:{}", code as i32);
        let mut seen = vec![("oversize", ended(&client, oversize).await.map_err(classes))];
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
            ("an event above the bound", "oversize-event".to_owned()),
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
        scope.close().await;
        let protocol = Err(("gateway_protocol_error", false, true));
        let unavailable = Err(("gateway_unavailable", true, false));
        assert_eq!(
            (
                seen,
                received.contains(&"oversize".to_owned()),
                received.len()
            ),
            (
                vec![
                    ("oversize", protocol),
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
                    ("an event above the bound", protocol),
                    ("a legal request after them", Ok(1)),
                ],
                false,
                12,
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
            internal_channel(&format!("dns:///{address}")).expect("the test address is a target"),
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
