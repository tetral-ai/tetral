// @generated
/// Generated client implementations.
pub mod agent_runtime_pod_service_client {
    #![allow(
        unused_variables,
        dead_code,
        missing_docs,
        clippy::wildcard_imports,
        clippy::let_unit_value,
    )]
    use tonic::codegen::*;
    use tonic::codegen::http::Uri;
    #[derive(Debug, Clone)]
    pub struct AgentRuntimePodServiceClient<T> {
        inner: tonic::client::Grpc<T>,
    }
    impl AgentRuntimePodServiceClient<tonic::transport::Channel> {
        /// Attempt to create a new client by connecting to a given endpoint.
        pub async fn connect<D>(dst: D) -> Result<Self, tonic::transport::Error>
        where
            D: TryInto<tonic::transport::Endpoint>,
            D::Error: Into<StdError>,
        {
            let conn = tonic::transport::Endpoint::new(dst)?.connect().await?;
            Ok(Self::new(conn))
        }
    }
    impl<T> AgentRuntimePodServiceClient<T>
    where
        T: tonic::client::GrpcService<tonic::body::Body>,
        T::Error: Into<StdError>,
        T::ResponseBody: Body<Data = Bytes> + std::marker::Send + 'static,
        <T::ResponseBody as Body>::Error: Into<StdError> + std::marker::Send,
    {
        pub fn new(inner: T) -> Self {
            let inner = tonic::client::Grpc::new(inner);
            Self { inner }
        }
        pub fn with_origin(inner: T, origin: Uri) -> Self {
            let inner = tonic::client::Grpc::with_origin(inner, origin);
            Self { inner }
        }
        pub fn with_interceptor<F>(
            inner: T,
            interceptor: F,
        ) -> AgentRuntimePodServiceClient<InterceptedService<T, F>>
        where
            F: tonic::service::Interceptor,
            T::ResponseBody: Default,
            T: tonic::codegen::Service<
                http::Request<tonic::body::Body>,
                Response = http::Response<
                    <T as tonic::client::GrpcService<tonic::body::Body>>::ResponseBody,
                >,
            >,
            <T as tonic::codegen::Service<
                http::Request<tonic::body::Body>,
            >>::Error: Into<StdError> + std::marker::Send + std::marker::Sync,
        {
            AgentRuntimePodServiceClient::new(
                InterceptedService::new(inner, interceptor),
            )
        }
        /// Compress requests with the given encoding.
        ///
        /// This requires the server to support it otherwise it might respond with an
        /// error.
        #[must_use]
        pub fn send_compressed(mut self, encoding: CompressionEncoding) -> Self {
            self.inner = self.inner.send_compressed(encoding);
            self
        }
        /// Enable decompressing responses.
        #[must_use]
        pub fn accept_compressed(mut self, encoding: CompressionEncoding) -> Self {
            self.inner = self.inner.accept_compressed(encoding);
            self
        }
        /// Limits the maximum size of a decoded message.
        ///
        /// Default: `4MB`
        #[must_use]
        pub fn max_decoding_message_size(mut self, limit: usize) -> Self {
            self.inner = self.inner.max_decoding_message_size(limit);
            self
        }
        /// Limits the maximum size of an encoded message.
        ///
        /// Default: `usize::MAX`
        #[must_use]
        pub fn max_encoding_message_size(mut self, limit: usize) -> Self {
            self.inner = self.inner.max_encoding_message_size(limit);
            self
        }
        pub async fn recover_thread(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::RecoverThreadRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::RecoverThreadResponse,
            >,
            tonic::Status,
        > {
            self.inner
                .ready()
                .await
                .map_err(|e| {
                    tonic::Status::unknown(
                        format!("Service was not ready: {}", e.into()),
                    )
                })?;
            let codec = tonic_prost::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/tetral.agent_runtime.v1.AgentRuntimePodService/RecoverThread",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_runtime.v1.AgentRuntimePodService",
                        "RecoverThread",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn accept_input(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptInputRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptInputResponse,
            >,
            tonic::Status,
        > {
            self.inner
                .ready()
                .await
                .map_err(|e| {
                    tonic::Status::unknown(
                        format!("Service was not ready: {}", e.into()),
                    )
                })?;
            let codec = tonic_prost::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/tetral.agent_runtime.v1.AgentRuntimePodService/AcceptInput",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_runtime.v1.AgentRuntimePodService",
                        "AcceptInput",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn accept_agent_mail(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptAgentMailRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptAgentMailResponse,
            >,
            tonic::Status,
        > {
            self.inner
                .ready()
                .await
                .map_err(|e| {
                    tonic::Status::unknown(
                        format!("Service was not ready: {}", e.into()),
                    )
                })?;
            let codec = tonic_prost::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/tetral.agent_runtime.v1.AgentRuntimePodService/AcceptAgentMail",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_runtime.v1.AgentRuntimePodService",
                        "AcceptAgentMail",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn accept_task_notification(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptTaskNotificationRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptTaskNotificationResponse,
            >,
            tonic::Status,
        > {
            self.inner
                .ready()
                .await
                .map_err(|e| {
                    tonic::Status::unknown(
                        format!("Service was not ready: {}", e.into()),
                    )
                })?;
            let codec = tonic_prost::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/tetral.agent_runtime.v1.AgentRuntimePodService/AcceptTaskNotification",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_runtime.v1.AgentRuntimePodService",
                        "AcceptTaskNotification",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn accept_non_starting_input(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptNonStartingInputRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptNonStartingInputResponse,
            >,
            tonic::Status,
        > {
            self.inner
                .ready()
                .await
                .map_err(|e| {
                    tonic::Status::unknown(
                        format!("Service was not ready: {}", e.into()),
                    )
                })?;
            let codec = tonic_prost::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/tetral.agent_runtime.v1.AgentRuntimePodService/AcceptNonStartingInput",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_runtime.v1.AgentRuntimePodService",
                        "AcceptNonStartingInput",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn interrupt(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::InterruptRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::InterruptResponse,
            >,
            tonic::Status,
        > {
            self.inner
                .ready()
                .await
                .map_err(|e| {
                    tonic::Status::unknown(
                        format!("Service was not ready: {}", e.into()),
                    )
                })?;
            let codec = tonic_prost::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/tetral.agent_runtime.v1.AgentRuntimePodService/Interrupt",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_runtime.v1.AgentRuntimePodService",
                        "Interrupt",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn resolve_tool_confirmation(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::ResolveToolConfirmationRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::ResolveToolConfirmationResponse,
            >,
            tonic::Status,
        > {
            self.inner
                .ready()
                .await
                .map_err(|e| {
                    tonic::Status::unknown(
                        format!("Service was not ready: {}", e.into()),
                    )
                })?;
            let codec = tonic_prost::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/tetral.agent_runtime.v1.AgentRuntimePodService/ResolveToolConfirmation",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_runtime.v1.AgentRuntimePodService",
                        "ResolveToolConfirmation",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn apply_runtime_config(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::ApplyRuntimeConfigRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::ApplyRuntimeConfigResponse,
            >,
            tonic::Status,
        > {
            self.inner
                .ready()
                .await
                .map_err(|e| {
                    tonic::Status::unknown(
                        format!("Service was not ready: {}", e.into()),
                    )
                })?;
            let codec = tonic_prost::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/tetral.agent_runtime.v1.AgentRuntimePodService/ApplyRuntimeConfig",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_runtime.v1.AgentRuntimePodService",
                        "ApplyRuntimeConfig",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn cleanup_session(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::CleanupSessionRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::CleanupSessionResponse,
            >,
            tonic::Status,
        > {
            self.inner
                .ready()
                .await
                .map_err(|e| {
                    tonic::Status::unknown(
                        format!("Service was not ready: {}", e.into()),
                    )
                })?;
            let codec = tonic_prost::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/tetral.agent_runtime.v1.AgentRuntimePodService/CleanupSession",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_runtime.v1.AgentRuntimePodService",
                        "CleanupSession",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
    }
}
/// Generated server implementations.
pub mod agent_runtime_pod_service_server {
    #![allow(
        unused_variables,
        dead_code,
        missing_docs,
        clippy::wildcard_imports,
        clippy::let_unit_value,
    )]
    use tonic::codegen::*;
    /// Generated trait containing gRPC methods that should be implemented for use with AgentRuntimePodServiceServer.
    #[async_trait]
    pub trait AgentRuntimePodService: std::marker::Send + std::marker::Sync + 'static {
        async fn recover_thread(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::RecoverThreadRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::RecoverThreadResponse,
            >,
            tonic::Status,
        >;
        async fn accept_input(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptInputRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptInputResponse,
            >,
            tonic::Status,
        >;
        async fn accept_agent_mail(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptAgentMailRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptAgentMailResponse,
            >,
            tonic::Status,
        >;
        async fn accept_task_notification(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptTaskNotificationRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptTaskNotificationResponse,
            >,
            tonic::Status,
        >;
        async fn accept_non_starting_input(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptNonStartingInputRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptNonStartingInputResponse,
            >,
            tonic::Status,
        >;
        async fn interrupt(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::InterruptRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::InterruptResponse,
            >,
            tonic::Status,
        >;
        async fn resolve_tool_confirmation(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::ResolveToolConfirmationRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::ResolveToolConfirmationResponse,
            >,
            tonic::Status,
        >;
        async fn apply_runtime_config(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::ApplyRuntimeConfigRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::ApplyRuntimeConfigResponse,
            >,
            tonic::Status,
        >;
        async fn cleanup_session(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::CleanupSessionRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_runtime::v1::CleanupSessionResponse,
            >,
            tonic::Status,
        >;
    }
    #[derive(Debug)]
    pub struct AgentRuntimePodServiceServer<T> {
        inner: Arc<T>,
        accept_compression_encodings: EnabledCompressionEncodings,
        send_compression_encodings: EnabledCompressionEncodings,
        max_decoding_message_size: Option<usize>,
        max_encoding_message_size: Option<usize>,
    }
    impl<T> AgentRuntimePodServiceServer<T> {
        pub fn new(inner: T) -> Self {
            Self::from_arc(Arc::new(inner))
        }
        pub fn from_arc(inner: Arc<T>) -> Self {
            Self {
                inner,
                accept_compression_encodings: Default::default(),
                send_compression_encodings: Default::default(),
                max_decoding_message_size: None,
                max_encoding_message_size: None,
            }
        }
        pub fn with_interceptor<F>(
            inner: T,
            interceptor: F,
        ) -> InterceptedService<Self, F>
        where
            F: tonic::service::Interceptor,
        {
            InterceptedService::new(Self::new(inner), interceptor)
        }
        /// Enable decompressing requests with the given encoding.
        #[must_use]
        pub fn accept_compressed(mut self, encoding: CompressionEncoding) -> Self {
            self.accept_compression_encodings.enable(encoding);
            self
        }
        /// Compress responses with the given encoding, if the client supports it.
        #[must_use]
        pub fn send_compressed(mut self, encoding: CompressionEncoding) -> Self {
            self.send_compression_encodings.enable(encoding);
            self
        }
        /// Limits the maximum size of a decoded message.
        ///
        /// Default: `4MB`
        #[must_use]
        pub fn max_decoding_message_size(mut self, limit: usize) -> Self {
            self.max_decoding_message_size = Some(limit);
            self
        }
        /// Limits the maximum size of an encoded message.
        ///
        /// Default: `usize::MAX`
        #[must_use]
        pub fn max_encoding_message_size(mut self, limit: usize) -> Self {
            self.max_encoding_message_size = Some(limit);
            self
        }
    }
    impl<T, B> tonic::codegen::Service<http::Request<B>>
    for AgentRuntimePodServiceServer<T>
    where
        T: AgentRuntimePodService,
        B: Body + std::marker::Send + 'static,
        B::Error: Into<StdError> + std::marker::Send + 'static,
    {
        type Response = http::Response<tonic::body::Body>;
        type Error = std::convert::Infallible;
        type Future = BoxFuture<Self::Response, Self::Error>;
        fn poll_ready(
            &mut self,
            _cx: &mut Context<'_>,
        ) -> Poll<std::result::Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn call(&mut self, req: http::Request<B>) -> Self::Future {
            match req.uri().path() {
                "/tetral.agent_runtime.v1.AgentRuntimePodService/RecoverThread" => {
                    #[allow(non_camel_case_types)]
                    struct RecoverThreadSvc<T: AgentRuntimePodService>(pub Arc<T>);
                    impl<
                        T: AgentRuntimePodService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_runtime::v1::RecoverThreadRequest,
                    > for RecoverThreadSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_runtime::v1::RecoverThreadResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_runtime::v1::RecoverThreadRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimePodService>::recover_thread(
                                        &inner,
                                        request,
                                    )
                                    .await
                            };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = self.inner.clone();
                    let fut = async move {
                        let method = RecoverThreadSvc(inner);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec)
                            .apply_compression_config(
                                accept_compression_encodings,
                                send_compression_encodings,
                            )
                            .apply_max_message_size_config(
                                max_decoding_message_size,
                                max_encoding_message_size,
                            );
                        let res = grpc.unary(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/tetral.agent_runtime.v1.AgentRuntimePodService/AcceptInput" => {
                    #[allow(non_camel_case_types)]
                    struct AcceptInputSvc<T: AgentRuntimePodService>(pub Arc<T>);
                    impl<
                        T: AgentRuntimePodService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptInputRequest,
                    > for AcceptInputSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptInputResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptInputRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimePodService>::accept_input(&inner, request)
                                    .await
                            };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = self.inner.clone();
                    let fut = async move {
                        let method = AcceptInputSvc(inner);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec)
                            .apply_compression_config(
                                accept_compression_encodings,
                                send_compression_encodings,
                            )
                            .apply_max_message_size_config(
                                max_decoding_message_size,
                                max_encoding_message_size,
                            );
                        let res = grpc.unary(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/tetral.agent_runtime.v1.AgentRuntimePodService/AcceptAgentMail" => {
                    #[allow(non_camel_case_types)]
                    struct AcceptAgentMailSvc<T: AgentRuntimePodService>(pub Arc<T>);
                    impl<
                        T: AgentRuntimePodService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptAgentMailRequest,
                    > for AcceptAgentMailSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptAgentMailResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptAgentMailRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimePodService>::accept_agent_mail(
                                        &inner,
                                        request,
                                    )
                                    .await
                            };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = self.inner.clone();
                    let fut = async move {
                        let method = AcceptAgentMailSvc(inner);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec)
                            .apply_compression_config(
                                accept_compression_encodings,
                                send_compression_encodings,
                            )
                            .apply_max_message_size_config(
                                max_decoding_message_size,
                                max_encoding_message_size,
                            );
                        let res = grpc.unary(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/tetral.agent_runtime.v1.AgentRuntimePodService/AcceptTaskNotification" => {
                    #[allow(non_camel_case_types)]
                    struct AcceptTaskNotificationSvc<T: AgentRuntimePodService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimePodService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptTaskNotificationRequest,
                    > for AcceptTaskNotificationSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptTaskNotificationResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptTaskNotificationRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimePodService>::accept_task_notification(
                                        &inner,
                                        request,
                                    )
                                    .await
                            };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = self.inner.clone();
                    let fut = async move {
                        let method = AcceptTaskNotificationSvc(inner);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec)
                            .apply_compression_config(
                                accept_compression_encodings,
                                send_compression_encodings,
                            )
                            .apply_max_message_size_config(
                                max_decoding_message_size,
                                max_encoding_message_size,
                            );
                        let res = grpc.unary(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/tetral.agent_runtime.v1.AgentRuntimePodService/AcceptNonStartingInput" => {
                    #[allow(non_camel_case_types)]
                    struct AcceptNonStartingInputSvc<T: AgentRuntimePodService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimePodService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptNonStartingInputRequest,
                    > for AcceptNonStartingInputSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptNonStartingInputResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_runtime::v1::AcceptNonStartingInputRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimePodService>::accept_non_starting_input(
                                        &inner,
                                        request,
                                    )
                                    .await
                            };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = self.inner.clone();
                    let fut = async move {
                        let method = AcceptNonStartingInputSvc(inner);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec)
                            .apply_compression_config(
                                accept_compression_encodings,
                                send_compression_encodings,
                            )
                            .apply_max_message_size_config(
                                max_decoding_message_size,
                                max_encoding_message_size,
                            );
                        let res = grpc.unary(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/tetral.agent_runtime.v1.AgentRuntimePodService/Interrupt" => {
                    #[allow(non_camel_case_types)]
                    struct InterruptSvc<T: AgentRuntimePodService>(pub Arc<T>);
                    impl<
                        T: AgentRuntimePodService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_runtime::v1::InterruptRequest,
                    > for InterruptSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_runtime::v1::InterruptResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_runtime::v1::InterruptRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimePodService>::interrupt(&inner, request)
                                    .await
                            };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = self.inner.clone();
                    let fut = async move {
                        let method = InterruptSvc(inner);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec)
                            .apply_compression_config(
                                accept_compression_encodings,
                                send_compression_encodings,
                            )
                            .apply_max_message_size_config(
                                max_decoding_message_size,
                                max_encoding_message_size,
                            );
                        let res = grpc.unary(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/tetral.agent_runtime.v1.AgentRuntimePodService/ResolveToolConfirmation" => {
                    #[allow(non_camel_case_types)]
                    struct ResolveToolConfirmationSvc<T: AgentRuntimePodService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimePodService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_runtime::v1::ResolveToolConfirmationRequest,
                    > for ResolveToolConfirmationSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_runtime::v1::ResolveToolConfirmationResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_runtime::v1::ResolveToolConfirmationRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimePodService>::resolve_tool_confirmation(
                                        &inner,
                                        request,
                                    )
                                    .await
                            };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = self.inner.clone();
                    let fut = async move {
                        let method = ResolveToolConfirmationSvc(inner);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec)
                            .apply_compression_config(
                                accept_compression_encodings,
                                send_compression_encodings,
                            )
                            .apply_max_message_size_config(
                                max_decoding_message_size,
                                max_encoding_message_size,
                            );
                        let res = grpc.unary(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/tetral.agent_runtime.v1.AgentRuntimePodService/ApplyRuntimeConfig" => {
                    #[allow(non_camel_case_types)]
                    struct ApplyRuntimeConfigSvc<T: AgentRuntimePodService>(pub Arc<T>);
                    impl<
                        T: AgentRuntimePodService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_runtime::v1::ApplyRuntimeConfigRequest,
                    > for ApplyRuntimeConfigSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_runtime::v1::ApplyRuntimeConfigResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_runtime::v1::ApplyRuntimeConfigRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimePodService>::apply_runtime_config(
                                        &inner,
                                        request,
                                    )
                                    .await
                            };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = self.inner.clone();
                    let fut = async move {
                        let method = ApplyRuntimeConfigSvc(inner);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec)
                            .apply_compression_config(
                                accept_compression_encodings,
                                send_compression_encodings,
                            )
                            .apply_max_message_size_config(
                                max_decoding_message_size,
                                max_encoding_message_size,
                            );
                        let res = grpc.unary(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/tetral.agent_runtime.v1.AgentRuntimePodService/CleanupSession" => {
                    #[allow(non_camel_case_types)]
                    struct CleanupSessionSvc<T: AgentRuntimePodService>(pub Arc<T>);
                    impl<
                        T: AgentRuntimePodService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_runtime::v1::CleanupSessionRequest,
                    > for CleanupSessionSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_runtime::v1::CleanupSessionResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_runtime::v1::CleanupSessionRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimePodService>::cleanup_session(
                                        &inner,
                                        request,
                                    )
                                    .await
                            };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = self.inner.clone();
                    let fut = async move {
                        let method = CleanupSessionSvc(inner);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec)
                            .apply_compression_config(
                                accept_compression_encodings,
                                send_compression_encodings,
                            )
                            .apply_max_message_size_config(
                                max_decoding_message_size,
                                max_encoding_message_size,
                            );
                        let res = grpc.unary(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                _ => {
                    Box::pin(async move {
                        let mut response = http::Response::new(
                            tonic::body::Body::default(),
                        );
                        let headers = response.headers_mut();
                        headers
                            .insert(
                                tonic::Status::GRPC_STATUS,
                                (tonic::Code::Unimplemented as i32).into(),
                            );
                        headers
                            .insert(
                                http::header::CONTENT_TYPE,
                                tonic::metadata::GRPC_CONTENT_TYPE,
                            );
                        Ok(response)
                    })
                }
            }
        }
    }
    impl<T> Clone for AgentRuntimePodServiceServer<T> {
        fn clone(&self) -> Self {
            let inner = self.inner.clone();
            Self {
                inner,
                accept_compression_encodings: self.accept_compression_encodings,
                send_compression_encodings: self.send_compression_encodings,
                max_decoding_message_size: self.max_decoding_message_size,
                max_encoding_message_size: self.max_encoding_message_size,
            }
        }
    }
    /// Generated gRPC service name
    pub const SERVICE_NAME: &str = "tetral.agent_runtime.v1.AgentRuntimePodService";
    impl<T> tonic::server::NamedService for AgentRuntimePodServiceServer<T> {
        const NAME: &'static str = SERVICE_NAME;
    }
}
