// @generated
/// Generated client implementations.
pub mod code_mode_host_client {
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
    pub struct CodeModeHostClient<T> {
        inner: tonic::client::Grpc<T>,
    }
    impl CodeModeHostClient<tonic::transport::Channel> {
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
    impl<T> CodeModeHostClient<T>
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
        ) -> CodeModeHostClient<InterceptedService<T, F>>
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
            CodeModeHostClient::new(InterceptedService::new(inner, interceptor))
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
        pub async fn open_session(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::codex::code_mode::v1::OpenSessionRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                tonic::codec::Streaming<
                    ::tetral_runtime_protocol::codex::code_mode::v1::SessionEvent,
                >,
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
                "/codex.code_mode.v1.CodeModeHost/OpenSession",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new("codex.code_mode.v1.CodeModeHost", "OpenSession"),
                );
            self.inner.server_streaming(req, path, codec).await
        }
        pub async fn close_session(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::codex::code_mode::v1::CloseSessionRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::codex::code_mode::v1::CloseSessionResponse,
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
                "/codex.code_mode.v1.CodeModeHost/CloseSession",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new("codex.code_mode.v1.CodeModeHost", "CloseSession"),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn subscribe_to_tool_calls(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::codex::code_mode::v1::SubscribeToToolCallsRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                tonic::codec::Streaming<
                    ::tetral_runtime_protocol::codex::code_mode::v1::ToolCall,
                >,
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
                "/codex.code_mode.v1.CodeModeHost/SubscribeToToolCalls",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "codex.code_mode.v1.CodeModeHost",
                        "SubscribeToToolCalls",
                    ),
                );
            self.inner.server_streaming(req, path, codec).await
        }
        pub async fn complete_tool_call(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::codex::code_mode::v1::CompleteToolCallRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::codex::code_mode::v1::CompleteToolCallResponse,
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
                "/codex.code_mode.v1.CodeModeHost/CompleteToolCall",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "codex.code_mode.v1.CodeModeHost",
                        "CompleteToolCall",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn acknowledge_notification(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::codex::code_mode::v1::AcknowledgeNotificationRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::codex::code_mode::v1::AcknowledgeNotificationResponse,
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
                "/codex.code_mode.v1.CodeModeHost/AcknowledgeNotification",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "codex.code_mode.v1.CodeModeHost",
                        "AcknowledgeNotification",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn execute(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::codex::code_mode::v1::ExecuteRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                tonic::codec::Streaming<
                    ::tetral_runtime_protocol::codex::code_mode::v1::ExecuteEvent,
                >,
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
                "/codex.code_mode.v1.CodeModeHost/Execute",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(GrpcMethod::new("codex.code_mode.v1.CodeModeHost", "Execute"));
            self.inner.server_streaming(req, path, codec).await
        }
        pub async fn wait(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::codex::code_mode::v1::WaitRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::codex::code_mode::v1::WaitResponse,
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
                "/codex.code_mode.v1.CodeModeHost/Wait",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(GrpcMethod::new("codex.code_mode.v1.CodeModeHost", "Wait"));
            self.inner.unary(req, path, codec).await
        }
        pub async fn yield_observation(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::codex::code_mode::v1::YieldObservationRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::codex::code_mode::v1::YieldObservationResponse,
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
                "/codex.code_mode.v1.CodeModeHost/YieldObservation",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "codex.code_mode.v1.CodeModeHost",
                        "YieldObservation",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn cancel_wait(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::codex::code_mode::v1::CancelWaitRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::codex::code_mode::v1::CancelWaitResponse,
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
                "/codex.code_mode.v1.CodeModeHost/CancelWait",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new("codex.code_mode.v1.CodeModeHost", "CancelWait"),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn terminate(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::codex::code_mode::v1::TerminateRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::codex::code_mode::v1::WaitResponse,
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
                "/codex.code_mode.v1.CodeModeHost/Terminate",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(GrpcMethod::new("codex.code_mode.v1.CodeModeHost", "Terminate"));
            self.inner.unary(req, path, codec).await
        }
    }
}
/// Generated server implementations.
pub mod code_mode_host_server {
    #![allow(
        unused_variables,
        dead_code,
        missing_docs,
        clippy::wildcard_imports,
        clippy::let_unit_value,
    )]
    use tonic::codegen::*;
    /// Generated trait containing gRPC methods that should be implemented for use with CodeModeHostServer.
    #[async_trait]
    pub trait CodeModeHost: std::marker::Send + std::marker::Sync + 'static {
        /// Server streaming response type for the OpenSession method.
        type OpenSessionStream: tonic::codegen::tokio_stream::Stream<
                Item = std::result::Result<
                    ::tetral_runtime_protocol::codex::code_mode::v1::SessionEvent,
                    tonic::Status,
                >,
            >
            + std::marker::Send
            + 'static;
        async fn open_session(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::codex::code_mode::v1::OpenSessionRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<Self::OpenSessionStream>,
            tonic::Status,
        >;
        async fn close_session(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::codex::code_mode::v1::CloseSessionRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::codex::code_mode::v1::CloseSessionResponse,
            >,
            tonic::Status,
        >;
        /// Server streaming response type for the SubscribeToToolCalls method.
        type SubscribeToToolCallsStream: tonic::codegen::tokio_stream::Stream<
                Item = std::result::Result<
                    ::tetral_runtime_protocol::codex::code_mode::v1::ToolCall,
                    tonic::Status,
                >,
            >
            + std::marker::Send
            + 'static;
        async fn subscribe_to_tool_calls(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::codex::code_mode::v1::SubscribeToToolCallsRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<Self::SubscribeToToolCallsStream>,
            tonic::Status,
        >;
        async fn complete_tool_call(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::codex::code_mode::v1::CompleteToolCallRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::codex::code_mode::v1::CompleteToolCallResponse,
            >,
            tonic::Status,
        >;
        async fn acknowledge_notification(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::codex::code_mode::v1::AcknowledgeNotificationRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::codex::code_mode::v1::AcknowledgeNotificationResponse,
            >,
            tonic::Status,
        >;
        /// Server streaming response type for the Execute method.
        type ExecuteStream: tonic::codegen::tokio_stream::Stream<
                Item = std::result::Result<
                    ::tetral_runtime_protocol::codex::code_mode::v1::ExecuteEvent,
                    tonic::Status,
                >,
            >
            + std::marker::Send
            + 'static;
        async fn execute(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::codex::code_mode::v1::ExecuteRequest,
            >,
        ) -> std::result::Result<tonic::Response<Self::ExecuteStream>, tonic::Status>;
        async fn wait(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::codex::code_mode::v1::WaitRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::codex::code_mode::v1::WaitResponse,
            >,
            tonic::Status,
        >;
        async fn yield_observation(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::codex::code_mode::v1::YieldObservationRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::codex::code_mode::v1::YieldObservationResponse,
            >,
            tonic::Status,
        >;
        async fn cancel_wait(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::codex::code_mode::v1::CancelWaitRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::codex::code_mode::v1::CancelWaitResponse,
            >,
            tonic::Status,
        >;
        async fn terminate(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::codex::code_mode::v1::TerminateRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::codex::code_mode::v1::WaitResponse,
            >,
            tonic::Status,
        >;
    }
    #[derive(Debug)]
    pub struct CodeModeHostServer<T> {
        inner: Arc<T>,
        accept_compression_encodings: EnabledCompressionEncodings,
        send_compression_encodings: EnabledCompressionEncodings,
        max_decoding_message_size: Option<usize>,
        max_encoding_message_size: Option<usize>,
    }
    impl<T> CodeModeHostServer<T> {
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
    impl<T, B> tonic::codegen::Service<http::Request<B>> for CodeModeHostServer<T>
    where
        T: CodeModeHost,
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
                "/codex.code_mode.v1.CodeModeHost/OpenSession" => {
                    #[allow(non_camel_case_types)]
                    struct OpenSessionSvc<T: CodeModeHost>(pub Arc<T>);
                    impl<
                        T: CodeModeHost,
                    > tonic::server::ServerStreamingService<
                        ::tetral_runtime_protocol::codex::code_mode::v1::OpenSessionRequest,
                    > for OpenSessionSvc<T> {
                        type Response = ::tetral_runtime_protocol::codex::code_mode::v1::SessionEvent;
                        type ResponseStream = T::OpenSessionStream;
                        type Future = BoxFuture<
                            tonic::Response<Self::ResponseStream>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::codex::code_mode::v1::OpenSessionRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as CodeModeHost>::open_session(&inner, request).await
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
                        let method = OpenSessionSvc(inner);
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
                        let res = grpc.server_streaming(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/codex.code_mode.v1.CodeModeHost/CloseSession" => {
                    #[allow(non_camel_case_types)]
                    struct CloseSessionSvc<T: CodeModeHost>(pub Arc<T>);
                    impl<
                        T: CodeModeHost,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::codex::code_mode::v1::CloseSessionRequest,
                    > for CloseSessionSvc<T> {
                        type Response = ::tetral_runtime_protocol::codex::code_mode::v1::CloseSessionResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::codex::code_mode::v1::CloseSessionRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as CodeModeHost>::close_session(&inner, request).await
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
                        let method = CloseSessionSvc(inner);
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
                "/codex.code_mode.v1.CodeModeHost/SubscribeToToolCalls" => {
                    #[allow(non_camel_case_types)]
                    struct SubscribeToToolCallsSvc<T: CodeModeHost>(pub Arc<T>);
                    impl<
                        T: CodeModeHost,
                    > tonic::server::ServerStreamingService<
                        ::tetral_runtime_protocol::codex::code_mode::v1::SubscribeToToolCallsRequest,
                    > for SubscribeToToolCallsSvc<T> {
                        type Response = ::tetral_runtime_protocol::codex::code_mode::v1::ToolCall;
                        type ResponseStream = T::SubscribeToToolCallsStream;
                        type Future = BoxFuture<
                            tonic::Response<Self::ResponseStream>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::codex::code_mode::v1::SubscribeToToolCallsRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as CodeModeHost>::subscribe_to_tool_calls(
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
                        let method = SubscribeToToolCallsSvc(inner);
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
                        let res = grpc.server_streaming(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/codex.code_mode.v1.CodeModeHost/CompleteToolCall" => {
                    #[allow(non_camel_case_types)]
                    struct CompleteToolCallSvc<T: CodeModeHost>(pub Arc<T>);
                    impl<
                        T: CodeModeHost,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::codex::code_mode::v1::CompleteToolCallRequest,
                    > for CompleteToolCallSvc<T> {
                        type Response = ::tetral_runtime_protocol::codex::code_mode::v1::CompleteToolCallResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::codex::code_mode::v1::CompleteToolCallRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as CodeModeHost>::complete_tool_call(&inner, request)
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
                        let method = CompleteToolCallSvc(inner);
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
                "/codex.code_mode.v1.CodeModeHost/AcknowledgeNotification" => {
                    #[allow(non_camel_case_types)]
                    struct AcknowledgeNotificationSvc<T: CodeModeHost>(pub Arc<T>);
                    impl<
                        T: CodeModeHost,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::codex::code_mode::v1::AcknowledgeNotificationRequest,
                    > for AcknowledgeNotificationSvc<T> {
                        type Response = ::tetral_runtime_protocol::codex::code_mode::v1::AcknowledgeNotificationResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::codex::code_mode::v1::AcknowledgeNotificationRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as CodeModeHost>::acknowledge_notification(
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
                        let method = AcknowledgeNotificationSvc(inner);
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
                "/codex.code_mode.v1.CodeModeHost/Execute" => {
                    #[allow(non_camel_case_types)]
                    struct ExecuteSvc<T: CodeModeHost>(pub Arc<T>);
                    impl<
                        T: CodeModeHost,
                    > tonic::server::ServerStreamingService<
                        ::tetral_runtime_protocol::codex::code_mode::v1::ExecuteRequest,
                    > for ExecuteSvc<T> {
                        type Response = ::tetral_runtime_protocol::codex::code_mode::v1::ExecuteEvent;
                        type ResponseStream = T::ExecuteStream;
                        type Future = BoxFuture<
                            tonic::Response<Self::ResponseStream>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::codex::code_mode::v1::ExecuteRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as CodeModeHost>::execute(&inner, request).await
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
                        let method = ExecuteSvc(inner);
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
                        let res = grpc.server_streaming(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/codex.code_mode.v1.CodeModeHost/Wait" => {
                    #[allow(non_camel_case_types)]
                    struct WaitSvc<T: CodeModeHost>(pub Arc<T>);
                    impl<
                        T: CodeModeHost,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::codex::code_mode::v1::WaitRequest,
                    > for WaitSvc<T> {
                        type Response = ::tetral_runtime_protocol::codex::code_mode::v1::WaitResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::codex::code_mode::v1::WaitRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as CodeModeHost>::wait(&inner, request).await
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
                        let method = WaitSvc(inner);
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
                "/codex.code_mode.v1.CodeModeHost/YieldObservation" => {
                    #[allow(non_camel_case_types)]
                    struct YieldObservationSvc<T: CodeModeHost>(pub Arc<T>);
                    impl<
                        T: CodeModeHost,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::codex::code_mode::v1::YieldObservationRequest,
                    > for YieldObservationSvc<T> {
                        type Response = ::tetral_runtime_protocol::codex::code_mode::v1::YieldObservationResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::codex::code_mode::v1::YieldObservationRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as CodeModeHost>::yield_observation(&inner, request)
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
                        let method = YieldObservationSvc(inner);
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
                "/codex.code_mode.v1.CodeModeHost/CancelWait" => {
                    #[allow(non_camel_case_types)]
                    struct CancelWaitSvc<T: CodeModeHost>(pub Arc<T>);
                    impl<
                        T: CodeModeHost,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::codex::code_mode::v1::CancelWaitRequest,
                    > for CancelWaitSvc<T> {
                        type Response = ::tetral_runtime_protocol::codex::code_mode::v1::CancelWaitResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::codex::code_mode::v1::CancelWaitRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as CodeModeHost>::cancel_wait(&inner, request).await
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
                        let method = CancelWaitSvc(inner);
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
                "/codex.code_mode.v1.CodeModeHost/Terminate" => {
                    #[allow(non_camel_case_types)]
                    struct TerminateSvc<T: CodeModeHost>(pub Arc<T>);
                    impl<
                        T: CodeModeHost,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::codex::code_mode::v1::TerminateRequest,
                    > for TerminateSvc<T> {
                        type Response = ::tetral_runtime_protocol::codex::code_mode::v1::WaitResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::codex::code_mode::v1::TerminateRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as CodeModeHost>::terminate(&inner, request).await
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
                        let method = TerminateSvc(inner);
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
    impl<T> Clone for CodeModeHostServer<T> {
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
    pub const SERVICE_NAME: &str = "codex.code_mode.v1.CodeModeHost";
    impl<T> tonic::server::NamedService for CodeModeHostServer<T> {
        const NAME: &'static str = SERVICE_NAME;
    }
}
