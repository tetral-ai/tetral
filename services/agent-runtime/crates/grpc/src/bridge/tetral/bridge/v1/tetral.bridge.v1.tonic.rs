// @generated
/// Generated client implementations.
pub mod agent_runtime_bridge_service_client {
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
    pub struct AgentRuntimeBridgeServiceClient<T> {
        inner: tonic::client::Grpc<T>,
    }
    impl AgentRuntimeBridgeServiceClient<tonic::transport::Channel> {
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
    impl<T> AgentRuntimeBridgeServiceClient<T>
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
        ) -> AgentRuntimeBridgeServiceClient<InterceptedService<T, F>>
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
            AgentRuntimeBridgeServiceClient::new(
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
        pub async fn register_runtime_process(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::RegisterRuntimeProcessRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::RegisterRuntimeProcessResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/RegisterRuntimeProcess",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "RegisterRuntimeProcess",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn report_runtime_process(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::ReportRuntimeProcessRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::ReportRuntimeProcessResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/ReportRuntimeProcess",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "ReportRuntimeProcess",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn release_runtime_binding(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::ReleaseRuntimeBindingRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::ReleaseRuntimeBindingResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/ReleaseRuntimeBinding",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "ReleaseRuntimeBinding",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn load_context(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::LoadContextRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::LoadContextResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/LoadContext",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "LoadContext",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn refresh_runtime_binding_token(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::RefreshRuntimeBindingTokenRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::RefreshRuntimeBindingTokenResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/RefreshRuntimeBindingToken",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "RefreshRuntimeBindingToken",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn commit_inputs(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::CommitInputsRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::CommitInputsResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/CommitInputs",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "CommitInputs",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn commit_task_notification_result(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::CommitTaskNotificationResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::CommitTaskNotificationResultResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/CommitTaskNotificationResult",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "CommitTaskNotificationResult",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn write_event(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::WriteEventRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::WriteEventResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/WriteEvent",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "WriteEvent",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn settle_tool_result(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::SettleToolResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::SettleToolResultResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/SettleToolResult",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "SettleToolResult",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn write_request_end(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::WriteRequestEndRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::WriteRequestEndResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/WriteRequestEnd",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "WriteRequestEnd",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn finish_idle(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::FinishIdleRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::FinishIdleResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/FinishIdle",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "FinishIdle",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn create_subagent_thread(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::CreateSubagentThreadRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::CreateSubagentThreadResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/CreateSubagentThread",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "CreateSubagentThread",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn ensure_approval_reviewer_trunk(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::EnsureApprovalReviewerTrunkRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::EnsureApprovalReviewerTrunkResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/EnsureApprovalReviewerTrunk",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "EnsureApprovalReviewerTrunk",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn ensure_approval_reviewer_sidecar(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::EnsureApprovalReviewerSidecarRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::EnsureApprovalReviewerSidecarResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/EnsureApprovalReviewerSidecar",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "EnsureApprovalReviewerSidecar",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn admit_approval_review_input(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::AdmitApprovalReviewInputRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::AdmitApprovalReviewInputResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/AdmitApprovalReviewInput",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "AdmitApprovalReviewInput",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn resolve_child_thread(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::ResolveChildThreadRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::ResolveChildThreadResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/ResolveChildThread",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "ResolveChildThread",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn list_child_threads(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::ListChildThreadsRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::ListChildThreadsResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/ListChildThreads",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "ListChildThreads",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn deliver_inter_agent_mail(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::DeliverInterAgentMailRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::DeliverInterAgentMailResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/DeliverInterAgentMail",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "DeliverInterAgentMail",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn read_agent_mail(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::ReadAgentMailRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::ReadAgentMailResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/ReadAgentMail",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "ReadAgentMail",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn admit_child_interrupt(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::AdmitChildInterruptRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::AdmitChildInterruptResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/AdmitChildInterrupt",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "AdmitChildInterrupt",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn await_child_interrupt(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::AwaitChildInterruptRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::AwaitChildInterruptResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/AwaitChildInterrupt",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "AwaitChildInterrupt",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn close_child_control(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::CloseChildControlRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::CloseChildControlResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/CloseChildControl",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "CloseChildControl",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn close_approval_reviewer(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::CloseApprovalReviewerRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::CloseApprovalReviewerResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/CloseApprovalReviewer",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "CloseApprovalReviewer",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn mark_child_thread_active(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::MarkChildThreadActiveRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::MarkChildThreadActiveResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/MarkChildThreadActive",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "MarkChildThreadActive",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn accept_sandbox_execution(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::AcceptSandboxExecutionRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::AcceptSandboxExecutionResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/AcceptSandboxExecution",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "AcceptSandboxExecution",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn await_sandbox_execution(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::AwaitSandboxExecutionRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::AwaitSandboxExecutionResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/AwaitSandboxExecution",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "AwaitSandboxExecution",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn admit_tool_call(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::AdmitToolCallRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::AdmitToolCallResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/AdmitToolCall",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "AdmitToolCall",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn admit_tool_control(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::AdmitToolControlRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::AdmitToolControlResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/AdmitToolControl",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "AdmitToolControl",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn cancel_tool_call(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::CancelToolCallRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::CancelToolCallResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/CancelToolCall",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "CancelToolCall",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn await_tool_call(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::AwaitToolCallRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::AwaitToolCallResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/AwaitToolCall",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "AwaitToolCall",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn read_command_result(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::ReadCommandResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::ReadCommandResultResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/ReadCommandResult",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "ReadCommandResult",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn send_command_input(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::SendCommandInputRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::SendCommandInputResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/SendCommandInput",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "SendCommandInput",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn cancel_command(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::CancelCommandRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::CancelCommandResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/CancelCommand",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "CancelCommand",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn authorize_web_tool_execution(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::AuthorizeWebToolExecutionRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::AuthorizeWebToolExecutionResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/AuthorizeWebToolExecution",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "AuthorizeWebToolExecution",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn run_memory(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::RunMemoryRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::RunMemoryResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/RunMemory",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "RunMemory",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn resolve_transient_attachment(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::ResolveTransientAttachmentRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::ResolveTransientAttachmentResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/ResolveTransientAttachment",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "ResolveTransientAttachment",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn resolve_attachment(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::ResolveAttachmentRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::ResolveAttachmentResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/ResolveAttachment",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "ResolveAttachment",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn resolve_file_attachment_metadata(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::ResolveFileAttachmentMetadataRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::ResolveFileAttachmentMetadataResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/ResolveFileAttachmentMetadata",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "ResolveFileAttachmentMetadata",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn read_file_attachment_chunk(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::ReadFileAttachmentChunkRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::ReadFileAttachmentChunkResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/ReadFileAttachmentChunk",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "ReadFileAttachmentChunk",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn mcp_manifest_changed(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::McpManifestChangedRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::McpManifestChangedResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/McpManifestChanged",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "McpManifestChanged",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn claim_mcp_tool_result(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::ClaimMcpToolResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::ClaimMcpToolResultResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/ClaimMcpToolResult",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "ClaimMcpToolResult",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn commit_mcp_tool_result(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::CommitMcpToolResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::CommitMcpToolResultResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/CommitMcpToolResult",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "CommitMcpToolResult",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn relinquish_mcp_tool_result(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::RelinquishMcpToolResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::RelinquishMcpToolResultResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/RelinquishMcpToolResult",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "RelinquishMcpToolResult",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn commit_internal_tool_repair(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::CommitInternalToolRepairRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::CommitInternalToolRepairResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/CommitInternalToolRepair",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "CommitInternalToolRepair",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn commit_runtime_termination(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::bridge::v1::CommitRuntimeTerminationRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::CommitRuntimeTerminationResponse,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/CommitRuntimeTermination",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.bridge.v1.AgentRuntimeBridgeService",
                        "CommitRuntimeTermination",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
    }
}
/// Generated server implementations.
pub mod agent_runtime_bridge_service_server {
    #![allow(
        unused_variables,
        dead_code,
        missing_docs,
        clippy::wildcard_imports,
        clippy::let_unit_value,
    )]
    use tonic::codegen::*;
    /// Generated trait containing gRPC methods that should be implemented for use with AgentRuntimeBridgeServiceServer.
    #[async_trait]
    pub trait AgentRuntimeBridgeService: std::marker::Send + std::marker::Sync + 'static {
        async fn register_runtime_process(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::RegisterRuntimeProcessRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::RegisterRuntimeProcessResponse,
            >,
            tonic::Status,
        >;
        async fn report_runtime_process(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::ReportRuntimeProcessRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::ReportRuntimeProcessResponse,
            >,
            tonic::Status,
        >;
        async fn release_runtime_binding(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::ReleaseRuntimeBindingRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::ReleaseRuntimeBindingResponse,
            >,
            tonic::Status,
        >;
        async fn load_context(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::LoadContextRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::LoadContextResponse,
            >,
            tonic::Status,
        >;
        async fn refresh_runtime_binding_token(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::RefreshRuntimeBindingTokenRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::RefreshRuntimeBindingTokenResponse,
            >,
            tonic::Status,
        >;
        async fn commit_inputs(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::CommitInputsRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::CommitInputsResponse,
            >,
            tonic::Status,
        >;
        async fn commit_task_notification_result(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::CommitTaskNotificationResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::CommitTaskNotificationResultResponse,
            >,
            tonic::Status,
        >;
        async fn write_event(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::WriteEventRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::WriteEventResponse,
            >,
            tonic::Status,
        >;
        async fn settle_tool_result(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::SettleToolResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::SettleToolResultResponse,
            >,
            tonic::Status,
        >;
        async fn write_request_end(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::WriteRequestEndRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::WriteRequestEndResponse,
            >,
            tonic::Status,
        >;
        async fn finish_idle(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::FinishIdleRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::FinishIdleResponse,
            >,
            tonic::Status,
        >;
        async fn create_subagent_thread(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::CreateSubagentThreadRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::CreateSubagentThreadResponse,
            >,
            tonic::Status,
        >;
        async fn ensure_approval_reviewer_trunk(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::EnsureApprovalReviewerTrunkRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::EnsureApprovalReviewerTrunkResponse,
            >,
            tonic::Status,
        >;
        async fn ensure_approval_reviewer_sidecar(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::EnsureApprovalReviewerSidecarRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::EnsureApprovalReviewerSidecarResponse,
            >,
            tonic::Status,
        >;
        async fn admit_approval_review_input(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::AdmitApprovalReviewInputRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::AdmitApprovalReviewInputResponse,
            >,
            tonic::Status,
        >;
        async fn resolve_child_thread(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::ResolveChildThreadRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::ResolveChildThreadResponse,
            >,
            tonic::Status,
        >;
        async fn list_child_threads(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::ListChildThreadsRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::ListChildThreadsResponse,
            >,
            tonic::Status,
        >;
        async fn deliver_inter_agent_mail(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::DeliverInterAgentMailRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::DeliverInterAgentMailResponse,
            >,
            tonic::Status,
        >;
        async fn read_agent_mail(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::ReadAgentMailRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::ReadAgentMailResponse,
            >,
            tonic::Status,
        >;
        async fn admit_child_interrupt(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::AdmitChildInterruptRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::AdmitChildInterruptResponse,
            >,
            tonic::Status,
        >;
        async fn await_child_interrupt(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::AwaitChildInterruptRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::AwaitChildInterruptResponse,
            >,
            tonic::Status,
        >;
        async fn close_child_control(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::CloseChildControlRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::CloseChildControlResponse,
            >,
            tonic::Status,
        >;
        async fn close_approval_reviewer(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::CloseApprovalReviewerRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::CloseApprovalReviewerResponse,
            >,
            tonic::Status,
        >;
        async fn mark_child_thread_active(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::MarkChildThreadActiveRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::MarkChildThreadActiveResponse,
            >,
            tonic::Status,
        >;
        async fn accept_sandbox_execution(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::AcceptSandboxExecutionRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::AcceptSandboxExecutionResponse,
            >,
            tonic::Status,
        >;
        async fn await_sandbox_execution(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::AwaitSandboxExecutionRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::AwaitSandboxExecutionResponse,
            >,
            tonic::Status,
        >;
        async fn admit_tool_call(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::AdmitToolCallRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::AdmitToolCallResponse,
            >,
            tonic::Status,
        >;
        async fn admit_tool_control(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::AdmitToolControlRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::AdmitToolControlResponse,
            >,
            tonic::Status,
        >;
        async fn cancel_tool_call(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::CancelToolCallRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::CancelToolCallResponse,
            >,
            tonic::Status,
        >;
        async fn await_tool_call(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::AwaitToolCallRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::AwaitToolCallResponse,
            >,
            tonic::Status,
        >;
        async fn read_command_result(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::ReadCommandResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::ReadCommandResultResponse,
            >,
            tonic::Status,
        >;
        async fn send_command_input(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::SendCommandInputRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::SendCommandInputResponse,
            >,
            tonic::Status,
        >;
        async fn cancel_command(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::CancelCommandRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::CancelCommandResponse,
            >,
            tonic::Status,
        >;
        async fn authorize_web_tool_execution(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::AuthorizeWebToolExecutionRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::AuthorizeWebToolExecutionResponse,
            >,
            tonic::Status,
        >;
        async fn run_memory(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::RunMemoryRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::RunMemoryResponse,
            >,
            tonic::Status,
        >;
        async fn resolve_transient_attachment(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::ResolveTransientAttachmentRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::ResolveTransientAttachmentResponse,
            >,
            tonic::Status,
        >;
        async fn resolve_attachment(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::ResolveAttachmentRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::ResolveAttachmentResponse,
            >,
            tonic::Status,
        >;
        async fn resolve_file_attachment_metadata(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::ResolveFileAttachmentMetadataRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::ResolveFileAttachmentMetadataResponse,
            >,
            tonic::Status,
        >;
        async fn read_file_attachment_chunk(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::ReadFileAttachmentChunkRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::ReadFileAttachmentChunkResponse,
            >,
            tonic::Status,
        >;
        async fn mcp_manifest_changed(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::McpManifestChangedRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::McpManifestChangedResponse,
            >,
            tonic::Status,
        >;
        async fn claim_mcp_tool_result(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::ClaimMcpToolResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::ClaimMcpToolResultResponse,
            >,
            tonic::Status,
        >;
        async fn commit_mcp_tool_result(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::CommitMcpToolResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::CommitMcpToolResultResponse,
            >,
            tonic::Status,
        >;
        async fn relinquish_mcp_tool_result(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::RelinquishMcpToolResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::RelinquishMcpToolResultResponse,
            >,
            tonic::Status,
        >;
        async fn commit_internal_tool_repair(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::CommitInternalToolRepairRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::CommitInternalToolRepairResponse,
            >,
            tonic::Status,
        >;
        async fn commit_runtime_termination(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::bridge::v1::CommitRuntimeTerminationRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::bridge::v1::CommitRuntimeTerminationResponse,
            >,
            tonic::Status,
        >;
    }
    #[derive(Debug)]
    pub struct AgentRuntimeBridgeServiceServer<T> {
        inner: Arc<T>,
        accept_compression_encodings: EnabledCompressionEncodings,
        send_compression_encodings: EnabledCompressionEncodings,
        max_decoding_message_size: Option<usize>,
        max_encoding_message_size: Option<usize>,
    }
    impl<T> AgentRuntimeBridgeServiceServer<T> {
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
    for AgentRuntimeBridgeServiceServer<T>
    where
        T: AgentRuntimeBridgeService,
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/RegisterRuntimeProcess" => {
                    #[allow(non_camel_case_types)]
                    struct RegisterRuntimeProcessSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::RegisterRuntimeProcessRequest,
                    > for RegisterRuntimeProcessSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::RegisterRuntimeProcessResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::RegisterRuntimeProcessRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::register_runtime_process(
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
                        let method = RegisterRuntimeProcessSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/ReportRuntimeProcess" => {
                    #[allow(non_camel_case_types)]
                    struct ReportRuntimeProcessSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::ReportRuntimeProcessRequest,
                    > for ReportRuntimeProcessSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::ReportRuntimeProcessResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::ReportRuntimeProcessRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::report_runtime_process(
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
                        let method = ReportRuntimeProcessSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/ReleaseRuntimeBinding" => {
                    #[allow(non_camel_case_types)]
                    struct ReleaseRuntimeBindingSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::ReleaseRuntimeBindingRequest,
                    > for ReleaseRuntimeBindingSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::ReleaseRuntimeBindingResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::ReleaseRuntimeBindingRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::release_runtime_binding(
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
                        let method = ReleaseRuntimeBindingSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/LoadContext" => {
                    #[allow(non_camel_case_types)]
                    struct LoadContextSvc<T: AgentRuntimeBridgeService>(pub Arc<T>);
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::LoadContextRequest,
                    > for LoadContextSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::LoadContextResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::LoadContextRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::load_context(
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
                        let method = LoadContextSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/RefreshRuntimeBindingToken" => {
                    #[allow(non_camel_case_types)]
                    struct RefreshRuntimeBindingTokenSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::RefreshRuntimeBindingTokenRequest,
                    > for RefreshRuntimeBindingTokenSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::RefreshRuntimeBindingTokenResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::RefreshRuntimeBindingTokenRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::refresh_runtime_binding_token(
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
                        let method = RefreshRuntimeBindingTokenSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/CommitInputs" => {
                    #[allow(non_camel_case_types)]
                    struct CommitInputsSvc<T: AgentRuntimeBridgeService>(pub Arc<T>);
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::CommitInputsRequest,
                    > for CommitInputsSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::CommitInputsResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::CommitInputsRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::commit_inputs(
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
                        let method = CommitInputsSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/CommitTaskNotificationResult" => {
                    #[allow(non_camel_case_types)]
                    struct CommitTaskNotificationResultSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::CommitTaskNotificationResultRequest,
                    > for CommitTaskNotificationResultSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::CommitTaskNotificationResultResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::CommitTaskNotificationResultRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::commit_task_notification_result(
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
                        let method = CommitTaskNotificationResultSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/WriteEvent" => {
                    #[allow(non_camel_case_types)]
                    struct WriteEventSvc<T: AgentRuntimeBridgeService>(pub Arc<T>);
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::WriteEventRequest,
                    > for WriteEventSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::WriteEventResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::WriteEventRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::write_event(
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
                        let method = WriteEventSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/SettleToolResult" => {
                    #[allow(non_camel_case_types)]
                    struct SettleToolResultSvc<T: AgentRuntimeBridgeService>(pub Arc<T>);
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::SettleToolResultRequest,
                    > for SettleToolResultSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::SettleToolResultResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::SettleToolResultRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::settle_tool_result(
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
                        let method = SettleToolResultSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/WriteRequestEnd" => {
                    #[allow(non_camel_case_types)]
                    struct WriteRequestEndSvc<T: AgentRuntimeBridgeService>(pub Arc<T>);
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::WriteRequestEndRequest,
                    > for WriteRequestEndSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::WriteRequestEndResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::WriteRequestEndRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::write_request_end(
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
                        let method = WriteRequestEndSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/FinishIdle" => {
                    #[allow(non_camel_case_types)]
                    struct FinishIdleSvc<T: AgentRuntimeBridgeService>(pub Arc<T>);
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::FinishIdleRequest,
                    > for FinishIdleSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::FinishIdleResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::FinishIdleRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::finish_idle(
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
                        let method = FinishIdleSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/CreateSubagentThread" => {
                    #[allow(non_camel_case_types)]
                    struct CreateSubagentThreadSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::CreateSubagentThreadRequest,
                    > for CreateSubagentThreadSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::CreateSubagentThreadResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::CreateSubagentThreadRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::create_subagent_thread(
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
                        let method = CreateSubagentThreadSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/EnsureApprovalReviewerTrunk" => {
                    #[allow(non_camel_case_types)]
                    struct EnsureApprovalReviewerTrunkSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::EnsureApprovalReviewerTrunkRequest,
                    > for EnsureApprovalReviewerTrunkSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::EnsureApprovalReviewerTrunkResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::EnsureApprovalReviewerTrunkRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::ensure_approval_reviewer_trunk(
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
                        let method = EnsureApprovalReviewerTrunkSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/EnsureApprovalReviewerSidecar" => {
                    #[allow(non_camel_case_types)]
                    struct EnsureApprovalReviewerSidecarSvc<
                        T: AgentRuntimeBridgeService,
                    >(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::EnsureApprovalReviewerSidecarRequest,
                    > for EnsureApprovalReviewerSidecarSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::EnsureApprovalReviewerSidecarResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::EnsureApprovalReviewerSidecarRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::ensure_approval_reviewer_sidecar(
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
                        let method = EnsureApprovalReviewerSidecarSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/AdmitApprovalReviewInput" => {
                    #[allow(non_camel_case_types)]
                    struct AdmitApprovalReviewInputSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::AdmitApprovalReviewInputRequest,
                    > for AdmitApprovalReviewInputSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::AdmitApprovalReviewInputResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::AdmitApprovalReviewInputRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::admit_approval_review_input(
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
                        let method = AdmitApprovalReviewInputSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/ResolveChildThread" => {
                    #[allow(non_camel_case_types)]
                    struct ResolveChildThreadSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::ResolveChildThreadRequest,
                    > for ResolveChildThreadSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::ResolveChildThreadResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::ResolveChildThreadRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::resolve_child_thread(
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
                        let method = ResolveChildThreadSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/ListChildThreads" => {
                    #[allow(non_camel_case_types)]
                    struct ListChildThreadsSvc<T: AgentRuntimeBridgeService>(pub Arc<T>);
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::ListChildThreadsRequest,
                    > for ListChildThreadsSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::ListChildThreadsResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::ListChildThreadsRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::list_child_threads(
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
                        let method = ListChildThreadsSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/DeliverInterAgentMail" => {
                    #[allow(non_camel_case_types)]
                    struct DeliverInterAgentMailSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::DeliverInterAgentMailRequest,
                    > for DeliverInterAgentMailSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::DeliverInterAgentMailResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::DeliverInterAgentMailRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::deliver_inter_agent_mail(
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
                        let method = DeliverInterAgentMailSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/ReadAgentMail" => {
                    #[allow(non_camel_case_types)]
                    struct ReadAgentMailSvc<T: AgentRuntimeBridgeService>(pub Arc<T>);
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::ReadAgentMailRequest,
                    > for ReadAgentMailSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::ReadAgentMailResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::ReadAgentMailRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::read_agent_mail(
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
                        let method = ReadAgentMailSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/AdmitChildInterrupt" => {
                    #[allow(non_camel_case_types)]
                    struct AdmitChildInterruptSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::AdmitChildInterruptRequest,
                    > for AdmitChildInterruptSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::AdmitChildInterruptResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::AdmitChildInterruptRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::admit_child_interrupt(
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
                        let method = AdmitChildInterruptSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/AwaitChildInterrupt" => {
                    #[allow(non_camel_case_types)]
                    struct AwaitChildInterruptSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::AwaitChildInterruptRequest,
                    > for AwaitChildInterruptSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::AwaitChildInterruptResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::AwaitChildInterruptRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::await_child_interrupt(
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
                        let method = AwaitChildInterruptSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/CloseChildControl" => {
                    #[allow(non_camel_case_types)]
                    struct CloseChildControlSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::CloseChildControlRequest,
                    > for CloseChildControlSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::CloseChildControlResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::CloseChildControlRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::close_child_control(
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
                        let method = CloseChildControlSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/CloseApprovalReviewer" => {
                    #[allow(non_camel_case_types)]
                    struct CloseApprovalReviewerSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::CloseApprovalReviewerRequest,
                    > for CloseApprovalReviewerSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::CloseApprovalReviewerResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::CloseApprovalReviewerRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::close_approval_reviewer(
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
                        let method = CloseApprovalReviewerSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/MarkChildThreadActive" => {
                    #[allow(non_camel_case_types)]
                    struct MarkChildThreadActiveSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::MarkChildThreadActiveRequest,
                    > for MarkChildThreadActiveSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::MarkChildThreadActiveResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::MarkChildThreadActiveRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::mark_child_thread_active(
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
                        let method = MarkChildThreadActiveSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/AcceptSandboxExecution" => {
                    #[allow(non_camel_case_types)]
                    struct AcceptSandboxExecutionSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::AcceptSandboxExecutionRequest,
                    > for AcceptSandboxExecutionSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::AcceptSandboxExecutionResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::AcceptSandboxExecutionRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::accept_sandbox_execution(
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
                        let method = AcceptSandboxExecutionSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/AwaitSandboxExecution" => {
                    #[allow(non_camel_case_types)]
                    struct AwaitSandboxExecutionSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::AwaitSandboxExecutionRequest,
                    > for AwaitSandboxExecutionSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::AwaitSandboxExecutionResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::AwaitSandboxExecutionRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::await_sandbox_execution(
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
                        let method = AwaitSandboxExecutionSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/AdmitToolCall" => {
                    #[allow(non_camel_case_types)]
                    struct AdmitToolCallSvc<T: AgentRuntimeBridgeService>(pub Arc<T>);
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::AdmitToolCallRequest,
                    > for AdmitToolCallSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::AdmitToolCallResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::AdmitToolCallRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::admit_tool_call(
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
                        let method = AdmitToolCallSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/AdmitToolControl" => {
                    #[allow(non_camel_case_types)]
                    struct AdmitToolControlSvc<T: AgentRuntimeBridgeService>(pub Arc<T>);
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::AdmitToolControlRequest,
                    > for AdmitToolControlSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::AdmitToolControlResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::AdmitToolControlRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::admit_tool_control(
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
                        let method = AdmitToolControlSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/CancelToolCall" => {
                    #[allow(non_camel_case_types)]
                    struct CancelToolCallSvc<T: AgentRuntimeBridgeService>(pub Arc<T>);
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::CancelToolCallRequest,
                    > for CancelToolCallSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::CancelToolCallResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::CancelToolCallRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::cancel_tool_call(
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
                        let method = CancelToolCallSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/AwaitToolCall" => {
                    #[allow(non_camel_case_types)]
                    struct AwaitToolCallSvc<T: AgentRuntimeBridgeService>(pub Arc<T>);
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::AwaitToolCallRequest,
                    > for AwaitToolCallSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::AwaitToolCallResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::AwaitToolCallRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::await_tool_call(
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
                        let method = AwaitToolCallSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/ReadCommandResult" => {
                    #[allow(non_camel_case_types)]
                    struct ReadCommandResultSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::ReadCommandResultRequest,
                    > for ReadCommandResultSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::ReadCommandResultResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::ReadCommandResultRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::read_command_result(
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
                        let method = ReadCommandResultSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/SendCommandInput" => {
                    #[allow(non_camel_case_types)]
                    struct SendCommandInputSvc<T: AgentRuntimeBridgeService>(pub Arc<T>);
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::SendCommandInputRequest,
                    > for SendCommandInputSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::SendCommandInputResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::SendCommandInputRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::send_command_input(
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
                        let method = SendCommandInputSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/CancelCommand" => {
                    #[allow(non_camel_case_types)]
                    struct CancelCommandSvc<T: AgentRuntimeBridgeService>(pub Arc<T>);
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::CancelCommandRequest,
                    > for CancelCommandSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::CancelCommandResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::CancelCommandRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::cancel_command(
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
                        let method = CancelCommandSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/AuthorizeWebToolExecution" => {
                    #[allow(non_camel_case_types)]
                    struct AuthorizeWebToolExecutionSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::AuthorizeWebToolExecutionRequest,
                    > for AuthorizeWebToolExecutionSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::AuthorizeWebToolExecutionResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::AuthorizeWebToolExecutionRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::authorize_web_tool_execution(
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
                        let method = AuthorizeWebToolExecutionSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/RunMemory" => {
                    #[allow(non_camel_case_types)]
                    struct RunMemorySvc<T: AgentRuntimeBridgeService>(pub Arc<T>);
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::RunMemoryRequest,
                    > for RunMemorySvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::RunMemoryResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::RunMemoryRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::run_memory(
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
                        let method = RunMemorySvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/ResolveTransientAttachment" => {
                    #[allow(non_camel_case_types)]
                    struct ResolveTransientAttachmentSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::ResolveTransientAttachmentRequest,
                    > for ResolveTransientAttachmentSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::ResolveTransientAttachmentResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::ResolveTransientAttachmentRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::resolve_transient_attachment(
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
                        let method = ResolveTransientAttachmentSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/ResolveAttachment" => {
                    #[allow(non_camel_case_types)]
                    struct ResolveAttachmentSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::ResolveAttachmentRequest,
                    > for ResolveAttachmentSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::ResolveAttachmentResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::ResolveAttachmentRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::resolve_attachment(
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
                        let method = ResolveAttachmentSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/ResolveFileAttachmentMetadata" => {
                    #[allow(non_camel_case_types)]
                    struct ResolveFileAttachmentMetadataSvc<
                        T: AgentRuntimeBridgeService,
                    >(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::ResolveFileAttachmentMetadataRequest,
                    > for ResolveFileAttachmentMetadataSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::ResolveFileAttachmentMetadataResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::ResolveFileAttachmentMetadataRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::resolve_file_attachment_metadata(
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
                        let method = ResolveFileAttachmentMetadataSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/ReadFileAttachmentChunk" => {
                    #[allow(non_camel_case_types)]
                    struct ReadFileAttachmentChunkSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::ReadFileAttachmentChunkRequest,
                    > for ReadFileAttachmentChunkSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::ReadFileAttachmentChunkResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::ReadFileAttachmentChunkRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::read_file_attachment_chunk(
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
                        let method = ReadFileAttachmentChunkSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/McpManifestChanged" => {
                    #[allow(non_camel_case_types)]
                    struct McpManifestChangedSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::McpManifestChangedRequest,
                    > for McpManifestChangedSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::McpManifestChangedResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::McpManifestChangedRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::mcp_manifest_changed(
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
                        let method = McpManifestChangedSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/ClaimMcpToolResult" => {
                    #[allow(non_camel_case_types)]
                    struct ClaimMcpToolResultSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::ClaimMcpToolResultRequest,
                    > for ClaimMcpToolResultSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::ClaimMcpToolResultResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::ClaimMcpToolResultRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::claim_mcp_tool_result(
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
                        let method = ClaimMcpToolResultSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/CommitMcpToolResult" => {
                    #[allow(non_camel_case_types)]
                    struct CommitMcpToolResultSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::CommitMcpToolResultRequest,
                    > for CommitMcpToolResultSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::CommitMcpToolResultResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::CommitMcpToolResultRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::commit_mcp_tool_result(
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
                        let method = CommitMcpToolResultSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/RelinquishMcpToolResult" => {
                    #[allow(non_camel_case_types)]
                    struct RelinquishMcpToolResultSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::RelinquishMcpToolResultRequest,
                    > for RelinquishMcpToolResultSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::RelinquishMcpToolResultResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::RelinquishMcpToolResultRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::relinquish_mcp_tool_result(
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
                        let method = RelinquishMcpToolResultSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/CommitInternalToolRepair" => {
                    #[allow(non_camel_case_types)]
                    struct CommitInternalToolRepairSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::CommitInternalToolRepairRequest,
                    > for CommitInternalToolRepairSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::CommitInternalToolRepairResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::CommitInternalToolRepairRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::commit_internal_tool_repair(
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
                        let method = CommitInternalToolRepairSvc(inner);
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
                "/tetral.bridge.v1.AgentRuntimeBridgeService/CommitRuntimeTermination" => {
                    #[allow(non_camel_case_types)]
                    struct CommitRuntimeTerminationSvc<T: AgentRuntimeBridgeService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentRuntimeBridgeService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::bridge::v1::CommitRuntimeTerminationRequest,
                    > for CommitRuntimeTerminationSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::bridge::v1::CommitRuntimeTerminationResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::bridge::v1::CommitRuntimeTerminationRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentRuntimeBridgeService>::commit_runtime_termination(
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
                        let method = CommitRuntimeTerminationSvc(inner);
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
    impl<T> Clone for AgentRuntimeBridgeServiceServer<T> {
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
    pub const SERVICE_NAME: &str = "tetral.bridge.v1.AgentRuntimeBridgeService";
    impl<T> tonic::server::NamedService for AgentRuntimeBridgeServiceServer<T> {
        const NAME: &'static str = SERVICE_NAME;
    }
}
