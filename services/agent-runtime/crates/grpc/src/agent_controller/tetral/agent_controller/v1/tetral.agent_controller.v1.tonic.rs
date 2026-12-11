// @generated
/// Generated client implementations.
pub mod agent_controller_service_client {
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
    pub struct AgentControllerServiceClient<T> {
        inner: tonic::client::Grpc<T>,
    }
    impl AgentControllerServiceClient<tonic::transport::Channel> {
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
    impl<T> AgentControllerServiceClient<T>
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
        ) -> AgentControllerServiceClient<InterceptedService<T, F>>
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
            AgentControllerServiceClient::new(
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
                ::tetral_runtime_protocol::tetral::agent_controller::v1::RegisterRuntimeProcessRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::RegisterRuntimeProcessResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/RegisterRuntimeProcess",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "RegisterRuntimeProcess",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn report_runtime_process(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReportRuntimeProcessRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReportRuntimeProcessResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/ReportRuntimeProcess",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "ReportRuntimeProcess",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn release_runtime_binding(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReleaseRuntimeBindingRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReleaseRuntimeBindingResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/ReleaseRuntimeBinding",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "ReleaseRuntimeBinding",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn load_context(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::LoadContextRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::LoadContextResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/LoadContext",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "LoadContext",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn read_input_content(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadInputContentRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadInputContentResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/ReadInputContent",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "ReadInputContent",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn refresh_runtime_binding_token(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::RefreshRuntimeBindingTokenRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::RefreshRuntimeBindingTokenResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/RefreshRuntimeBindingToken",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "RefreshRuntimeBindingToken",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn commit_inputs(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitInputsRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitInputsResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/CommitInputs",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "CommitInputs",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn commit_task_notification_result(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitTaskNotificationResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitTaskNotificationResultResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/CommitTaskNotificationResult",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "CommitTaskNotificationResult",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn write_event(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::WriteEventRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::WriteEventResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/WriteEvent",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "WriteEvent",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn settle_tool_result(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleToolResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleToolResultResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/SettleToolResult",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "SettleToolResult",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn write_request_end(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::WriteRequestEndRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::WriteRequestEndResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/WriteRequestEnd",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "WriteRequestEnd",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn finish_idle(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::FinishIdleRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::FinishIdleResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/FinishIdle",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "FinishIdle",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn create_subagent_thread(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CreateSubagentThreadRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CreateSubagentThreadResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/CreateSubagentThread",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "CreateSubagentThread",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn ensure_approval_reviewer_trunk(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::EnsureApprovalReviewerTrunkRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::EnsureApprovalReviewerTrunkResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/EnsureApprovalReviewerTrunk",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "EnsureApprovalReviewerTrunk",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn ensure_approval_reviewer_sidecar(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::EnsureApprovalReviewerSidecarRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::EnsureApprovalReviewerSidecarResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/EnsureApprovalReviewerSidecar",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "EnsureApprovalReviewerSidecar",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn admit_approval_review_input(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitApprovalReviewInputRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitApprovalReviewInputResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/AdmitApprovalReviewInput",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "AdmitApprovalReviewInput",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn resolve_child_thread(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ResolveChildThreadRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ResolveChildThreadResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/ResolveChildThread",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "ResolveChildThread",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn list_child_threads(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ListChildThreadsRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ListChildThreadsResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/ListChildThreads",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "ListChildThreads",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn deliver_inter_agent_mail(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::DeliverInterAgentMailRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::DeliverInterAgentMailResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/DeliverInterAgentMail",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "DeliverInterAgentMail",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn read_agent_mail(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadAgentMailRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadAgentMailResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/ReadAgentMail",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "ReadAgentMail",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn admit_child_interrupt(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitChildInterruptRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitChildInterruptResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/AdmitChildInterrupt",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "AdmitChildInterrupt",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn await_child_interrupt(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AwaitChildInterruptRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AwaitChildInterruptResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/AwaitChildInterrupt",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "AwaitChildInterrupt",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn close_approval_reviewer(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CloseApprovalReviewerRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CloseApprovalReviewerResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/CloseApprovalReviewer",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "CloseApprovalReviewer",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn mark_child_thread_active(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::MarkChildThreadActiveRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::MarkChildThreadActiveResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/MarkChildThreadActive",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "MarkChildThreadActive",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn admit_tool_call(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitToolCallRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitToolCallResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/AdmitToolCall",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "AdmitToolCall",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn admit_tool_control(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitToolControlRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitToolControlResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/AdmitToolControl",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "AdmitToolControl",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn cancel_tool_call(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CancelToolCallRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CancelToolCallResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/CancelToolCall",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "CancelToolCall",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn await_tool_call(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AwaitToolCallRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AwaitToolCallResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/AwaitToolCall",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "AwaitToolCall",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn settle_machine_call_result(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleMachineCallResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleMachineCallResultResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/SettleMachineCallResult",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "SettleMachineCallResult",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn close_out_approval_reviewer_call(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CloseOutApprovalReviewerCallRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CloseOutApprovalReviewerCallResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/CloseOutApprovalReviewerCall",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "CloseOutApprovalReviewerCall",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn settle_sub_agent_call(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleSubAgentCallRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleSubAgentCallResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/SettleSubAgentCall",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "SettleSubAgentCall",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn resolve_transient_attachment(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ResolveTransientAttachmentRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ResolveTransientAttachmentResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/ResolveTransientAttachment",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "ResolveTransientAttachment",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn resolve_attachment(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ResolveAttachmentRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ResolveAttachmentResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/ResolveAttachment",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "ResolveAttachment",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn claim_mcp_tool_result(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ClaimMcpToolResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ClaimMcpToolResultResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/ClaimMcpToolResult",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "ClaimMcpToolResult",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn commit_mcp_tool_result(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitMcpToolResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitMcpToolResultResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/CommitMcpToolResult",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "CommitMcpToolResult",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn relinquish_mcp_tool_result(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::RelinquishMcpToolResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::RelinquishMcpToolResultResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/RelinquishMcpToolResult",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "RelinquishMcpToolResult",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn commit_runtime_termination(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitRuntimeTerminationRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitRuntimeTerminationResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/CommitRuntimeTermination",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "CommitRuntimeTermination",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn store_thread_prompt(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::StoreThreadPromptRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::StoreThreadPromptResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/StoreThreadPrompt",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "StoreThreadPrompt",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn append_runtime_notification(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AppendRuntimeNotificationRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AppendRuntimeNotificationResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/AppendRuntimeNotification",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "AppendRuntimeNotification",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn read_drive_settings(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadDriveSettingsRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadDriveSettingsResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/ReadDriveSettings",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "ReadDriveSettings",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn check_runtime_bindings(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CheckRuntimeBindingsRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CheckRuntimeBindingsResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/CheckRuntimeBindings",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "CheckRuntimeBindings",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn store_summary(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::StoreSummaryRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::StoreSummaryResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/StoreSummary",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "StoreSummary",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn commit_compaction(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitCompactionRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitCompactionResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/CommitCompaction",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "CommitCompaction",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn void_summary(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::VoidSummaryRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::VoidSummaryResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/VoidSummary",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "VoidSummary",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn record_model_request_spans(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::RecordModelRequestSpansRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::RecordModelRequestSpansResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/RecordModelRequestSpans",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "RecordModelRequestSpans",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn list_local_mcp_tools(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ListLocalMcpToolsRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ListLocalMcpToolsResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/ListLocalMcpTools",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "ListLocalMcpTools",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn read_mcp_tool_result(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadMcpToolResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadMcpToolResultResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/ReadMcpToolResult",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "ReadMcpToolResult",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn settle_lost_script(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleLostScriptRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleLostScriptResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/SettleLostScript",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "SettleLostScript",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn read_running_scripts(
            &mut self,
            request: impl tonic::IntoRequest<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadRunningScriptsRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadRunningScriptsResponse,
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
                "/tetral.agent_controller.v1.AgentControllerService/ReadRunningScripts",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "tetral.agent_controller.v1.AgentControllerService",
                        "ReadRunningScripts",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
    }
}
/// Generated server implementations.
pub mod agent_controller_service_server {
    #![allow(
        unused_variables,
        dead_code,
        missing_docs,
        clippy::wildcard_imports,
        clippy::let_unit_value,
    )]
    use tonic::codegen::*;
    /// Generated trait containing gRPC methods that should be implemented for use with AgentControllerServiceServer.
    #[async_trait]
    pub trait AgentControllerService: std::marker::Send + std::marker::Sync + 'static {
        async fn register_runtime_process(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::RegisterRuntimeProcessRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::RegisterRuntimeProcessResponse,
            >,
            tonic::Status,
        >;
        async fn report_runtime_process(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReportRuntimeProcessRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReportRuntimeProcessResponse,
            >,
            tonic::Status,
        >;
        async fn release_runtime_binding(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReleaseRuntimeBindingRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReleaseRuntimeBindingResponse,
            >,
            tonic::Status,
        >;
        async fn load_context(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::LoadContextRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::LoadContextResponse,
            >,
            tonic::Status,
        >;
        async fn read_input_content(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadInputContentRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadInputContentResponse,
            >,
            tonic::Status,
        >;
        async fn refresh_runtime_binding_token(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::RefreshRuntimeBindingTokenRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::RefreshRuntimeBindingTokenResponse,
            >,
            tonic::Status,
        >;
        async fn commit_inputs(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitInputsRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitInputsResponse,
            >,
            tonic::Status,
        >;
        async fn commit_task_notification_result(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitTaskNotificationResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitTaskNotificationResultResponse,
            >,
            tonic::Status,
        >;
        async fn write_event(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::WriteEventRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::WriteEventResponse,
            >,
            tonic::Status,
        >;
        async fn settle_tool_result(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleToolResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleToolResultResponse,
            >,
            tonic::Status,
        >;
        async fn write_request_end(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::WriteRequestEndRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::WriteRequestEndResponse,
            >,
            tonic::Status,
        >;
        async fn finish_idle(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::FinishIdleRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::FinishIdleResponse,
            >,
            tonic::Status,
        >;
        async fn create_subagent_thread(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CreateSubagentThreadRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CreateSubagentThreadResponse,
            >,
            tonic::Status,
        >;
        async fn ensure_approval_reviewer_trunk(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::EnsureApprovalReviewerTrunkRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::EnsureApprovalReviewerTrunkResponse,
            >,
            tonic::Status,
        >;
        async fn ensure_approval_reviewer_sidecar(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::EnsureApprovalReviewerSidecarRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::EnsureApprovalReviewerSidecarResponse,
            >,
            tonic::Status,
        >;
        async fn admit_approval_review_input(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitApprovalReviewInputRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitApprovalReviewInputResponse,
            >,
            tonic::Status,
        >;
        async fn resolve_child_thread(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ResolveChildThreadRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ResolveChildThreadResponse,
            >,
            tonic::Status,
        >;
        async fn list_child_threads(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ListChildThreadsRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ListChildThreadsResponse,
            >,
            tonic::Status,
        >;
        async fn deliver_inter_agent_mail(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::DeliverInterAgentMailRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::DeliverInterAgentMailResponse,
            >,
            tonic::Status,
        >;
        async fn read_agent_mail(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadAgentMailRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadAgentMailResponse,
            >,
            tonic::Status,
        >;
        async fn admit_child_interrupt(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitChildInterruptRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitChildInterruptResponse,
            >,
            tonic::Status,
        >;
        async fn await_child_interrupt(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AwaitChildInterruptRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AwaitChildInterruptResponse,
            >,
            tonic::Status,
        >;
        async fn close_approval_reviewer(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CloseApprovalReviewerRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CloseApprovalReviewerResponse,
            >,
            tonic::Status,
        >;
        async fn mark_child_thread_active(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::MarkChildThreadActiveRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::MarkChildThreadActiveResponse,
            >,
            tonic::Status,
        >;
        async fn admit_tool_call(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitToolCallRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitToolCallResponse,
            >,
            tonic::Status,
        >;
        async fn admit_tool_control(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitToolControlRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitToolControlResponse,
            >,
            tonic::Status,
        >;
        async fn cancel_tool_call(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CancelToolCallRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CancelToolCallResponse,
            >,
            tonic::Status,
        >;
        async fn await_tool_call(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AwaitToolCallRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AwaitToolCallResponse,
            >,
            tonic::Status,
        >;
        async fn settle_machine_call_result(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleMachineCallResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleMachineCallResultResponse,
            >,
            tonic::Status,
        >;
        async fn close_out_approval_reviewer_call(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CloseOutApprovalReviewerCallRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CloseOutApprovalReviewerCallResponse,
            >,
            tonic::Status,
        >;
        async fn settle_sub_agent_call(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleSubAgentCallRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleSubAgentCallResponse,
            >,
            tonic::Status,
        >;
        async fn resolve_transient_attachment(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ResolveTransientAttachmentRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ResolveTransientAttachmentResponse,
            >,
            tonic::Status,
        >;
        async fn resolve_attachment(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ResolveAttachmentRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ResolveAttachmentResponse,
            >,
            tonic::Status,
        >;
        async fn claim_mcp_tool_result(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ClaimMcpToolResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ClaimMcpToolResultResponse,
            >,
            tonic::Status,
        >;
        async fn commit_mcp_tool_result(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitMcpToolResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitMcpToolResultResponse,
            >,
            tonic::Status,
        >;
        async fn relinquish_mcp_tool_result(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::RelinquishMcpToolResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::RelinquishMcpToolResultResponse,
            >,
            tonic::Status,
        >;
        async fn commit_runtime_termination(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitRuntimeTerminationRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitRuntimeTerminationResponse,
            >,
            tonic::Status,
        >;
        async fn store_thread_prompt(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::StoreThreadPromptRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::StoreThreadPromptResponse,
            >,
            tonic::Status,
        >;
        async fn append_runtime_notification(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AppendRuntimeNotificationRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::AppendRuntimeNotificationResponse,
            >,
            tonic::Status,
        >;
        async fn read_drive_settings(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadDriveSettingsRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadDriveSettingsResponse,
            >,
            tonic::Status,
        >;
        async fn check_runtime_bindings(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CheckRuntimeBindingsRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CheckRuntimeBindingsResponse,
            >,
            tonic::Status,
        >;
        async fn store_summary(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::StoreSummaryRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::StoreSummaryResponse,
            >,
            tonic::Status,
        >;
        async fn commit_compaction(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitCompactionRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitCompactionResponse,
            >,
            tonic::Status,
        >;
        async fn void_summary(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::VoidSummaryRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::VoidSummaryResponse,
            >,
            tonic::Status,
        >;
        async fn record_model_request_spans(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::RecordModelRequestSpansRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::RecordModelRequestSpansResponse,
            >,
            tonic::Status,
        >;
        async fn list_local_mcp_tools(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ListLocalMcpToolsRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ListLocalMcpToolsResponse,
            >,
            tonic::Status,
        >;
        async fn read_mcp_tool_result(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadMcpToolResultRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadMcpToolResultResponse,
            >,
            tonic::Status,
        >;
        async fn settle_lost_script(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleLostScriptRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleLostScriptResponse,
            >,
            tonic::Status,
        >;
        async fn read_running_scripts(
            &self,
            request: tonic::Request<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadRunningScriptsRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<
                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadRunningScriptsResponse,
            >,
            tonic::Status,
        >;
    }
    #[derive(Debug)]
    pub struct AgentControllerServiceServer<T> {
        inner: Arc<T>,
        accept_compression_encodings: EnabledCompressionEncodings,
        send_compression_encodings: EnabledCompressionEncodings,
        max_decoding_message_size: Option<usize>,
        max_encoding_message_size: Option<usize>,
    }
    impl<T> AgentControllerServiceServer<T> {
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
    for AgentControllerServiceServer<T>
    where
        T: AgentControllerService,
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
                "/tetral.agent_controller.v1.AgentControllerService/RegisterRuntimeProcess" => {
                    #[allow(non_camel_case_types)]
                    struct RegisterRuntimeProcessSvc<T: AgentControllerService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::RegisterRuntimeProcessRequest,
                    > for RegisterRuntimeProcessSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::RegisterRuntimeProcessResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::RegisterRuntimeProcessRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::register_runtime_process(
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
                "/tetral.agent_controller.v1.AgentControllerService/ReportRuntimeProcess" => {
                    #[allow(non_camel_case_types)]
                    struct ReportRuntimeProcessSvc<T: AgentControllerService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::ReportRuntimeProcessRequest,
                    > for ReportRuntimeProcessSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::ReportRuntimeProcessResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReportRuntimeProcessRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::report_runtime_process(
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
                "/tetral.agent_controller.v1.AgentControllerService/ReleaseRuntimeBinding" => {
                    #[allow(non_camel_case_types)]
                    struct ReleaseRuntimeBindingSvc<T: AgentControllerService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::ReleaseRuntimeBindingRequest,
                    > for ReleaseRuntimeBindingSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::ReleaseRuntimeBindingResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReleaseRuntimeBindingRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::release_runtime_binding(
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
                "/tetral.agent_controller.v1.AgentControllerService/LoadContext" => {
                    #[allow(non_camel_case_types)]
                    struct LoadContextSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::LoadContextRequest,
                    > for LoadContextSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::LoadContextResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::LoadContextRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::load_context(&inner, request)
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
                "/tetral.agent_controller.v1.AgentControllerService/ReadInputContent" => {
                    #[allow(non_camel_case_types)]
                    struct ReadInputContentSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadInputContentRequest,
                    > for ReadInputContentSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadInputContentResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadInputContentRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::read_input_content(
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
                        let method = ReadInputContentSvc(inner);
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
                "/tetral.agent_controller.v1.AgentControllerService/RefreshRuntimeBindingToken" => {
                    #[allow(non_camel_case_types)]
                    struct RefreshRuntimeBindingTokenSvc<T: AgentControllerService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::RefreshRuntimeBindingTokenRequest,
                    > for RefreshRuntimeBindingTokenSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::RefreshRuntimeBindingTokenResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::RefreshRuntimeBindingTokenRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::refresh_runtime_binding_token(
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
                "/tetral.agent_controller.v1.AgentControllerService/CommitInputs" => {
                    #[allow(non_camel_case_types)]
                    struct CommitInputsSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitInputsRequest,
                    > for CommitInputsSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitInputsResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitInputsRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::commit_inputs(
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
                "/tetral.agent_controller.v1.AgentControllerService/CommitTaskNotificationResult" => {
                    #[allow(non_camel_case_types)]
                    struct CommitTaskNotificationResultSvc<T: AgentControllerService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitTaskNotificationResultRequest,
                    > for CommitTaskNotificationResultSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitTaskNotificationResultResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitTaskNotificationResultRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::commit_task_notification_result(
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
                "/tetral.agent_controller.v1.AgentControllerService/WriteEvent" => {
                    #[allow(non_camel_case_types)]
                    struct WriteEventSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::WriteEventRequest,
                    > for WriteEventSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::WriteEventResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::WriteEventRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::write_event(&inner, request)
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
                "/tetral.agent_controller.v1.AgentControllerService/SettleToolResult" => {
                    #[allow(non_camel_case_types)]
                    struct SettleToolResultSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleToolResultRequest,
                    > for SettleToolResultSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleToolResultResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleToolResultRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::settle_tool_result(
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
                "/tetral.agent_controller.v1.AgentControllerService/WriteRequestEnd" => {
                    #[allow(non_camel_case_types)]
                    struct WriteRequestEndSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::WriteRequestEndRequest,
                    > for WriteRequestEndSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::WriteRequestEndResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::WriteRequestEndRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::write_request_end(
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
                "/tetral.agent_controller.v1.AgentControllerService/FinishIdle" => {
                    #[allow(non_camel_case_types)]
                    struct FinishIdleSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::FinishIdleRequest,
                    > for FinishIdleSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::FinishIdleResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::FinishIdleRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::finish_idle(&inner, request)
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
                "/tetral.agent_controller.v1.AgentControllerService/CreateSubagentThread" => {
                    #[allow(non_camel_case_types)]
                    struct CreateSubagentThreadSvc<T: AgentControllerService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::CreateSubagentThreadRequest,
                    > for CreateSubagentThreadSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::CreateSubagentThreadResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::CreateSubagentThreadRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::create_subagent_thread(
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
                "/tetral.agent_controller.v1.AgentControllerService/EnsureApprovalReviewerTrunk" => {
                    #[allow(non_camel_case_types)]
                    struct EnsureApprovalReviewerTrunkSvc<T: AgentControllerService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::EnsureApprovalReviewerTrunkRequest,
                    > for EnsureApprovalReviewerTrunkSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::EnsureApprovalReviewerTrunkResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::EnsureApprovalReviewerTrunkRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::ensure_approval_reviewer_trunk(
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
                "/tetral.agent_controller.v1.AgentControllerService/EnsureApprovalReviewerSidecar" => {
                    #[allow(non_camel_case_types)]
                    struct EnsureApprovalReviewerSidecarSvc<T: AgentControllerService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::EnsureApprovalReviewerSidecarRequest,
                    > for EnsureApprovalReviewerSidecarSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::EnsureApprovalReviewerSidecarResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::EnsureApprovalReviewerSidecarRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::ensure_approval_reviewer_sidecar(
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
                "/tetral.agent_controller.v1.AgentControllerService/AdmitApprovalReviewInput" => {
                    #[allow(non_camel_case_types)]
                    struct AdmitApprovalReviewInputSvc<T: AgentControllerService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitApprovalReviewInputRequest,
                    > for AdmitApprovalReviewInputSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitApprovalReviewInputResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitApprovalReviewInputRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::admit_approval_review_input(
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
                "/tetral.agent_controller.v1.AgentControllerService/ResolveChildThread" => {
                    #[allow(non_camel_case_types)]
                    struct ResolveChildThreadSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::ResolveChildThreadRequest,
                    > for ResolveChildThreadSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::ResolveChildThreadResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::ResolveChildThreadRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::resolve_child_thread(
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
                "/tetral.agent_controller.v1.AgentControllerService/ListChildThreads" => {
                    #[allow(non_camel_case_types)]
                    struct ListChildThreadsSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::ListChildThreadsRequest,
                    > for ListChildThreadsSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::ListChildThreadsResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::ListChildThreadsRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::list_child_threads(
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
                "/tetral.agent_controller.v1.AgentControllerService/DeliverInterAgentMail" => {
                    #[allow(non_camel_case_types)]
                    struct DeliverInterAgentMailSvc<T: AgentControllerService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::DeliverInterAgentMailRequest,
                    > for DeliverInterAgentMailSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::DeliverInterAgentMailResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::DeliverInterAgentMailRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::deliver_inter_agent_mail(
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
                "/tetral.agent_controller.v1.AgentControllerService/ReadAgentMail" => {
                    #[allow(non_camel_case_types)]
                    struct ReadAgentMailSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadAgentMailRequest,
                    > for ReadAgentMailSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadAgentMailResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadAgentMailRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::read_agent_mail(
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
                "/tetral.agent_controller.v1.AgentControllerService/AdmitChildInterrupt" => {
                    #[allow(non_camel_case_types)]
                    struct AdmitChildInterruptSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitChildInterruptRequest,
                    > for AdmitChildInterruptSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitChildInterruptResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitChildInterruptRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::admit_child_interrupt(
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
                "/tetral.agent_controller.v1.AgentControllerService/AwaitChildInterrupt" => {
                    #[allow(non_camel_case_types)]
                    struct AwaitChildInterruptSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::AwaitChildInterruptRequest,
                    > for AwaitChildInterruptSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::AwaitChildInterruptResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::AwaitChildInterruptRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::await_child_interrupt(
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
                "/tetral.agent_controller.v1.AgentControllerService/CloseApprovalReviewer" => {
                    #[allow(non_camel_case_types)]
                    struct CloseApprovalReviewerSvc<T: AgentControllerService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::CloseApprovalReviewerRequest,
                    > for CloseApprovalReviewerSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::CloseApprovalReviewerResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::CloseApprovalReviewerRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::close_approval_reviewer(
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
                "/tetral.agent_controller.v1.AgentControllerService/MarkChildThreadActive" => {
                    #[allow(non_camel_case_types)]
                    struct MarkChildThreadActiveSvc<T: AgentControllerService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::MarkChildThreadActiveRequest,
                    > for MarkChildThreadActiveSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::MarkChildThreadActiveResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::MarkChildThreadActiveRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::mark_child_thread_active(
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
                "/tetral.agent_controller.v1.AgentControllerService/AdmitToolCall" => {
                    #[allow(non_camel_case_types)]
                    struct AdmitToolCallSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitToolCallRequest,
                    > for AdmitToolCallSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitToolCallResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitToolCallRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::admit_tool_call(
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
                "/tetral.agent_controller.v1.AgentControllerService/AdmitToolControl" => {
                    #[allow(non_camel_case_types)]
                    struct AdmitToolControlSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitToolControlRequest,
                    > for AdmitToolControlSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitToolControlResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::AdmitToolControlRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::admit_tool_control(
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
                "/tetral.agent_controller.v1.AgentControllerService/CancelToolCall" => {
                    #[allow(non_camel_case_types)]
                    struct CancelToolCallSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::CancelToolCallRequest,
                    > for CancelToolCallSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::CancelToolCallResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::CancelToolCallRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::cancel_tool_call(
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
                "/tetral.agent_controller.v1.AgentControllerService/AwaitToolCall" => {
                    #[allow(non_camel_case_types)]
                    struct AwaitToolCallSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::AwaitToolCallRequest,
                    > for AwaitToolCallSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::AwaitToolCallResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::AwaitToolCallRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::await_tool_call(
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
                "/tetral.agent_controller.v1.AgentControllerService/SettleMachineCallResult" => {
                    #[allow(non_camel_case_types)]
                    struct SettleMachineCallResultSvc<T: AgentControllerService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleMachineCallResultRequest,
                    > for SettleMachineCallResultSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleMachineCallResultResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleMachineCallResultRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::settle_machine_call_result(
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
                        let method = SettleMachineCallResultSvc(inner);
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
                "/tetral.agent_controller.v1.AgentControllerService/CloseOutApprovalReviewerCall" => {
                    #[allow(non_camel_case_types)]
                    struct CloseOutApprovalReviewerCallSvc<T: AgentControllerService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::CloseOutApprovalReviewerCallRequest,
                    > for CloseOutApprovalReviewerCallSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::CloseOutApprovalReviewerCallResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::CloseOutApprovalReviewerCallRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::close_out_approval_reviewer_call(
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
                        let method = CloseOutApprovalReviewerCallSvc(inner);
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
                "/tetral.agent_controller.v1.AgentControllerService/SettleSubAgentCall" => {
                    #[allow(non_camel_case_types)]
                    struct SettleSubAgentCallSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleSubAgentCallRequest,
                    > for SettleSubAgentCallSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleSubAgentCallResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleSubAgentCallRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::settle_sub_agent_call(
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
                        let method = SettleSubAgentCallSvc(inner);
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
                "/tetral.agent_controller.v1.AgentControllerService/ResolveTransientAttachment" => {
                    #[allow(non_camel_case_types)]
                    struct ResolveTransientAttachmentSvc<T: AgentControllerService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::ResolveTransientAttachmentRequest,
                    > for ResolveTransientAttachmentSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::ResolveTransientAttachmentResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::ResolveTransientAttachmentRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::resolve_transient_attachment(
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
                "/tetral.agent_controller.v1.AgentControllerService/ResolveAttachment" => {
                    #[allow(non_camel_case_types)]
                    struct ResolveAttachmentSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::ResolveAttachmentRequest,
                    > for ResolveAttachmentSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::ResolveAttachmentResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::ResolveAttachmentRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::resolve_attachment(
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
                "/tetral.agent_controller.v1.AgentControllerService/ClaimMcpToolResult" => {
                    #[allow(non_camel_case_types)]
                    struct ClaimMcpToolResultSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::ClaimMcpToolResultRequest,
                    > for ClaimMcpToolResultSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::ClaimMcpToolResultResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::ClaimMcpToolResultRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::claim_mcp_tool_result(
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
                "/tetral.agent_controller.v1.AgentControllerService/CommitMcpToolResult" => {
                    #[allow(non_camel_case_types)]
                    struct CommitMcpToolResultSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitMcpToolResultRequest,
                    > for CommitMcpToolResultSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitMcpToolResultResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitMcpToolResultRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::commit_mcp_tool_result(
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
                "/tetral.agent_controller.v1.AgentControllerService/RelinquishMcpToolResult" => {
                    #[allow(non_camel_case_types)]
                    struct RelinquishMcpToolResultSvc<T: AgentControllerService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::RelinquishMcpToolResultRequest,
                    > for RelinquishMcpToolResultSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::RelinquishMcpToolResultResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::RelinquishMcpToolResultRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::relinquish_mcp_tool_result(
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
                "/tetral.agent_controller.v1.AgentControllerService/CommitRuntimeTermination" => {
                    #[allow(non_camel_case_types)]
                    struct CommitRuntimeTerminationSvc<T: AgentControllerService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitRuntimeTerminationRequest,
                    > for CommitRuntimeTerminationSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitRuntimeTerminationResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitRuntimeTerminationRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::commit_runtime_termination(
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
                "/tetral.agent_controller.v1.AgentControllerService/StoreThreadPrompt" => {
                    #[allow(non_camel_case_types)]
                    struct StoreThreadPromptSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::StoreThreadPromptRequest,
                    > for StoreThreadPromptSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::StoreThreadPromptResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::StoreThreadPromptRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::store_thread_prompt(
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
                        let method = StoreThreadPromptSvc(inner);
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
                "/tetral.agent_controller.v1.AgentControllerService/AppendRuntimeNotification" => {
                    #[allow(non_camel_case_types)]
                    struct AppendRuntimeNotificationSvc<T: AgentControllerService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::AppendRuntimeNotificationRequest,
                    > for AppendRuntimeNotificationSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::AppendRuntimeNotificationResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::AppendRuntimeNotificationRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::append_runtime_notification(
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
                        let method = AppendRuntimeNotificationSvc(inner);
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
                "/tetral.agent_controller.v1.AgentControllerService/ReadDriveSettings" => {
                    #[allow(non_camel_case_types)]
                    struct ReadDriveSettingsSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadDriveSettingsRequest,
                    > for ReadDriveSettingsSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadDriveSettingsResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadDriveSettingsRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::read_drive_settings(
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
                        let method = ReadDriveSettingsSvc(inner);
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
                "/tetral.agent_controller.v1.AgentControllerService/CheckRuntimeBindings" => {
                    #[allow(non_camel_case_types)]
                    struct CheckRuntimeBindingsSvc<T: AgentControllerService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::CheckRuntimeBindingsRequest,
                    > for CheckRuntimeBindingsSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::CheckRuntimeBindingsResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::CheckRuntimeBindingsRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::check_runtime_bindings(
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
                        let method = CheckRuntimeBindingsSvc(inner);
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
                "/tetral.agent_controller.v1.AgentControllerService/StoreSummary" => {
                    #[allow(non_camel_case_types)]
                    struct StoreSummarySvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::StoreSummaryRequest,
                    > for StoreSummarySvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::StoreSummaryResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::StoreSummaryRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::store_summary(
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
                        let method = StoreSummarySvc(inner);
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
                "/tetral.agent_controller.v1.AgentControllerService/CommitCompaction" => {
                    #[allow(non_camel_case_types)]
                    struct CommitCompactionSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitCompactionRequest,
                    > for CommitCompactionSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitCompactionResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::CommitCompactionRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::commit_compaction(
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
                        let method = CommitCompactionSvc(inner);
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
                "/tetral.agent_controller.v1.AgentControllerService/VoidSummary" => {
                    #[allow(non_camel_case_types)]
                    struct VoidSummarySvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::VoidSummaryRequest,
                    > for VoidSummarySvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::VoidSummaryResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::VoidSummaryRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::void_summary(&inner, request)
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
                        let method = VoidSummarySvc(inner);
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
                "/tetral.agent_controller.v1.AgentControllerService/RecordModelRequestSpans" => {
                    #[allow(non_camel_case_types)]
                    struct RecordModelRequestSpansSvc<T: AgentControllerService>(
                        pub Arc<T>,
                    );
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::RecordModelRequestSpansRequest,
                    > for RecordModelRequestSpansSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::RecordModelRequestSpansResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::RecordModelRequestSpansRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::record_model_request_spans(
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
                        let method = RecordModelRequestSpansSvc(inner);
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
                "/tetral.agent_controller.v1.AgentControllerService/ListLocalMcpTools" => {
                    #[allow(non_camel_case_types)]
                    struct ListLocalMcpToolsSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::ListLocalMcpToolsRequest,
                    > for ListLocalMcpToolsSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::ListLocalMcpToolsResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::ListLocalMcpToolsRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::list_local_mcp_tools(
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
                        let method = ListLocalMcpToolsSvc(inner);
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
                "/tetral.agent_controller.v1.AgentControllerService/ReadMcpToolResult" => {
                    #[allow(non_camel_case_types)]
                    struct ReadMcpToolResultSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadMcpToolResultRequest,
                    > for ReadMcpToolResultSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadMcpToolResultResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadMcpToolResultRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::read_mcp_tool_result(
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
                        let method = ReadMcpToolResultSvc(inner);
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
                "/tetral.agent_controller.v1.AgentControllerService/SettleLostScript" => {
                    #[allow(non_camel_case_types)]
                    struct SettleLostScriptSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleLostScriptRequest,
                    > for SettleLostScriptSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleLostScriptResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::SettleLostScriptRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::settle_lost_script(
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
                        let method = SettleLostScriptSvc(inner);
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
                "/tetral.agent_controller.v1.AgentControllerService/ReadRunningScripts" => {
                    #[allow(non_camel_case_types)]
                    struct ReadRunningScriptsSvc<T: AgentControllerService>(pub Arc<T>);
                    impl<
                        T: AgentControllerService,
                    > tonic::server::UnaryService<
                        ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadRunningScriptsRequest,
                    > for ReadRunningScriptsSvc<T> {
                        type Response = ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadRunningScriptsResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                ::tetral_runtime_protocol::tetral::agent_controller::v1::ReadRunningScriptsRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as AgentControllerService>::read_running_scripts(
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
                        let method = ReadRunningScriptsSvc(inner);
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
    impl<T> Clone for AgentControllerServiceServer<T> {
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
    pub const SERVICE_NAME: &str = "tetral.agent_controller.v1.AgentControllerService";
    impl<T> tonic::server::NamedService for AgentControllerServiceServer<T> {
        const NAME: &'static str = SERVICE_NAME;
    }
}
