use std::sync::Arc;

use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_server::Health;
use tonic_health::pb::{HealthCheckRequest, HealthCheckResponse};

use crate::role::RoleKey;
use crate::service::{SESSION_HEADER, engine_session};
use crate::supervisor::Supervisor;

const CODE_MODE_SERVICE: &str = "codex.code_mode.v1.CodeModeHost";

pub struct HealthService {
    supervisor: Arc<Supervisor>,
    key: RoleKey,
}

impl HealthService {
    pub fn new(supervisor: Arc<Supervisor>, key: RoleKey) -> HealthService {
        HealthService { supervisor, key }
    }
}

#[tonic::async_trait]
impl Health for HealthService {
    type WatchStream = ReceiverStream<Result<HealthCheckResponse, Status>>;

    async fn check(
        &self,
        request: Request<HealthCheckRequest>,
    ) -> Result<Response<HealthCheckResponse>, Status> {
        if request.metadata().contains_key(SESSION_HEADER) {
            self.key.admit_runtime(request.metadata())?;
            let tenant = engine_session(request.metadata())?;
            self.supervisor.touch(&tenant);
        }
        let service = request.get_ref().service.as_str();
        if !service.is_empty() && service != CODE_MODE_SERVICE {
            return Err(Status::not_found("the script host serves no such service"));
        }
        let status = if self.supervisor.draining() {
            ServingStatus::NotServing
        } else {
            ServingStatus::Serving
        };
        Ok(Response::new(HealthCheckResponse {
            status: status.into(),
        }))
    }

    async fn watch(
        &self,
        _request: Request<HealthCheckRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        Err(Status::unimplemented("the script host answers Check only"))
    }
}
