use tetral_observability::Cause;
use tetral_runtime_core::answers::TokenReviewAnswer;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::BearerToken;
use tetral_runtime_core::ports::TokenPort;

use crate::config::{JOB_RUNNER_AUDIENCE, ServiceAccount};

const SERVICE_ACCOUNT_PREFIX: &str = "system:serviceaccount:";
const POD_SERVICE: &str = "/tetral.agent_runtime.v1.AgentRuntimePodService/";
pub const JOB_RUNNER_METHODS: [&str; 9] = [
    "RecoverThread",
    "AcceptInput",
    "AcceptNonStartingInput",
    "AcceptAgentMail",
    "AcceptTaskNotification",
    "Interrupt",
    "ResolveToolConfirmation",
    "ApplyRuntimeConfig",
    "CleanupSession",
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub code: GrpcCode,
    pub message: &'static str,
    pub caller: String,
    pub cause: Option<Cause>,
}

fn unauthenticated(cause: Option<Cause>) -> Refusal {
    Refusal {
        code: GrpcCode::Unauthenticated,
        message: "unauthenticated",
        caller: String::new(),
        cause,
    }
}

pub fn bearer_token<'a>(values: impl IntoIterator<Item = &'a str>) -> Option<String> {
    let mut values = values.into_iter();
    let (Some(only), None) = (values.next(), values.next()) else {
        return None;
    };
    let mut parts = only.trim().split(' ');
    match (parts.next(), parts.next(), parts.next()) {
        (Some(scheme), Some(token), None)
            if scheme.eq_ignore_ascii_case("bearer") && !token.is_empty() =>
        {
            Some(token.to_owned())
        }
        _ => None,
    }
}

pub fn service_account_of(username: &str) -> Option<ServiceAccount> {
    let rest = username.strip_prefix(SERVICE_ACCOUNT_PREFIX)?;
    let mut parts = rest.split(':');
    match (parts.next(), parts.next(), parts.next()) {
        (Some(namespace), Some(name), None) if !namespace.is_empty() && !name.is_empty() => {
            Some(ServiceAccount {
                namespace: namespace.to_owned(),
                name: name.to_owned(),
            })
        }
        _ => None,
    }
}

pub fn is_job_runner_method(path: &str) -> bool {
    path.strip_prefix(POD_SERVICE)
        .is_some_and(|method| JOB_RUNNER_METHODS.contains(&method))
}

pub async fn authorize<T: TokenPort>(
    tokens: &T,
    job_runner: &ServiceAccount,
    path: &str,
    token: Option<String>,
) -> Result<String, Refusal> {
    let Some(token) = token else {
        return Err(unauthenticated(None));
    };
    let (username, audiences) = match tokens.review(BearerToken(token)).await {
        Err(failure) => return Err(unauthenticated(failure.cause().cloned())),
        Ok(TokenReviewAnswer::NotAuthenticated) => return Err(unauthenticated(None)),
        Ok(TokenReviewAnswer::Authenticated {
            username,
            audiences,
        }) => (username, audiences),
    };
    if !audiences
        .iter()
        .any(|audience| audience == JOB_RUNNER_AUDIENCE)
    {
        return Err(unauthenticated(None));
    }
    let Some(account) = service_account_of(&username) else {
        return Err(unauthenticated(None));
    };
    let caller = format!("{}/{}", account.namespace, account.name);
    if !is_job_runner_method(path) || account != *job_runner {
        return Err(Refusal {
            code: GrpcCode::PermissionDenied,
            message: "permission denied",
            caller,
            cause: None,
        });
    }
    Ok(caller)
}
