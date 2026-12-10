use tetral_observability::Cause;
use tetral_runtime_core::answers::Role;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::BearerToken;
use tetral_runtime_core::ports::TokenPort;

const RUNTIME_SERVICE: &str = "/tetral.agent_runtime.v1.AgentRuntimeService/";
const AGENT_CONTROLLER: &str = "agent-controller";
pub const AGENT_CONTROLLER_METHODS: [&str; 10] = [
    "RecoverThread",
    "AcceptInput",
    "AcceptNonStartingInput",
    "AcceptAgentMail",
    "AcceptTaskNotification",
    "Interrupt",
    "ResolveToolConfirmation",
    "ResolveCustomToolResult",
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

pub fn is_agent_controller_method(path: &str) -> bool {
    path.strip_prefix(RUNTIME_SERVICE)
        .is_some_and(|method| AGENT_CONTROLLER_METHODS.contains(&method))
}

pub fn authorize<T: TokenPort>(
    tokens: &T,
    path: &str,
    token: Option<String>,
) -> Result<String, Refusal> {
    let Some(token) = token else {
        return Err(unauthenticated(None));
    };
    match tokens.role_of(&BearerToken(token)) {
        None => Err(unauthenticated(None)),
        Some(Role::AgentController) if is_agent_controller_method(path) => {
            Ok(AGENT_CONTROLLER.to_owned())
        }
        Some(role) => Err(Refusal {
            code: GrpcCode::PermissionDenied,
            message: "permission denied",
            caller: match role {
                Role::AgentController => AGENT_CONTROLLER.to_owned(),
                Role::Other => String::new(),
            },
            cause: None,
        }),
    }
}
