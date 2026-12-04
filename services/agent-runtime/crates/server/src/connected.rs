use std::collections::BTreeMap;
use std::process::ExitCode;

use tetral_observability::{Cause, Metrics};
use tetral_runtime_core::ports::reviewer_port::ReviewerPort;
use tetral_runtime_kernel::{ProcessIdentity, run_process};
use tetral_runtime_ports::agent_controller_calls::GrpcAgentControllerCalls;
use tetral_runtime_ports::gateway_client::GrpcGatewayClient;
use tetral_runtime_ports::token::RoleTokens;
use tetral_runtime_ports::transport::internal_channel;

use crate::SERVICE;
use crate::config::{RuntimeConfig, environment_keys, parse_config, resource_identity};
use crate::server::{
    CauseCategory, ServerLevel, ServerPorts, StartFailure, UNKNOWN_CAUSE, start_server,
};

const TABLE: &str = include_str!("../../../observability.json");

type ConnectedLevel<V> =
    ServerLevel<GrpcAgentControllerCalls<RoleTokens>, RoleTokens, GrpcGatewayClient<RoleTokens>, V>;

pub fn run_connected<V, F>(reviewer: F) -> ExitCode
where
    V: ReviewerPort,
    F: FnOnce() -> V + Send + 'static,
{
    let values: BTreeMap<String, String> = environment_keys()
        .into_iter()
        .filter_map(|key| std::env::var(&key).ok().map(|value| (key, value)))
        .collect();
    let identity = resource_identity(&values);
    let parsed = parse_config(&values);
    run_process(
        ProcessIdentity {
            service: SERVICE,
            table: TABLE,
            environment: identity.deployment_environment,
            version: identity.service_version,
        },
        move |scope, start| {
            start_server(scope, start, parsed, move |config, metrics| {
                connected_level(config, metrics, reviewer)
            })
        },
    )
}

fn connected_level<V, F>(
    config: RuntimeConfig,
    metrics: &Metrics,
    reviewer: F,
) -> Result<ConnectedLevel<V>, StartFailure>
where
    F: FnOnce() -> V,
{
    let dependency = |cause| StartFailure {
        category: CauseCategory::DependencyReadiness,
        code: UNKNOWN_CAUSE,
        cause,
    };
    let tokens = RoleTokens::new(
        &config.role.token,
        &config.role.public_key,
        &config.runtime_id,
    )
    .map_err(|error| dependency(Cause::of(&error)))?;
    let channel = internal_channel(&config.agent_controller_address)
        .map_err(|error| dependency(Cause::of(&error)))?;
    let calls = GrpcAgentControllerCalls::new(
        channel,
        config.agent_controller_policies.clone(),
        tokens.clone(),
    );
    let gateway = internal_channel(&config.gateway_address)
        .map(|channel| GrpcGatewayClient::new(channel, tokens.clone()))
        .map_err(|error| dependency(Cause::of(&error)))?;
    Ok(ServerLevel::new(
        config,
        ServerPorts {
            calls,
            tokens,
            gateway,
            reviewer: reviewer(),
        },
        metrics,
    ))
}
