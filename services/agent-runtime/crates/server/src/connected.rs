use std::collections::BTreeMap;
use std::process::ExitCode;

use tetral_observability::{Cause, Metrics};
use tetral_runtime_kernel::{ProcessIdentity, Spawner, run_process};
use tetral_runtime_ports::agent_controller_calls::GrpcAgentControllerCalls;
use tetral_runtime_ports::gateway_client::GrpcGatewayClient;
use tetral_runtime_ports::mcp_connector::McpConnector;
use tetral_runtime_ports::peer_channel::{Peer, PeerChannel};
use tetral_runtime_ports::script_host::ScriptHost;
use tetral_runtime_ports::token::RoleTokens;
use tetral_runtime_ports::transport::internal_channel;

use crate::SERVICE;
use crate::config::{RuntimeConfig, environment_keys, parse_config, resource_identity};
use crate::server::{
    CauseCategory, ServerLevel, ServerPorts, StartFailure, UNKNOWN_CAUSE, start_server,
};

const TABLE: &str = include_str!("../../../observability.json");

type ConnectedLevel =
    ServerLevel<GrpcAgentControllerCalls<RoleTokens>, RoleTokens, GrpcGatewayClient<RoleTokens>>;

pub fn run_connected() -> ExitCode {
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
        move |scope, start| start_server(scope, start, parsed, connected_level),
    )
}

fn connected_level(
    owner: &Spawner,
    config: RuntimeConfig,
    metrics: &Metrics,
) -> Result<ConnectedLevel, StartFailure> {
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
    let channel = PeerChannel::open(
        owner,
        Peer::AgentController,
        &config.agent_controller_address,
    )
    .map_err(|error| dependency(Cause::of(&error)))?;
    let calls = GrpcAgentControllerCalls::new(
        channel,
        config.agent_controller_policies.clone(),
        tokens.clone(),
    );
    let gateway = PeerChannel::open(owner, Peer::ProviderGateway, &config.gateway_address)
        .map(|channel| GrpcGatewayClient::new(channel, tokens.clone()))
        .map_err(|error| dependency(Cause::of(&error)))?;
    let scripts = internal_channel(&config.script_host_address)
        .map(|channel| ScriptHost::at(channel, tokens.clone(), config.script_host_heartbeat))
        .map_err(|error| dependency(Cause::of(&error)))?;
    let connector = internal_channel(&config.mcp_connector_address)
        .map(|channel| McpConnector::at(channel, tokens.clone(), config.mcp_call_timeout))
        .map_err(|error| dependency(Cause::of(&error)))?;
    Ok(ServerLevel::new(
        config,
        ServerPorts {
            calls,
            tokens,
            gateway,
            scripts,
            connector,
        },
        metrics,
    ))
}
