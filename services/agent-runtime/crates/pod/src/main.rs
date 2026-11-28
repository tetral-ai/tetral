use std::collections::BTreeMap;
use std::process::ExitCode;

use tetral_observability::{Cause, Metrics};
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_kernel::{ProcessIdentity, run_process};
use tetral_runtime_pod::SERVICE;
use tetral_runtime_pod::config::{
    RuntimeConfig, environment_keys, parse_config, resource_identity,
};
use tetral_runtime_pod::handlers::UnservedCommands;
use tetral_runtime_pod::pod::{
    CauseCategory, PodLevel, PodPorts, StartFailure, UNKNOWN_CAUSE, start_pod,
};
use tetral_runtime_ports::bridge_calls::GrpcBridgeCalls;
use tetral_runtime_ports::routing_proxy::EnvoyRoutingProxy;
use tetral_runtime_ports::token::KubernetesTokenPort;
use tetral_runtime_ports::transport::internal_channel;

const TABLE: &str = include_str!("../../../observability.json");

fn main() -> ExitCode {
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
        move |scope, start| start_pod(scope, start, parsed, production_level, UnservedCommands),
    )
}

type ProductionLevel =
    PodLevel<GrpcBridgeCalls<KubernetesTokenPort>, KubernetesTokenPort, EnvoyRoutingProxy>;

fn production_level(
    config: RuntimeConfig,
    metrics: &Metrics,
) -> Result<ProductionLevel, StartFailure> {
    let dependency = |code: &'static str, cause| StartFailure {
        category: CauseCategory::DependencyReadiness,
        code,
        cause,
    };
    let tokens = KubernetesTokenPort::new(
        config.outbound_token_path.clone(),
        config.token_review_reviewer_token_path.clone(),
        config.kubernetes_api_ca_cert_path.clone(),
        &config.kubernetes_api_server_url,
    )
    .map_err(|failure: RuntimeFailure| dependency(failure.code(), Cause::of(&failure)))?;
    let channel = internal_channel(&config.bridge_address)
        .map_err(|error| dependency(UNKNOWN_CAUSE, Cause::of(&error)))?;
    let calls = GrpcBridgeCalls::new(channel, config.bridge_policies.clone(), tokens.clone());
    Ok(PodLevel::new(
        config,
        PodPorts {
            calls,
            tokens,
            proxy: EnvoyRoutingProxy::sidecar(),
        },
        metrics,
    ))
}
