use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::time::Duration;

use tetral_observability::{DIAGNOSTIC_VARIABLES, DiagnosticConfig};
use tetral_runtime_core::bridge_policy::{
    BridgeMethodPolicies, MethodDeadline, PolicyError, bridge_method_timeout_key,
};

const BRIDGE_METHOD_POLICY: &str = include_str!("../../../bridge-method-policy.json");

const IDENTITY_LIMIT: usize = 253;
const ADDRESS_LIMIT: usize = 512;
const SERVICE_ACCOUNT_LIMITS: (usize, usize) = (3, 511);
const LARGEST_SETTING_NUMBER: u64 = 2_147_483_647;
pub const JOB_RUNNER_AUDIENCE: &str = "tetral-internal-grpc";
const ROUTING_PROXY_REQUIRED: &str = "true";
const STANDARD_ROUTED: &str = "standard-routed";
const HARDENED: &str = "hardened";

const POD_NAMESPACE: &str = "TETRAL_RUNTIME_POD_NAMESPACE";
const POD_NAME: &str = "TETRAL_RUNTIME_POD_NAME";
const POD_UID: &str = "TETRAL_RUNTIME_POD_UID";
const POD_IP: &str = "TETRAL_RUNTIME_POD_IP";
const POD_GRPC_PORT: &str = "TETRAL_RUNTIME_POD_GRPC_PORT";
const TRANSPORT_PROFILE: &str = "TETRAL_TRANSPORT_PROFILE";
const ROUTING_PROXY: &str = "TETRAL_ROUTING_PROXY_REQUIRED";
const POD_HTTP_ADDR: &str = "TETRAL_RUNTIME_POD_HTTP_ADDR";
const DEPLOYMENT_ENVIRONMENT: &str = "TETRAL_DEPLOYMENT_ENVIRONMENT";
const SERVICE_VERSION: &str = "TETRAL_SERVICE_VERSION";
const POD_GRPC_AUDIENCE: &str = "TETRAL_RUNTIME_POD_GRPC_AUDIENCE";
const ALLOWED_SERVICE_ACCOUNTS: &str = "TETRAL_INTERNAL_ALLOWED_SERVICE_ACCOUNTS";
const KUBERNETES_API_SERVER_URL: &str = "KUBERNETES_API_SERVER_URL";
const KUBERNETES_API_CA_CERT_PATH: &str = "KUBERNETES_API_CA_CERT_PATH";
const TOKEN_REVIEW_REVIEWER_TOKEN_PATH: &str = "KUBERNETES_TOKEN_REVIEW_REVIEWER_TOKEN_PATH";
const OUTBOUND_TOKEN_PATH: &str = "TETRAL_RUNTIME_POD_OUTBOUND_GRPC_TOKEN_PATH";
const BRIDGE_ADDR: &str = "TETRAL_BRIDGE_API_GRPC_ADDR";
const GATEWAY_ADDR: &str = "TETRAL_GATEWAY_GRPC_ADDR";
const REPORT_INTERVAL: &str = "TETRAL_RUNTIME_REPORT_INTERVAL_MS";
const PROCESS_FRESHNESS: &str = "TETRAL_RUNTIME_PROCESS_FRESHNESS_MS";
const MAX_LOCAL_SESSIONS: &str = "TETRAL_RUNTIME_MAX_LOCAL_SESSIONS";
const THREAD_SWEEP_INTERVAL: &str = "TETRAL_RUNTIME_THREAD_SWEEP_INTERVAL_MS";
const THREAD_IDLE: &str = "TETRAL_RUNTIME_THREAD_IDLE_MS";
const REPORT_METHOD: &str = "ReportRuntimeProcess";

const SETTINGS: &[(&str, Option<&str>)] = &[
    (POD_NAMESPACE, None),
    (POD_NAME, None),
    (POD_UID, None),
    (POD_IP, None),
    (POD_GRPC_PORT, None),
    (TRANSPORT_PROFILE, Some(STANDARD_ROUTED)),
    (ROUTING_PROXY, Some(ROUTING_PROXY_REQUIRED)),
    (POD_HTTP_ADDR, None),
    (DEPLOYMENT_ENVIRONMENT, None),
    (SERVICE_VERSION, None),
    (POD_GRPC_AUDIENCE, None),
    (ALLOWED_SERVICE_ACCOUNTS, None),
    (KUBERNETES_API_SERVER_URL, None),
    (KUBERNETES_API_CA_CERT_PATH, None),
    (TOKEN_REVIEW_REVIEWER_TOKEN_PATH, None),
    (OUTBOUND_TOKEN_PATH, None),
    (BRIDGE_ADDR, None),
    (GATEWAY_ADDR, None),
    (REPORT_INTERVAL, Some("2000")),
    (PROCESS_FRESHNESS, Some("10000")),
    (MAX_LOCAL_SESSIONS, Some("256")),
    (THREAD_SWEEP_INTERVAL, Some("60000")),
    (THREAD_IDLE, Some("1800000")),
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Setting {
    pub name: String,
    pub default: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransportProfile {
    StandardRouted,
    Hardened,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PodIdentity {
    pub namespace: String,
    pub name: String,
    pub uid: String,
    pub ip: IpAddr,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServiceAccount {
    pub namespace: String,
    pub name: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SessionCount(pub u32);

#[derive(Clone, Debug, PartialEq)]
pub struct RuntimeConfig {
    pub pod: PodIdentity,
    pub deployment_environment: String,
    pub service_version: String,
    pub job_runner: ServiceAccount,
    pub profile: TransportProfile,
    pub grpc_listen: SocketAddr,
    pub http_listen: SocketAddr,
    pub kubernetes_api_server_url: String,
    pub kubernetes_api_ca_cert_path: PathBuf,
    pub token_review_reviewer_token_path: PathBuf,
    pub outbound_token_path: PathBuf,
    pub bridge_address: String,
    pub gateway_address: String,
    pub report_interval: Duration,
    pub process_freshness: Duration,
    pub max_local_sessions: SessionCount,
    pub thread_sweep_interval: Duration,
    pub thread_idle: Duration,
    pub bridge_policies: BridgeMethodPolicies,
    pub diagnostics: DiagnosticConfig,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResourceIdentity {
    pub deployment_environment: Option<String>,
    pub service_version: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigProblem {
    Missing,
    Invalid,
    NotTheProfilePort,
    NotShorterThan(&'static str),
    NotOverridable,
    NotFixed,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{key} {}", .problem.describe())]
pub struct ConfigError {
    pub key: String,
    pub problem: ConfigProblem,
}

impl ConfigProblem {
    fn describe(self) -> String {
        match self {
            ConfigProblem::Missing => "is required".to_owned(),
            ConfigProblem::Invalid => "is invalid".to_owned(),
            ConfigProblem::NotTheProfilePort => format!("must equal the {TRANSPORT_PROFILE} port"),
            ConfigProblem::NotShorterThan(other) => format!("must be shorter than {other}"),
            ConfigProblem::NotOverridable => {
                "names a method whose deadline takes no override".to_owned()
            }
            ConfigProblem::NotFixed => "must be a fixed attempt timeout".to_owned(),
        }
    }
}

pub fn bridge_method_policies() -> BridgeMethodPolicies {
    match BridgeMethodPolicies::parse(BRIDGE_METHOD_POLICY) {
        Ok(policies) => policies,
        Err(error) => panic!("the embedded bridge-method-policy.json does not parse: {error}"),
    }
}

pub fn settings() -> Vec<Setting> {
    let fixed = SETTINGS.iter().map(|(name, default)| Setting {
        name: (*name).to_owned(),
        default: default.map(str::to_owned),
    });
    let bridge = bridge_method_policies()
        .methods()
        .filter_map(|(method, deadline)| {
            let timeout = match deadline {
                MethodDeadline::Fixed(timeout) => timeout,
                MethodDeadline::SizeScaled { base, .. } => base,
                MethodDeadline::RemainingProviderBudget | MethodDeadline::NoDeadline => {
                    return None;
                }
            };
            Some(Setting {
                name: bridge_method_timeout_key(method),
                default: Some(timeout.as_millis().to_string()),
            })
        })
        .collect::<Vec<_>>();
    fixed.chain(bridge).collect()
}

pub fn environment_keys() -> Vec<String> {
    let mut keys: Vec<String> = SETTINGS
        .iter()
        .map(|(name, _)| (*name).to_owned())
        .collect();
    keys.extend(DIAGNOSTIC_VARIABLES.iter().map(|name| (*name).to_owned()));
    keys.extend(
        bridge_method_policies()
            .methods()
            .map(|(method, _)| bridge_method_timeout_key(method)),
    );
    keys
}

struct Environment<'a> {
    values: &'a BTreeMap<String, String>,
}

impl Environment<'_> {
    fn read(&self, key: &'static str) -> Result<&str, ConfigError> {
        let Some((_, default)) = SETTINGS.iter().find(|(name, _)| *name == key) else {
            panic!("the config module reads a setting that its table does not list");
        };
        match (self.values.get(key), default) {
            (Some(value), _) => Ok(value.as_str()),
            (None, Some(default)) => Ok(default),
            (None, None) => Err(problem(key, ConfigProblem::Missing)),
        }
    }

    fn bounded(&self, key: &'static str, low: usize, high: usize) -> Result<String, ConfigError> {
        let value = self.read(key)?;
        if value.len() < low || value.len() > high {
            return Err(problem(key, ConfigProblem::Invalid));
        }
        Ok(value.to_owned())
    }

    fn identity(&self, key: &'static str) -> Result<String, ConfigError> {
        self.bounded(key, 1, IDENTITY_LIMIT)
    }

    fn address(&self, key: &'static str) -> Result<String, ConfigError> {
        self.bounded(key, 1, ADDRESS_LIMIT)
    }

    fn literal(&self, key: &'static str, expected: &str) -> Result<(), ConfigError> {
        if self.read(key)? != expected {
            return Err(problem(key, ConfigProblem::Invalid));
        }
        Ok(())
    }

    fn positive(&self, key: &'static str) -> Result<u64, ConfigError> {
        positive_number(self.read(key)?).ok_or_else(|| problem(key, ConfigProblem::Invalid))
    }
}

fn problem(key: &str, problem: ConfigProblem) -> ConfigError {
    ConfigError {
        key: key.to_owned(),
        problem,
    }
}

fn positive_number(value: &str) -> Option<u64> {
    if value.is_empty()
        || value.len() > 12
        || value.starts_with('0')
        || !value.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    value
        .parse::<u64>()
        .ok()
        .filter(|number| *number <= LARGEST_SETTING_NUMBER)
}

fn port(value: &str) -> Option<u16> {
    if value.is_empty() || value.len() > 5 || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    value.parse::<u16>().ok().filter(|port| *port > 0)
}

fn service_account(value: &str) -> Option<ServiceAccount> {
    if value.contains(',') || value.contains('*') {
        return None;
    }
    let mut parts = value.split('/');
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

fn with_bridge_overrides(
    values: &BTreeMap<String, String>,
) -> Result<BridgeMethodPolicies, ConfigError> {
    let mut policies = bridge_method_policies();
    let methods: Vec<String> = policies
        .methods()
        .map(|(method, _)| method.to_owned())
        .collect();
    for method in methods {
        let key = bridge_method_timeout_key(&method);
        let Some(value) = values.get(&key) else {
            continue;
        };
        let Some(timeout) = positive_number(value) else {
            return Err(problem(&key, ConfigProblem::Invalid));
        };
        policies = match policies.with_override(&method, Duration::from_millis(timeout)) {
            Ok(policies) => policies,
            Err(PolicyError::NotOverridable(_)) => {
                return Err(problem(&key, ConfigProblem::NotOverridable));
            }
            Err(error) => panic!("an override of a listed method was refused: {error}"),
        };
    }
    Ok(policies)
}

pub fn resource_identity(values: &BTreeMap<String, String>) -> ResourceIdentity {
    let environment = Environment { values };
    ResourceIdentity {
        deployment_environment: environment.identity(DEPLOYMENT_ENVIRONMENT).ok(),
        service_version: environment.identity(SERVICE_VERSION).ok(),
    }
}

pub fn parse_config(values: &BTreeMap<String, String>) -> Result<RuntimeConfig, ConfigError> {
    let environment = Environment { values };
    let diagnostics = DiagnosticConfig::from_env(|key| values.get(key).cloned())
        .map_err(|error| problem(error.variable(), ConfigProblem::Invalid))?;
    let pod = PodIdentity {
        namespace: environment.identity(POD_NAMESPACE)?,
        name: environment.identity(POD_NAME)?,
        uid: environment.identity(POD_UID)?,
        ip: environment
            .identity(POD_IP)?
            .parse()
            .map_err(|_| problem(POD_IP, ConfigProblem::Invalid))?,
    };
    let profile = match environment.read(TRANSPORT_PROFILE)? {
        STANDARD_ROUTED => TransportProfile::StandardRouted,
        HARDENED => TransportProfile::Hardened,
        _ => return Err(problem(TRANSPORT_PROFILE, ConfigProblem::Invalid)),
    };
    let (listen_ip, profile_port) = match profile {
        TransportProfile::StandardRouted => (IpAddr::V4(Ipv4Addr::UNSPECIFIED), "19090"),
        TransportProfile::Hardened => (IpAddr::V4(Ipv4Addr::LOCALHOST), "9090"),
    };
    let grpc_port = environment.read(POD_GRPC_PORT)?;
    let Some(port_number) = port(grpc_port) else {
        return Err(problem(POD_GRPC_PORT, ConfigProblem::Invalid));
    };
    if grpc_port != profile_port {
        return Err(problem(POD_GRPC_PORT, ConfigProblem::NotTheProfilePort));
    }
    environment.literal(ROUTING_PROXY, ROUTING_PROXY_REQUIRED)?;
    let http_listen = environment
        .address(POD_HTTP_ADDR)?
        .parse()
        .map_err(|_| problem(POD_HTTP_ADDR, ConfigProblem::Invalid))?;
    let deployment_environment = environment.identity(DEPLOYMENT_ENVIRONMENT)?;
    let service_version = environment.identity(SERVICE_VERSION)?;
    environment.literal(POD_GRPC_AUDIENCE, JOB_RUNNER_AUDIENCE)?;
    let (low, high) = SERVICE_ACCOUNT_LIMITS;
    let job_runner = service_account(&environment.bounded(ALLOWED_SERVICE_ACCOUNTS, low, high)?)
        .ok_or_else(|| problem(ALLOWED_SERVICE_ACCOUNTS, ConfigProblem::Invalid))?;
    let kubernetes_api_server_url = environment.address(KUBERNETES_API_SERVER_URL)?;
    let kubernetes_api_ca_cert_path =
        PathBuf::from(environment.address(KUBERNETES_API_CA_CERT_PATH)?);
    let token_review_reviewer_token_path =
        PathBuf::from(environment.address(TOKEN_REVIEW_REVIEWER_TOKEN_PATH)?);
    let outbound_token_path = PathBuf::from(environment.address(OUTBOUND_TOKEN_PATH)?);
    let bridge_address = environment.address(BRIDGE_ADDR)?;
    let gateway_address = environment.address(GATEWAY_ADDR)?;
    let report_interval_ms = environment.positive(REPORT_INTERVAL)?;
    let process_freshness_ms = environment.positive(PROCESS_FRESHNESS)?;
    let max_local_sessions = u32::try_from(environment.positive(MAX_LOCAL_SESSIONS)?)
        .map_err(|_| problem(MAX_LOCAL_SESSIONS, ConfigProblem::Invalid))?;
    let thread_sweep_interval = Duration::from_millis(environment.positive(THREAD_SWEEP_INTERVAL)?);
    let thread_idle = Duration::from_millis(environment.positive(THREAD_IDLE)?);
    let bridge_policies = with_bridge_overrides(values)?;
    let report_key = bridge_method_timeout_key(REPORT_METHOD);
    let Some(MethodDeadline::Fixed(report_timeout)) = bridge_policies.deadline_of(REPORT_METHOD)
    else {
        return Err(problem(&report_key, ConfigProblem::NotFixed));
    };
    let report_interval = Duration::from_millis(report_interval_ms);
    let process_freshness = Duration::from_millis(process_freshness_ms);
    if report_timeout >= report_interval {
        return Err(problem(
            &report_key,
            ConfigProblem::NotShorterThan(REPORT_INTERVAL),
        ));
    }
    if report_interval >= process_freshness {
        return Err(problem(
            REPORT_INTERVAL,
            ConfigProblem::NotShorterThan(PROCESS_FRESHNESS),
        ));
    }
    Ok(RuntimeConfig {
        pod,
        deployment_environment,
        service_version,
        job_runner,
        profile,
        grpc_listen: SocketAddr::new(listen_ip, port_number),
        http_listen,
        kubernetes_api_server_url,
        kubernetes_api_ca_cert_path,
        token_review_reviewer_token_path,
        outbound_token_path,
        bridge_address,
        gateway_address,
        report_interval,
        process_freshness,
        max_local_sessions: SessionCount(max_local_sessions),
        thread_sweep_interval,
        thread_idle,
        bridge_policies,
        diagnostics,
    })
}
