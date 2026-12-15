use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use tetral_observability::{DIAGNOSTIC_VARIABLES, DiagnosticConfig};
use tetral_runtime_core::compaction::BackgroundSummaries;
use tetral_runtime_core::ids::{ByteCount, Milliseconds, TokenCount};
use tetral_runtime_core::review::list::ListBounds;
use tetral_runtime_core::review::settings::{DenialCount, EntryCount, ReviewSettings};
use tetral_runtime_core::thread::scripts::CodeMode;
use tetral_runtime_core::tools::catalog::ScriptDefaults;
use tetral_runtime_ports::agent_controller_policy::{
    AgentControllerMethodPolicies, MethodDeadline, PolicyError, agent_controller_method_timeout_key,
};

const AGENT_CONTROLLER_METHOD_POLICY: &str =
    include_str!("../../../agent-controller-method-policy.json");

const IDENTITY_LIMIT: usize = 253;
const ADDRESS_LIMIT: usize = 512;
const SECRET_LIMIT: usize = 512;
const LARGEST_SETTING_NUMBER: u64 = 2_147_483_647;
const EFFORT_LIMIT: usize = 128;
const PATH_LIMIT: usize = 4096;
const LARGEST_DEVELOPER_MESSAGE_BUDGET_BYTES: u64 = 16 * 1024 * 1024;

const RUNTIME_ID: &str = "TETRAL_RUNTIME_ID";
const GRPC_ADDR: &str = "TETRAL_RUNTIME_GRPC_ADDR";
const HTTP_ADDR: &str = "TETRAL_RUNTIME_HTTP_ADDR";
const CAPACITY: &str = "TETRAL_RUNTIME_CAPACITY";
const ROLE_TOKEN: &str = "TETRAL_ROLE_TOKEN";
const ROLE_PUBLIC_KEY: &str = "TETRAL_ROLE_PUBLIC_KEY";
const DEPLOYMENT_ENVIRONMENT: &str = "TETRAL_DEPLOYMENT_ENVIRONMENT";
const SERVICE_VERSION: &str = "TETRAL_SERVICE_VERSION";
const AGENT_CONTROLLER_ADDR: &str = "TETRAL_AGENT_CONTROLLER_GRPC_ADDR";
const GATEWAY_ADDR: &str = "TETRAL_PROVIDER_GATEWAY_GRPC_ADDR";
const REPORT_INTERVAL: &str = "TETRAL_RUNTIME_REPORT_INTERVAL_MS";
const PROCESS_FRESHNESS: &str = "TETRAL_RUNTIME_PROCESS_FRESHNESS_MS";
const THREAD_SWEEP_INTERVAL: &str = "TETRAL_RUNTIME_THREAD_SWEEP_INTERVAL_MS";
const THREAD_IDLE: &str = "TETRAL_RUNTIME_THREAD_IDLE_MS";
const PROVIDER_STREAM_TIMEOUT: &str = "TETRAL_RUNTIME_PROVIDER_STREAM_TIMEOUT_MS";
const COMPACTION_BACKGROUND: &str = "TETRAL_RUNTIME_COMPACTION_BACKGROUND";
const DRAIN_TIMEOUT: &str = "TETRAL_RUNTIME_DRAIN_TIMEOUT_MS";
const REVIEWER_MODEL: &str = "TETRAL_RUNTIME_APPROVAL_REVIEWER_MODEL";
const REVIEWER_EFFORT: &str = "TETRAL_RUNTIME_APPROVAL_REVIEWER_EFFORT";
const REVIEW_TIMEOUT: &str = "TETRAL_RUNTIME_APPROVAL_REVIEW_TIMEOUT_MS";
const REVIEW_MESSAGE_ENTRY_TOKENS: &str = "TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_ENTRY_TOKENS";
const REVIEW_TOOL_ENTRY_TOKENS: &str = "TETRAL_RUNTIME_APPROVAL_REVIEW_TOOL_ENTRY_TOKENS";
const REVIEW_MESSAGE_TOTAL_TOKENS: &str = "TETRAL_RUNTIME_APPROVAL_REVIEW_MESSAGE_TOTAL_TOKENS";
const REVIEW_TOOL_TOTAL_TOKENS: &str = "TETRAL_RUNTIME_APPROVAL_REVIEW_TOOL_TOTAL_TOKENS";
const REVIEW_RECENT_NON_USER_ENTRIES: &str =
    "TETRAL_RUNTIME_APPROVAL_REVIEW_RECENT_NON_USER_ENTRIES";
const REVIEWER_POLICY_FILE: &str = "TETRAL_RUNTIME_APPROVAL_REVIEWER_POLICY_FILE";
const REVIEW_MAX_DENIALS_PER_TURN: &str = "TETRAL_RUNTIME_APPROVAL_REVIEW_MAX_DENIALS_PER_TURN";
const REVIEW_SCRIPT_RESULT_TOKENS: &str = "TETRAL_RUNTIME_APPROVAL_REVIEW_SCRIPT_RESULT_TOKENS";
const REVIEW_LIST_MAX_BYTES: &str = "TETRAL_RUNTIME_REVIEW_LIST_MAX_BYTES";
const SCRIPT_HOST_ADDR: &str = "TETRAL_RUNTIME_SCRIPT_HOST_ADDR";
const SCRIPT_HOST_HEARTBEAT: &str = "TETRAL_RUNTIME_SCRIPT_HOST_HEARTBEAT_MS";
const MCP_CONNECTOR_ADDR: &str = "TETRAL_MCP_CONNECTOR_GRPC_ADDR";
const MCP_CALL_TIMEOUT: &str = "TETRAL_RUNTIME_MCP_CALL_TIMEOUT_MS";
const CODE_MODE_YIELD_TIME: &str = "TETRAL_RUNTIME_CODE_MODE_YIELD_TIME_MS";
const CODE_MODE_MAX_OUTPUT_TOKENS: &str = "TETRAL_RUNTIME_CODE_MODE_MAX_OUTPUT_TOKENS";
const CODE_MODE_SEARCH_LIMIT: &str = "TETRAL_RUNTIME_CODE_MODE_SEARCH_LIMIT";
const CODE_MODE_MAX_HEAP_BYTES: &str = "TETRAL_RUNTIME_CODE_MODE_MAX_HEAP_BYTES";
const CODE_MODE_MAX_YIELD_TIME: &str = "TETRAL_RUNTIME_CODE_MODE_MAX_YIELD_TIME_MS";
const REPORT_METHOD: &str = "ReportRuntimeProcess";

const SETTINGS: &[(&str, Option<&str>)] = &[
    (RUNTIME_ID, None),
    (GRPC_ADDR, None),
    (HTTP_ADDR, None),
    (CAPACITY, Some("256")),
    (ROLE_TOKEN, None),
    (ROLE_PUBLIC_KEY, None),
    (DEPLOYMENT_ENVIRONMENT, None),
    (SERVICE_VERSION, None),
    (AGENT_CONTROLLER_ADDR, None),
    (GATEWAY_ADDR, None),
    (REPORT_INTERVAL, Some("2000")),
    (PROCESS_FRESHNESS, Some("10000")),
    (THREAD_SWEEP_INTERVAL, Some("60000")),
    (THREAD_IDLE, Some("1800000")),
    (PROVIDER_STREAM_TIMEOUT, Some("1800000")),
    (COMPACTION_BACKGROUND, Some("true")),
    (DRAIN_TIMEOUT, Some("45000")),
    (REVIEWER_MODEL, Some("openai/gpt-6-luna")),
    (REVIEWER_EFFORT, Some("low")),
    (REVIEW_TIMEOUT, Some("90000")),
    (REVIEW_MESSAGE_ENTRY_TOKENS, Some("5000")),
    (REVIEW_TOOL_ENTRY_TOKENS, Some("1000")),
    (REVIEW_MESSAGE_TOTAL_TOKENS, Some("20000")),
    (REVIEW_TOOL_TOTAL_TOKENS, Some("10000")),
    (REVIEW_RECENT_NON_USER_ENTRIES, Some("40")),
    (REVIEW_MAX_DENIALS_PER_TURN, Some("3")),
    (REVIEW_SCRIPT_RESULT_TOKENS, Some("6000")),
    (REVIEW_LIST_MAX_BYTES, Some("8000000")),
    (SCRIPT_HOST_ADDR, None),
    (SCRIPT_HOST_HEARTBEAT, Some("30000")),
    (MCP_CONNECTOR_ADDR, None),
    (MCP_CALL_TIMEOUT, Some("190000")),
    (CODE_MODE_YIELD_TIME, Some("10000")),
    (CODE_MODE_MAX_OUTPUT_TOKENS, Some("10000")),
    (CODE_MODE_SEARCH_LIMIT, Some("8")),
    (CODE_MODE_MAX_HEAP_BYTES, Some("268435456")),
    (CODE_MODE_MAX_YIELD_TIME, Some("300000")),
];

const UNSET_BY_DEFAULT: &[&str] = &[REVIEWER_POLICY_FILE];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Setting {
    pub name: String,
    pub default: Option<String>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct RoleSettings {
    pub token: String,
    pub public_key: String,
}

impl std::fmt::Debug for RoleSettings {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("RoleSettings")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SessionCount(pub u32);

#[derive(Clone, Debug, PartialEq)]
pub struct RuntimeConfig {
    pub runtime_id: String,
    pub deployment_environment: String,
    pub service_version: String,
    pub grpc_listen: SocketAddr,
    pub http_listen: SocketAddr,
    pub role: RoleSettings,
    pub agent_controller_address: String,
    pub gateway_address: String,
    pub report_interval: Duration,
    pub process_freshness: Duration,
    pub capacity: SessionCount,
    pub thread_sweep_interval: Duration,
    pub thread_idle: Duration,
    pub provider_stream_timeout: Duration,
    pub background_summaries: BackgroundSummaries,
    pub script_host_address: String,
    pub script_host_heartbeat: Duration,
    pub mcp_connector_address: String,
    pub mcp_call_timeout: Duration,
    pub code_mode: CodeMode,
    pub drain_timeout: Duration,
    pub approval_review: ReviewSettings,
    pub approval_reviewer_policy_file: Option<PathBuf>,
    pub agent_controller_policies: AgentControllerMethodPolicies,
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
    NotShorterThan(&'static str),
    LargerThanItsLoadAllows,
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
            ConfigProblem::NotShorterThan(other) => format!("must be shorter than {other}"),
            ConfigProblem::LargerThanItsLoadAllows => {
                "must be at most 4194304, a quarter of the bytes that a load may carry".to_owned()
            }
            ConfigProblem::NotOverridable => {
                "names a method whose deadline takes no override".to_owned()
            }
            ConfigProblem::NotFixed => "must be a fixed attempt timeout".to_owned(),
        }
    }
}

pub fn agent_controller_method_policies() -> AgentControllerMethodPolicies {
    match AgentControllerMethodPolicies::parse(AGENT_CONTROLLER_METHOD_POLICY) {
        Ok(policies) => policies,
        Err(error) => {
            panic!("the embedded agent-controller-method-policy.json does not parse: {error}")
        }
    }
}

pub fn settings() -> Vec<Setting> {
    let fixed = SETTINGS
        .iter()
        .copied()
        .chain(UNSET_BY_DEFAULT.iter().map(|name| (*name, None)))
        .map(|(name, default)| Setting {
            name: name.to_owned(),
            default: default.map(str::to_owned),
        });
    let agent_controller = agent_controller_method_policies()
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
                name: agent_controller_method_timeout_key(method),
                default: Some(timeout.as_millis().to_string()),
            })
        })
        .collect::<Vec<_>>();
    fixed.chain(agent_controller).collect()
}

pub fn environment_keys() -> Vec<String> {
    let mut keys: Vec<String> = SETTINGS
        .iter()
        .map(|(name, _)| (*name).to_owned())
        .collect();
    keys.extend(UNSET_BY_DEFAULT.iter().map(|name| (*name).to_owned()));
    keys.extend(DIAGNOSTIC_VARIABLES.iter().map(|name| (*name).to_owned()));
    keys.extend(
        agent_controller_method_policies()
            .methods()
            .map(|(method, _)| agent_controller_method_timeout_key(method)),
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

    fn secret(&self, key: &'static str) -> Result<String, ConfigError> {
        self.bounded(key, 1, SECRET_LIMIT)
    }

    fn socket(&self, key: &'static str) -> Result<SocketAddr, ConfigError> {
        self.address(key)?
            .parse()
            .map_err(|_| problem(key, ConfigProblem::Invalid))
    }

    fn switch(&self, key: &'static str) -> Result<BackgroundSummaries, ConfigError> {
        match self.read(key)? {
            "true" => Ok(BackgroundSummaries::Enabled),
            "false" => Ok(BackgroundSummaries::Disabled),
            _ => Err(problem(key, ConfigProblem::Invalid)),
        }
    }

    fn positive(&self, key: &'static str) -> Result<u64, ConfigError> {
        positive_number(self.read(key)?).ok_or_else(|| problem(key, ConfigProblem::Invalid))
    }

    fn tokens(&self, key: &'static str) -> Result<TokenCount, ConfigError> {
        i64::try_from(self.positive(key)?)
            .map(TokenCount)
            .map_err(|_| problem(key, ConfigProblem::Invalid))
    }

    fn unset_or_bounded(
        &self,
        key: &'static str,
        high: usize,
    ) -> Result<Option<String>, ConfigError> {
        if !UNSET_BY_DEFAULT.contains(&key) {
            panic!("the config module reads as unset a setting that its table gives a default");
        }
        match self.values.get(key) {
            None => Ok(None),
            Some(value) if value.is_empty() || value.len() > high => {
                Err(problem(key, ConfigProblem::Invalid))
            }
            Some(value) => Ok(Some(value.clone())),
        }
    }

    fn approval_review(&self) -> Result<ReviewSettings, ConfigError> {
        let model = self.identity(REVIEWER_MODEL)?;
        if model.chars().any(char::is_whitespace) {
            return Err(problem(REVIEWER_MODEL, ConfigProblem::Invalid));
        }
        let effort = self.bounded(REVIEWER_EFFORT, 1, EFFORT_LIMIT)?;
        if effort.chars().any(char::is_whitespace) {
            return Err(problem(REVIEWER_EFFORT, ConfigProblem::Invalid));
        }
        let message_total = self.tokens(REVIEW_MESSAGE_TOTAL_TOKENS)?;
        let recent = usize::try_from(self.positive(REVIEW_RECENT_NON_USER_ENTRIES)?)
            .map_err(|_| problem(REVIEW_RECENT_NON_USER_ENTRIES, ConfigProblem::Invalid))?;
        let denials = u32::try_from(self.positive(REVIEW_MAX_DENIALS_PER_TURN)?)
            .map_err(|_| problem(REVIEW_MAX_DENIALS_PER_TURN, ConfigProblem::Invalid))?;
        let settings = ReviewSettings {
            model: model.into(),
            effort: effort.into(),
            timeout: Duration::from_millis(self.positive(REVIEW_TIMEOUT)?),
            message_entry: self.tokens(REVIEW_MESSAGE_ENTRY_TOKENS)?,
            tool_entry: self.tokens(REVIEW_TOOL_ENTRY_TOKENS)?,
            message_total,
            tool_total: self.tokens(REVIEW_TOOL_TOTAL_TOKENS)?,
            recent_non_user_entries: EntryCount(recent),
            denials_per_run: DenialCount(denials),
            script_result: self.tokens(REVIEW_SCRIPT_RESULT_TOKENS)?,
            review_list: ByteCount(self.positive(REVIEW_LIST_MAX_BYTES)?),
        };
        if settings.developer_message_budget().0 > LARGEST_DEVELOPER_MESSAGE_BUDGET_BYTES {
            return Err(problem(
                REVIEW_MESSAGE_TOTAL_TOKENS,
                ConfigProblem::LargerThanItsLoadAllows,
            ));
        }
        Ok(settings)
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

fn with_agent_controller_overrides(
    values: &BTreeMap<String, String>,
) -> Result<AgentControllerMethodPolicies, ConfigError> {
    let mut policies = agent_controller_method_policies();
    let methods: Vec<String> = policies
        .methods()
        .map(|(method, _)| method.to_owned())
        .collect();
    for method in methods {
        let key = agent_controller_method_timeout_key(&method);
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
    let runtime_id = environment.identity(RUNTIME_ID)?;
    if runtime_id.chars().any(char::is_whitespace) || runtime_id.len() > 128 {
        return Err(problem(RUNTIME_ID, ConfigProblem::Invalid));
    }
    let grpc_listen = environment.socket(GRPC_ADDR)?;
    let http_listen = environment.socket(HTTP_ADDR)?;
    let deployment_environment = environment.identity(DEPLOYMENT_ENVIRONMENT)?;
    let service_version = environment.identity(SERVICE_VERSION)?;
    let role = RoleSettings {
        token: environment.secret(ROLE_TOKEN)?,
        public_key: environment.secret(ROLE_PUBLIC_KEY)?,
    };
    let agent_controller_address = environment.address(AGENT_CONTROLLER_ADDR)?;
    let gateway_address = environment.address(GATEWAY_ADDR)?;
    let report_interval_ms = environment.positive(REPORT_INTERVAL)?;
    let process_freshness_ms = environment.positive(PROCESS_FRESHNESS)?;
    let capacity = u32::try_from(environment.positive(CAPACITY)?)
        .map_err(|_| problem(CAPACITY, ConfigProblem::Invalid))?;
    let thread_sweep_interval = Duration::from_millis(environment.positive(THREAD_SWEEP_INTERVAL)?);
    let thread_idle = Duration::from_millis(environment.positive(THREAD_IDLE)?);
    let provider_stream_timeout =
        Duration::from_millis(environment.positive(PROVIDER_STREAM_TIMEOUT)?);
    let background_summaries = environment.switch(COMPACTION_BACKGROUND)?;
    let drain_timeout = Duration::from_millis(environment.positive(DRAIN_TIMEOUT)?);
    let script_host_address = environment.address(SCRIPT_HOST_ADDR)?;
    let script_host_heartbeat = Duration::from_millis(environment.positive(SCRIPT_HOST_HEARTBEAT)?);
    let mcp_connector_address = environment.address(MCP_CONNECTOR_ADDR)?;
    let mcp_call_timeout = Duration::from_millis(environment.positive(MCP_CALL_TIMEOUT)?);
    let longest_yield = Milliseconds(environment.positive(CODE_MODE_MAX_YIELD_TIME)?);
    let yield_time = Milliseconds(environment.positive(CODE_MODE_YIELD_TIME)?);
    if yield_time > longest_yield {
        return Err(problem(
            CODE_MODE_YIELD_TIME,
            ConfigProblem::NotShorterThan(CODE_MODE_MAX_YIELD_TIME),
        ));
    }
    let approval_review = environment.approval_review()?;
    let code_mode = CodeMode {
        defaults: ScriptDefaults {
            yield_time,
            output: environment.tokens(CODE_MODE_MAX_OUTPUT_TOKENS)?,
            search_limit: u32::try_from(environment.positive(CODE_MODE_SEARCH_LIMIT)?)
                .map_err(|_| problem(CODE_MODE_SEARCH_LIMIT, ConfigProblem::Invalid))?,
        },
        heap: ByteCount(environment.positive(CODE_MODE_MAX_HEAP_BYTES)?),
        longest_yield,
        review_list: ListBounds {
            result: approval_review.script_result,
            list: approval_review.review_list,
        },
    };
    let approval_reviewer_policy_file = environment
        .unset_or_bounded(REVIEWER_POLICY_FILE, PATH_LIMIT)?
        .map(PathBuf::from);
    let agent_controller_policies = with_agent_controller_overrides(values)?;
    let report_key = agent_controller_method_timeout_key(REPORT_METHOD);
    let Some(MethodDeadline::Fixed(report_timeout)) =
        agent_controller_policies.deadline_of(REPORT_METHOD)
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
        runtime_id,
        deployment_environment,
        service_version,
        grpc_listen,
        http_listen,
        role,
        agent_controller_address,
        gateway_address,
        report_interval,
        process_freshness,
        capacity: SessionCount(capacity),
        thread_sweep_interval,
        thread_idle,
        provider_stream_timeout,
        background_summaries,
        script_host_address,
        script_host_heartbeat,
        mcp_connector_address,
        mcp_call_timeout,
        code_mode,
        drain_timeout,
        approval_review,
        approval_reviewer_policy_file,
        agent_controller_policies,
        diagnostics,
    })
}
