use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use crate::role::RoleKey;

pub const GRPC_ADDRESS: &str = "TETRAL_SCRIPT_HOST_GRPC_ADDR";
pub const HTTP_ADDRESS: &str = "TETRAL_SCRIPT_HOST_HTTP_ADDR";
pub const IDLE_SESSION_CLOSE: &str = "TETRAL_SCRIPT_HOST_IDLE_SESSION_CLOSE_MS";
pub const PEER_TIMEOUT: &str = "TETRAL_SCRIPT_HOST_PEER_TIMEOUT_MS";
pub const DRAIN_LIMIT: &str = "TETRAL_SCRIPT_HOST_DRAIN_LIMIT_MS";
pub const MAX_HOSTS: &str = "TETRAL_SCRIPT_HOST_MAX_HOSTS";
pub const MAX_HOST_SESSIONS: &str = "TETRAL_SCRIPT_HOST_MAX_HOST_SESSIONS";
pub const ENGINE_HOME: &str = "TETRAL_SCRIPT_HOST_ENGINE_HOME";
pub const ALLOW_UNSANDBOXED: &str = "TETRAL_SCRIPT_HOST_ALLOW_UNSANDBOXED_DEV";
pub const ROLE_PUBLIC_KEY: &str = "TETRAL_ROLE_PUBLIC_KEY";
pub const ENVIRONMENT: &str = "TETRAL_DEPLOYMENT_ENVIRONMENT";
pub const VERSION: &str = "TETRAL_SERVICE_VERSION";

pub const DEFAULT_GRPC_ADDRESS: &str = "127.0.0.1:9090";
pub const DEFAULT_HTTP_ADDRESS: &str = "127.0.0.1:9464";
pub const DEFAULT_IDLE_SESSION_CLOSE: Duration = Duration::from_millis(7_200_000);
pub const DEFAULT_PEER_TIMEOUT: Duration = Duration::from_millis(120_000);
pub const DEFAULT_DRAIN_LIMIT: Duration = Duration::from_millis(600_000);
pub const DEFAULT_MAX_HOSTS: usize = 32;
pub const DEFAULT_MAX_HOST_SESSIONS: usize = 16;

pub struct Config {
    pub grpc_address: SocketAddr,
    pub http_address: SocketAddr,
    pub idle_session_close: Duration,
    pub peer_timeout: Duration,
    pub drain_limit: Duration,
    pub max_hosts: usize,
    pub max_host_sessions: usize,
    pub role_key: RoleKey,
    pub engine_home: Option<PathBuf>,
    pub allow_unsandboxed: bool,
    pub environment: Option<String>,
    pub version: Option<String>,
}

#[derive(Debug)]
pub struct ConfigError(String);

impl fmt::Display for ConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for ConfigError {}

impl Config {
    pub fn from_env() -> Result<Config, ConfigError> {
        let role_key = setting(ROLE_PUBLIC_KEY)
            .and_then(|text| RoleKey::parse(&text))
            .ok_or_else(|| {
                ConfigError(format!("{ROLE_PUBLIC_KEY} is not an Ed25519 public key"))
            })?;
        Ok(Config {
            grpc_address: address(GRPC_ADDRESS, DEFAULT_GRPC_ADDRESS)?,
            http_address: address(HTTP_ADDRESS, DEFAULT_HTTP_ADDRESS)?,
            idle_session_close: milliseconds(IDLE_SESSION_CLOSE, DEFAULT_IDLE_SESSION_CLOSE)?,
            peer_timeout: milliseconds(PEER_TIMEOUT, DEFAULT_PEER_TIMEOUT)?,
            drain_limit: milliseconds(DRAIN_LIMIT, DEFAULT_DRAIN_LIMIT)?,
            max_hosts: count(MAX_HOSTS, DEFAULT_MAX_HOSTS)?,
            max_host_sessions: count(MAX_HOST_SESSIONS, DEFAULT_MAX_HOST_SESSIONS)?,
            role_key,
            engine_home: setting(ENGINE_HOME).map(PathBuf::from),
            allow_unsandboxed: setting(ALLOW_UNSANDBOXED).as_deref() == Some("1"),
            environment: setting(ENVIRONMENT),
            version: setting(VERSION),
        })
    }
}

fn setting(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
}

fn address(name: &str, default: &str) -> Result<SocketAddr, ConfigError> {
    let text = setting(name).unwrap_or_else(|| default.to_owned());
    text.trim()
        .parse()
        .map_err(|_| ConfigError(format!("{name} is not an IP address with a port")))
}

fn count(name: &str, default: usize) -> Result<usize, ConfigError> {
    let Some(text) = setting(name) else {
        return Ok(default);
    };
    match text.trim().parse::<usize>() {
        Ok(value) if value > 0 => Ok(value),
        _ => Err(ConfigError(format!("{name} is not a positive number"))),
    }
}

fn milliseconds(name: &str, default: Duration) -> Result<Duration, ConfigError> {
    let Some(text) = setting(name) else {
        return Ok(default);
    };
    match text.trim().parse::<u64>() {
        Ok(value) if value > 0 => Ok(Duration::from_millis(value)),
        _ => Err(ConfigError(format!(
            "{name} is not a positive number of milliseconds"
        ))),
    }
}
