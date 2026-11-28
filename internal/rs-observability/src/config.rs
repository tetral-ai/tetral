use std::net::Ipv6Addr;
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Level {
    Debug,
    Info,
    Warn,
    Error,
}

impl Level {
    pub fn as_str(self) -> &'static str {
        match self {
            Level::Debug => "DEBUG",
            Level::Info => "INFO",
            Level::Warn => "WARN",
            Level::Error => "ERROR",
        }
    }

    pub(crate) fn from_tracing(level: &tracing::Level) -> Level {
        if *level == tracing::Level::ERROR {
            Level::Error
        } else if *level == tracing::Level::WARN {
            Level::Warn
        } else if *level == tracing::Level::INFO {
            Level::Info
        } else {
            Level::Debug
        }
    }
}

pub const DIAGNOSTIC_VARIABLES: [&str; 7] = [
    "TETRAL_LOG_LEVEL",
    "TETRAL_LOG_MAX_RECORD_BYTES",
    "TETRAL_LOG_SUMMARY_INTERVAL_MS",
    "TETRAL_LOG_BURST",
    "TETRAL_TRACE_SAMPLE_RATIO",
    "TETRAL_DB_SLOW_QUERY_MS",
    "OTEL_EXPORTER_OTLP_ENDPOINT",
];

const SLOW_QUERY_LIMIT_MS: u64 = 9_223_372_036_854;

#[derive(Clone, Debug, PartialEq)]
pub struct DiagnosticConfig {
    pub level: Level,
    pub max_record_bytes: usize,
    pub summary_interval: Duration,
    pub burst: u32,
    pub trace_sample_ratio: f64,
    pub trace_endpoint: Option<String>,
    pub slow_query: Duration,
}

impl Default for DiagnosticConfig {
    fn default() -> Self {
        DiagnosticConfig {
            level: Level::Info,
            max_record_bytes: 16_384,
            summary_interval: Duration::from_secs(30),
            burst: 1,
            trace_sample_ratio: 1.0,
            trace_endpoint: None,
            slow_query: Duration::from_millis(250),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    #[error("TETRAL_LOG_LEVEL must be debug, info, warn, or error")]
    LogLevel,
    #[error("TETRAL_LOG_MAX_RECORD_BYTES outside supported positive integer range")]
    MaxRecordBytes,
    #[error("TETRAL_LOG_BURST outside supported positive integer range")]
    Burst,
    #[error("TETRAL_LOG_SUMMARY_INTERVAL_MS must be 100 through 3600000 milliseconds")]
    SummaryInterval,
    #[error("TETRAL_TRACE_SAMPLE_RATIO must be a decimal from 0 through 1")]
    TraceSampleRatio,
    #[error(
        "TETRAL_DB_SLOW_QUERY_MS must be a positive integer representable as a millisecond duration"
    )]
    SlowQuery,
    #[error("OTEL_EXPORTER_OTLP_ENDPOINT must be an http or https URL")]
    TraceEndpoint,
}

impl ConfigError {
    pub fn variable(self) -> &'static str {
        match self {
            ConfigError::LogLevel => "TETRAL_LOG_LEVEL",
            ConfigError::MaxRecordBytes => "TETRAL_LOG_MAX_RECORD_BYTES",
            ConfigError::Burst => "TETRAL_LOG_BURST",
            ConfigError::SummaryInterval => "TETRAL_LOG_SUMMARY_INTERVAL_MS",
            ConfigError::TraceSampleRatio => "TETRAL_TRACE_SAMPLE_RATIO",
            ConfigError::SlowQuery => "TETRAL_DB_SLOW_QUERY_MS",
            ConfigError::TraceEndpoint => "OTEL_EXPORTER_OTLP_ENDPOINT",
        }
    }
}

impl DiagnosticConfig {
    pub fn from_process_env() -> Result<DiagnosticConfig, ConfigError> {
        DiagnosticConfig::from_env(|key| std::env::var(key).ok())
    }

    pub fn from_env<F: Fn(&str) -> Option<String>>(
        lookup: F,
    ) -> Result<DiagnosticConfig, ConfigError> {
        let read = |key: &str| lookup(key).filter(|value| !value.is_empty());
        let mut config = DiagnosticConfig::default();
        if let Some(level) = read("TETRAL_LOG_LEVEL") {
            config.level = match level.as_str() {
                "debug" => Level::Debug,
                "info" => Level::Info,
                "warn" => Level::Warn,
                "error" => Level::Error,
                _ => return Err(ConfigError::LogLevel),
            };
        }
        if let Some(raw) = read("TETRAL_LOG_MAX_RECORD_BYTES") {
            config.max_record_bytes = canonical_integer(&raw, 1_024, 65_536)
                .and_then(|bytes| usize::try_from(bytes).ok())
                .ok_or(ConfigError::MaxRecordBytes)?;
        }
        if let Some(raw) = read("TETRAL_LOG_BURST") {
            config.burst = canonical_integer(&raw, 1, 1_000)
                .and_then(|burst| u32::try_from(burst).ok())
                .ok_or(ConfigError::Burst)?;
        }
        if let Some(raw) = read("TETRAL_LOG_SUMMARY_INTERVAL_MS") {
            config.summary_interval = canonical_integer(&raw, 100, 3_600_000)
                .map(Duration::from_millis)
                .ok_or(ConfigError::SummaryInterval)?;
        }
        if let Some(raw) = read("TETRAL_TRACE_SAMPLE_RATIO") {
            config.trace_sample_ratio = sample_ratio(&raw).ok_or(ConfigError::TraceSampleRatio)?;
        }
        if let Some(raw) = read("TETRAL_DB_SLOW_QUERY_MS") {
            config.slow_query = canonical_integer(&raw, 1, SLOW_QUERY_LIMIT_MS)
                .map(Duration::from_millis)
                .ok_or(ConfigError::SlowQuery)?;
        }
        if let Some(endpoint) = read("OTEL_EXPORTER_OTLP_ENDPOINT") {
            if !http_url(&endpoint) {
                return Err(ConfigError::TraceEndpoint);
            }
            config.trace_endpoint = Some(endpoint);
        }
        Ok(config)
    }
}

fn canonical_integer(raw: &str, minimum: u64, maximum: u64) -> Option<u64> {
    let mut digits = raw.chars();
    let leading = digits.next()?;
    if !('1'..='9').contains(&leading) || !digits.all(|digit| digit.is_ascii_digit()) {
        return None;
    }
    raw.parse::<u64>()
        .ok()
        .filter(|value| (minimum..=maximum).contains(value))
}

fn sample_ratio(raw: &str) -> Option<f64> {
    let (whole, fraction) = match raw.split_once('.') {
        Some((whole, fraction)) => (whole, Some(fraction)),
        None => (raw, None),
    };
    let whole_valid = whole == "0" || whole == "1";
    let fraction_valid = fraction.is_none_or(|digits| {
        !digits.is_empty() && digits.chars().all(|digit| digit.is_ascii_digit())
    });
    if !whole_valid || !fraction_valid {
        return None;
    }
    raw.parse::<f64>()
        .ok()
        .filter(|ratio| (0.0..=1.0).contains(ratio))
}

fn http_url(value: &str) -> bool {
    let Ok(uri) = value.parse::<http::Uri>() else {
        return false;
    };
    let scheme = uri.scheme_str().unwrap_or_default();
    let scheme_valid = scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https");
    let port_valid = uri.authority().is_some_and(|authority| {
        let host_and_port = authority.as_str().rsplit('@').next().unwrap_or_default();
        let after_host = match host_and_port.rsplit_once(']') {
            Some((_, after)) => after,
            None => host_and_port,
        };
        if host_and_port.starts_with('[') && !after_host.is_empty() && !after_host.starts_with(':')
        {
            return false;
        }
        match after_host.rsplit_once(':') {
            None => true,
            Some((_, "")) => true,
            Some((_, port)) => {
                port.chars().all(|digit| digit.is_ascii_digit()) && port.parse::<u16>().is_ok()
            }
        }
    });
    let host_valid = uri.host().is_some_and(|host| match host.strip_prefix('[') {
        Some(bracketed) => bracketed
            .strip_suffix(']')
            .is_some_and(|address| address.parse::<Ipv6Addr>().is_ok()),
        None => !host.is_empty() && !host.contains(['[', ']']),
    });
    scheme_valid && port_valid && host_valid
}
