use std::collections::BTreeMap;
use std::time::Duration;

use serde::Deserialize;
use tetral_runtime_kernel::Instant;

const MIB: u64 = 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MethodDeadline {
    Fixed(Duration),
    SizeScaled {
        base: Duration,
        per_mib: Duration,
        largest: Duration,
    },
    RemainingProviderBudget,
    NoDeadline,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentControllerMethodPolicies {
    rows: BTreeMap<String, MethodRow>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct MethodRow {
    path: String,
    deadline: MethodDeadline,
}

const SERVICE_PATH: &str = "/tetral.agent_controller.v1.AgentControllerService/";

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum PolicyError {
    #[error("agent-controller-method-policy.json does not parse: {0}")]
    Unreadable(String),
    #[error("agent-controller-method-policy.json lists {0} twice")]
    Repeated(String),
    #[error(
        "agent-controller-method-policy.json gives {method} the kind {kind} without the values it needs"
    )]
    Incomplete { method: String, kind: String },
    #[error("agent-controller-method-policy.json gives {0} a path outside AgentControllerService")]
    Path(String),
    #[error("{0} names a method that agent-controller-method-policy.json does not list")]
    UnknownMethod(String),
    #[error("{0} names a method whose deadline takes no override")]
    NotOverridable(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct EncodedBytes(pub u64);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PolicyRow {
    method: String,
    path: String,
    kind: String,
    #[serde(rename = "timeoutMs")]
    timeout_ms: Option<u64>,
    #[serde(rename = "perMiBMs")]
    per_mib_ms: Option<u64>,
    #[serde(rename = "maxTimeoutMs")]
    max_timeout_ms: Option<u64>,
}

impl AgentControllerMethodPolicies {
    pub fn parse(text: &str) -> Result<AgentControllerMethodPolicies, PolicyError> {
        let rows: Vec<PolicyRow> = serde_json::from_str(text)
            .map_err(|error| PolicyError::Unreadable(error.to_string()))?;
        let mut table = BTreeMap::new();
        for row in rows {
            if row.path != format!("{SERVICE_PATH}{}", row.method) {
                return Err(PolicyError::Path(row.method));
            }
            let incomplete = || PolicyError::Incomplete {
                method: row.method.clone(),
                kind: row.kind.clone(),
            };
            let deadline = match (
                row.kind.as_str(),
                row.timeout_ms,
                row.per_mib_ms,
                row.max_timeout_ms,
            ) {
                ("fixed", Some(timeout), None, None) => {
                    MethodDeadline::Fixed(Duration::from_millis(timeout))
                }
                ("size_scaled", Some(base), Some(per_mib), Some(largest)) => {
                    MethodDeadline::SizeScaled {
                        base: Duration::from_millis(base),
                        per_mib: Duration::from_millis(per_mib),
                        largest: Duration::from_millis(largest),
                    }
                }
                ("remaining_provider_budget", None, None, None) => {
                    MethodDeadline::RemainingProviderBudget
                }
                ("no_deadline", None, None, None) => MethodDeadline::NoDeadline,
                _ => return Err(incomplete()),
            };
            let path = row.path.clone();
            if table
                .insert(row.method.clone(), MethodRow { path, deadline })
                .is_some()
            {
                return Err(PolicyError::Repeated(row.method));
            }
        }
        Ok(AgentControllerMethodPolicies { rows: table })
    }

    pub fn methods(&self) -> impl Iterator<Item = (&str, MethodDeadline)> {
        self.rows
            .iter()
            .map(|(method, row)| (method.as_str(), row.deadline))
    }

    pub fn deadline_of(&self, method: &str) -> Option<MethodDeadline> {
        self.rows.get(method).map(|row| row.deadline)
    }

    pub fn path_of(&self, method: &str) -> Option<&str> {
        self.rows.get(method).map(|row| row.path.as_str())
    }

    pub fn with_override(
        mut self,
        method: &str,
        timeout: Duration,
    ) -> Result<AgentControllerMethodPolicies, PolicyError> {
        match self.rows.get_mut(method).map(|row| &mut row.deadline) {
            None => Err(PolicyError::UnknownMethod(method.to_owned())),
            Some(MethodDeadline::Fixed(fixed)) => {
                *fixed = timeout;
                Ok(self)
            }
            Some(MethodDeadline::SizeScaled { base, .. }) => {
                *base = timeout;
                Ok(self)
            }
            Some(MethodDeadline::RemainingProviderBudget | MethodDeadline::NoDeadline) => {
                Err(PolicyError::NotOverridable(method.to_owned()))
            }
        }
    }
}

pub fn agent_controller_method_timeout_key(method: &str) -> String {
    match method {
        "RegisterRuntimeProcess" => "TETRAL_RUNTIME_REGISTER_TIMEOUT_MS".to_owned(),
        "ReportRuntimeProcess" => "TETRAL_RUNTIME_REPORT_TIMEOUT_MS".to_owned(),
        _ => {
            let mut key = String::from("TETRAL_AGENT_CONTROLLER");
            for letter in method.chars() {
                if letter.is_ascii_uppercase() {
                    key.push('_');
                }
                key.push(letter.to_ascii_uppercase());
            }
            key.push_str("_TIMEOUT_MS");
            key
        }
    }
}

pub fn agent_controller_method_deadline(
    policies: &AgentControllerMethodPolicies,
    method: &str,
    now: Instant,
    remaining: Option<Instant>,
    request_bytes: Option<EncodedBytes>,
) -> Option<Instant> {
    let Some(policy) = policies.deadline_of(method) else {
        panic!("an Agent Controller call names a method that the policy table does not list");
    };
    let timeout = match policy {
        MethodDeadline::NoDeadline => return remaining,
        MethodDeadline::RemainingProviderBudget => {
            let Some(remaining) = remaining else {
                panic!(
                    "an Agent Controller call whose deadline is the provider's remaining budget was made without that budget"
                );
            };
            return Some(remaining);
        }
        MethodDeadline::Fixed(timeout) => timeout,
        MethodDeadline::SizeScaled {
            base,
            per_mib,
            largest,
        } => {
            let Some(EncodedBytes(bytes)) = request_bytes else {
                panic!("a size-scaled Agent Controller call was made without its encoded size");
            };
            let per_mib_ms = u64::try_from(per_mib.as_millis()).unwrap_or(u64::MAX);
            let scaled_ms = per_mib_ms.saturating_mul(bytes).div_ceil(MIB);
            base.saturating_add(Duration::from_millis(scaled_ms))
                .min(largest.max(base))
        }
    };
    let own = now + timeout;
    Some(remaining.map_or(own, |remaining| remaining.min(own)))
}
