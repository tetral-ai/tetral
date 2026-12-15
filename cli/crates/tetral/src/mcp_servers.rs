use appserver::lock::{self, LockError};
use serde_json::{Map, Value, json};
use state::config::{self, Config, EncodeError, McpServer, McpServerName};
use state::paths::{self, StateRoot};

use crate::commands::{config_failed, invalid_arguments, io_failed};
use crate::output::{Code, CommandError};

pub fn add(
    root: &StateRoot,
    name: McpServerName,
    server: McpServer,
) -> Result<Value, CommandError> {
    change(root, |config| {
        if config.mcp_servers.contains_key(&name) {
            return Err(invalid_arguments(format!(
                "a server named {} is already configured",
                name.as_str()
            )));
        }
        config.mcp_servers.insert(name, server);
        Ok(())
    })
}

pub fn remove(root: &StateRoot, name: &str) -> Result<Value, CommandError> {
    change(root, |config| {
        let before = config.mcp_servers.len();
        config
            .mcp_servers
            .retain(|configured, _| configured.as_str() != name);
        if config.mcp_servers.len() == before {
            return Err(invalid_arguments(format!(
                "no server named {name} is configured"
            )));
        }
        Ok(())
    })
}

pub fn list(root: &StateRoot) -> Result<Value, CommandError> {
    let servers: Map<String, Value> = config::read(root)
        .map_err(config_failed)?
        .map(|config| config.mcp_servers)
        .unwrap_or_default()
        .into_iter()
        .map(|(name, server)| {
            let table = match server {
                McpServer::Stdio { command, args } => json!({ "command": command, "args": args }),
                McpServer::Http { url } => json!({ "url": url }),
            };
            (name.as_str().to_owned(), table)
        })
        .collect();
    Ok(json!({ "servers": servers }))
}

fn change(
    root: &StateRoot,
    edit: impl FnOnce(&mut Config) -> Result<(), CommandError>,
) -> Result<Value, CommandError> {
    let missing = || {
        CommandError::new(
            Code::InvalidConfiguration,
            format!("{} is missing", root.join(paths::CONFIG).display()),
        )
    };
    if !root.join(paths::RUN).is_dir() {
        return Err(missing());
    }
    let _lock = lock::acquire(root).map_err(|error| match error {
        LockError::Held => CommandError::new(
            Code::ServerRunning,
            "an App Server or another command owns the state root",
        ),
        LockError::Io(failure) => io_failed(failure),
    })?;
    let mut config = config::read(root)
        .map_err(config_failed)?
        .ok_or_else(missing)?;
    edit(&mut config)?;
    let encoded = config.encode().map_err(|error| match error {
        EncodeError::TooLarge => {
            invalid_arguments("the server cannot fit in the configuration's 65,536-byte limit")
        }
        EncodeError::Format => CommandError::new(Code::IoFailed, error.to_string()),
    })?;
    encoded.replace(root).map_err(io_failed)?;
    Ok(json!({}))
}
