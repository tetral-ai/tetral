use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::files::{self, IoFailure};
use crate::paths::{self, StateRoot};

/// The largest `config.toml` read; a larger one does not follow the format.
pub const CONFIG_MAX_BYTES: usize = 65_536;

pub const MCP_SERVER_NAME_MAX_BYTES: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Config {
    pub server_url: String,
    pub instance_id: String,
    pub drives_enabled: bool,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub mcp_servers: BTreeMap<McpServerName, McpServer>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct McpServerName(String);

impl McpServerName {
    pub fn new(name: &str) -> Option<McpServerName> {
        (!name.is_empty()
            && name.len() <= MCP_SERVER_NAME_MAX_BYTES
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-'))
        .then(|| McpServerName(name.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for McpServerName {
    type Error = &'static str;

    fn try_from(name: String) -> Result<McpServerName, &'static str> {
        McpServerName::new(&name).ok_or("a server name is 1 to 64 letters, digits, _ or -")
    }
}

impl From<McpServerName> for String {
    fn from(name: McpServerName) -> String {
        name.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "McpServerTable", into = "McpServerTable")]
pub enum McpServer {
    Stdio { command: PathBuf, args: Vec<String> },
    Http { url: String },
}

#[derive(Serialize, Deserialize)]
struct McpServerTable {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    command: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    args: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    url: Option<String>,
}

impl McpServer {
    pub fn stdio(command: &str, args: Vec<String>) -> Option<McpServer> {
        Path::new(command).is_absolute().then(|| McpServer::Stdio {
            command: PathBuf::from(command),
            args,
        })
    }

    pub fn http(url: &str) -> Option<McpServer> {
        loopback_http(url).then(|| McpServer::Http {
            url: url.to_owned(),
        })
    }
}

impl TryFrom<McpServerTable> for McpServer {
    type Error = &'static str;

    fn try_from(table: McpServerTable) -> Result<McpServer, &'static str> {
        match table {
            McpServerTable {
                command: Some(command),
                args,
                url: None,
            } => McpServer::stdio(&command, args).ok_or("command is not an absolute path"),
            McpServerTable {
                command: None,
                args,
                url: Some(url),
            } if args.is_empty() => {
                McpServer::http(&url).ok_or("url is not an http URL on the loopback interface")
            }
            _ => Err("a server has either command, with optional args, or url"),
        }
    }
}

impl From<McpServer> for McpServerTable {
    fn from(server: McpServer) -> McpServerTable {
        match server {
            McpServer::Stdio { command, args } => McpServerTable {
                command: Some(command.to_string_lossy().into_owned()),
                args,
                url: None,
            },
            McpServer::Http { url } => McpServerTable {
                command: None,
                args: Vec::new(),
                url: Some(url),
            },
        }
    }
}

fn loopback_http(url: &str) -> bool {
    let Some(rest) = url.strip_prefix("http://") else {
        return false;
    };
    let (authority, path) = rest.split_at(rest.find(['/', '?']).unwrap_or(rest.len()));
    let (host, port) = match authority.rsplit_once(':') {
        Some((host, port)) if !host.ends_with(':') => (host, Some(port)),
        _ => (authority, None),
    };
    ["localhost", "127.0.0.1", "[::1]"].contains(&host)
        && port.is_none_or(|port| {
            !port.is_empty()
                && port.len() <= 5
                && port.bytes().all(|byte| byte.is_ascii_digit())
                && port.parse::<u16>().is_ok()
        })
        && !path.contains('#')
        && path.bytes().all(|byte| byte.is_ascii_graphic())
}

impl Config {
    pub fn mcp_programs(&self) -> Vec<PathBuf> {
        self.mcp_servers
            .values()
            .filter_map(|server| match server {
                McpServer::Stdio { command, .. } => Some(command.clone()),
                McpServer::Http { .. } => None,
            })
            .collect()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error(transparent)]
    Io(#[from] IoFailure),
    #[error("{} does not follow the configuration format", path.display())]
    Format { path: PathBuf },
}

/// Reads the root's `config.toml`; `None` when it does not exist.
pub fn read(root: &StateRoot) -> Result<Option<Config>, ConfigError> {
    read_with_limit(root, CONFIG_MAX_BYTES)
}

/// `read` with another size limit, for tests.
pub fn read_with_limit(root: &StateRoot, max_bytes: usize) -> Result<Option<Config>, ConfigError> {
    let path = root.join(paths::CONFIG);
    let Some(bytes) = files::read_bounded(&path, max_bytes)? else {
        return Ok(None);
    };
    parse(&path, &bytes, max_bytes).map(Some)
}

fn parse(path: &Path, bytes: &[u8], max_bytes: usize) -> Result<Config, ConfigError> {
    let format = || ConfigError::Format {
        path: path.to_path_buf(),
    };
    if bytes.len() > max_bytes {
        return Err(format());
    }
    let text = std::str::from_utf8(bytes).map_err(|_| format())?;
    toml::from_str(text).map_err(|_| format())
}

/// A complete configuration encoded and checked before any credential is replaced.
pub struct EncodedConfig(String);

#[derive(Debug, thiserror::Error)]
pub enum EncodeError {
    #[error("the configuration would be larger than 65,536 bytes")]
    TooLarge,
    #[error("the configuration cannot be encoded as TOML")]
    Format,
}

impl Config {
    pub fn encode(&self) -> Result<EncodedConfig, EncodeError> {
        let text = toml::to_string(self).map_err(|_| EncodeError::Format)?;
        if text.len() > CONFIG_MAX_BYTES {
            return Err(EncodeError::TooLarge);
        }
        Ok(EncodedConfig(text))
    }
}

impl EncodedConfig {
    /// Writes exactly the bytes checked by `Config::encode`.
    pub fn replace(&self, root: &StateRoot) -> Result<(), IoFailure> {
        files::replace(&root.join(paths::CONFIG), self.0.as_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encoded_configuration_limit_counts_toml_escaping() {
        let mut config = Config {
            server_url: "https://example.com".into(),
            instance_id: "i".into(),
            drives_enabled: true,
            mcp_servers: BTreeMap::new(),
        };
        let encoded = config.encode().unwrap();
        assert_eq!(
            parse(
                Path::new("config.toml"),
                encoded.0.as_bytes(),
                CONFIG_MAX_BYTES
            )
            .unwrap(),
            config
        );
        let room = CONFIG_MAX_BYTES - encoded.0.len();
        config.instance_id.push_str(&"a".repeat(room));
        let encoded = config.encode().unwrap();
        assert_eq!(encoded.0.len(), 65_536);
        assert!(
            parse(
                Path::new("config.toml"),
                encoded.0.as_bytes(),
                CONFIG_MAX_BYTES
            )
            .is_ok()
        );
        config.instance_id.push('a');
        assert!(matches!(config.encode(), Err(EncodeError::TooLarge)));
    }

    #[test]
    fn a_server_table_holds_a_command_or_a_loopback_url() {
        let read = |table: &str| {
            parse(
                Path::new("config.toml"),
                format!(
                    "server_url = \"https://example.com\"\ninstance_id = \"i\"\n\
                     drives_enabled = false\n[mcp_servers.one]\n{table}\n"
                )
                .as_bytes(),
                CONFIG_MAX_BYTES,
            )
            .map(|config| config.mcp_servers.into_values().next().unwrap())
        };
        assert_eq!(
            read("command = \"/bin/server\"\nargs = [\"a\", \"b\"]").unwrap(),
            McpServer::Stdio {
                command: "/bin/server".into(),
                args: vec!["a".into(), "b".into()]
            }
        );
        for url in [
            "http://127.0.0.1:8931/mcp",
            "http://localhost/",
            "http://[::1]:1/mcp?x=1",
            "http://127.0.0.1",
        ] {
            assert_eq!(
                read(&format!("url = \"{url}\"")).unwrap(),
                McpServer::Http { url: url.into() },
                "{url}"
            );
        }
        for table in [
            "command = \"server\"",
            "url = \"https://127.0.0.1/mcp\"",
            "url = \"http://example.com/mcp\"",
            "url = \"http://10.0.0.1/mcp\"",
            "url = \"http://user@127.0.0.1/mcp\"",
            "url = \"http://127.0.0.1:65536/mcp\"",
            "url = \"http://127.0.0.1:/mcp\"",
            "url = \"http://127.0.0.1/mcp#x\"",
            "url = \"http://127.0.0.1/m cp\"",
            "command = \"/bin/server\"\nurl = \"http://127.0.0.1/mcp\"",
            "url = \"http://127.0.0.1/mcp\"\nargs = [\"a\"]",
            "args = [\"a\"]",
        ] {
            assert!(read(table).is_err(), "{table}");
        }
        assert!(McpServerName::new(&"a".repeat(64)).is_some());
        for name in ["", "a.b", "a b", "ä", &"a".repeat(65)] {
            assert!(McpServerName::new(name).is_none(), "{name:?}");
        }
    }
}
