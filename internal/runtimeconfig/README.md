# runtimeconfig

This package interprets durable Runtime configuration for independently owned
Bridge cold loading and Job Runner command preparation. The system comes from
the Session-pinned `agent_versions.config_json`; the MCP configuration and the
tool settings come from current `sessions.installed_tools_json`, the Session's
own copy of its tools.
Original agent tool settings never override the installed snapshot.

Callers keep one transaction across the Session's pinned version and installed
configuration. This package owns no environment parsing,
database connection pool, RPC server or worker lifecycle. Literal configuration
vectors and cross-owner PostgreSQL compositions verify policy and payload facts.

## Design notes

### `config.go`

#### `AgentConfig`

Runtime agent config application is ACK-gated across the Bridge/Runtime Pod
boundary. Job Runner applies a config update by sending the Runtime Pod
control-path ApplyRuntimeConfig command; the installed snapshot decoded here
is what a new config_generation carries. Application state table:

```text
state        meaning                              writer / gate            legal next
delivered    ApplyRuntimeConfig command sent      Job Runner        installed
installed    new config_generation in idle hot    Runtime Pod (only then   effective
             state; Runtime ACKs                   does it ACK)
effective    policy governs FUTURE stable tool    Runtime Pod              (terminal for
             calls after the ACK (or a later                               this generation)
```
cold LoadContext)

INVARIANT: the new policy never reinterprets the in-flight request turn,
already-emitted agent.tool_use events, pending approvals, pending waits, or
running tool fibers — it binds only stable tool calls that start after the
ACK. Runtime does not ACK until the new config_generation is installed into
idle hot state, so a losing/racing update can never take effect mid-turn.

#### `InterpretSessionSettings`

InterpretSessionSettings is the sole serializer input for cold LoadContext
and hot runtime_config_update delivery. The caller reads the Session-pinned
agent_version.config_json for system instructions and installed_tools_json,
the Session's copy of its tools, for the MCP policy in its own transaction.
Neither delivery path substitutes the original agent's tools for the
Session's copy.
