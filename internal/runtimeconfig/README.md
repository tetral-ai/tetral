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

## Configuration application

`InterpretSessionSettings` (`config.go`) is the one input of both cold
`LoadContext` and hot `runtime_config_update` delivery.

The Job Runner applies a configuration update by sending the Runtime Pod the
`ApplyRuntimeConfig` command, whose new `config_generation` carries the snapshot
decoded here. Runtime acknowledges only after it has installed that generation
into idle hot state, and the new policy then governs only stable tool calls that
start after the acknowledgement or at a later cold `LoadContext`:

| State | Meaning | Writer | Next |
| --- | --- | --- | --- |
| `delivered` | `ApplyRuntimeConfig` sent | Job Runner | `installed` |
| `installed` | the generation is in idle hot state; Runtime acknowledges | Runtime Pod | `effective` |
| `effective` | the policy governs later stable tool calls | Runtime Pod | none for this generation |

The new policy never reinterprets the request turn in flight, emitted
`agent.tool_use` events, pending approvals, pending waits or running tool
fibers, so an update that loses a race never takes effect within a turn.
