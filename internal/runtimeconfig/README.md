# runtimeconfig

This package builds a Session's Runtime configuration text for Bridge's cold
`LoadContext` and for Job Runner's hot `runtime_config_update` delivery.
`BuildSessionConfigTx` (`config.go`) is the one builder of both paths; it reads
in the caller's transaction and owns no environment parsing, database pool,
RPC server or worker lifecycle.

## The configuration text

The text is one compact JSON object with exactly these eight keys, in this
order:

| Key | Source |
| --- | --- |
| `generation` | `sessions.config_generation` |
| `model` | `model` of the Session's pinned `agent_versions.config_json` |
| `system` | `system` of the pinned version, `null` when it has none |
| `drives` | `session_drive_bindings`, `{drive_id, access}` in UTF-8 byte order of drive_id |
| `tools` | `tools` of `sessions.installed_tools_json`, the Session's own copy, each entry with its keys, order and numbers as stored and its strings written without the HTML escapes (`\u003c`, `\u003e`, `\u0026`) of the API's encoder |
| `mcpServers` | `mcp_servers` of the copy, each reduced to `{type, name}` |
| `agents` | each entry of the pinned version's `multiagent.subagents.predefined_agents`, in order: a listed Agent as `{name, description, model, system, tools, mcpServers}` from its pinned version, and `self` as `{name, self: true}` with the main Agent's name |
| `inlineAgents` | whether the pinned version enables inline sub-agents |

Names and descriptions come from pinned versions, never from the `agents`
row, so a rename does not change the text of a generation. The original
Agent's tool settings never override the Session's copy. Two builds of one
stored state give the same text, and HTML characters are not escaped.

The generation is the database's at the build, never a job's own number: two
changes in a row queue two jobs, and both deliver the latest generation; the
second is a duplicate of the first at the Runtime.

## Who advances the generation

`internal/session` advances `config_generation` by one and queues one
`runtime_config_update` job when the Session's copy of its tools changes and
when a drive binding is added, changes access or is removed.

## Configuration application

The Job Runner sends the text in `ApplyRuntimeConfig`. Runtime acknowledges
only after it has installed that generation into idle hot state, and the new
configuration then governs only work that starts after the acknowledgement or
at a later cold `LoadContext`:

| State | Meaning | Writer | Next |
| --- | --- | --- | --- |
| `delivered` | `ApplyRuntimeConfig` sent | Job Runner | `installed` |
| `installed` | the generation is in idle hot state; Runtime acknowledges | Runtime Pod | `effective` |
| `effective` | the configuration governs later work | Runtime Pod | none for this generation |

The new configuration never reinterprets the request turn in
flight, emitted `agent.tool_use` events, pending approvals, pending waits or
running tool calls.

Job Runner treats a delivery by what the Runtime can hold and by its answer:

| Case | Job |
| --- | --- |
| the Session has no binding | completed with no request and no binding; the next cold load reads the generation |
| `applied`, `duplicate`, `no_residency` | completed |
| `rejected` with `retryable: true` | deferred through the Queue's `Defer`, which counts no attempt |
| `rejected` with `retryable: false` | dead-lettered (`APPLY_RUNTIME_CONFIG_FAILURE_CONFIG_INVALID` is one) |
| an answer outside the protocol | deferred |
