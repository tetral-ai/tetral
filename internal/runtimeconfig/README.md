# runtimeconfig

This package builds a Session's Runtime configuration text for Agent Controller's cold
`LoadContext` and for Agent Controller's hot `runtime_config_update` delivery.
`BuildSessionConfigTx` (`config.go`) is the one builder of both paths; it reads
in the caller's transaction and owns no environment parsing, database pool,
RPC server or worker lifecycle.

## The configuration text

The text is one compact JSON object with these keys, in this order;
`contextWindowTokens` is left out where the version sets none, `effort` where
the provider's address decides it, and `reviewerInstructions` where the Session
has none:

| Key | Source |
| --- | --- |
| `generation` | `sessions.config_generation` |
| `model` | the model ID of the Session's pinned `agent_versions.config_json`, without the effort stored beside it |
| `effort` | the main Agent's level in `sessions.model_efforts_json`; for a Session without that record, the version's level or the Engine's default |
| `contextWindowTokens` | `context_window_tokens` of the pinned version: the limit it sets on the model's context window |
| `system` | `system` of the pinned version, `null` when it has none |
| `drives` | `session_drive_bindings`, `{drive_id, access}` in UTF-8 byte order of drive_id |
| `tools` | `tools` of `sessions.installed_tools_json`, the Session's own copy, each entry with its keys, order and numbers as stored and its strings written without the HTML escapes (`\u003c`, `\u003e`, `\u0026`) of the API's encoder |
| `mcpServers` | `mcp_servers` of the copy, each reduced to `{type, name}` |
| `agents` | each entry of the pinned version's `multiagent.subagents.predefined_agents`, in order: a listed Agent as `{name, description, model, effort, contextWindowTokens, system, tools, mcpServers}` from its pinned version (`contextWindowTokens` only where that version sets one, `effort` its level in the Session's record), and `self` as `{name, self: true}` with the main Agent's name |
| `inlineAgents` | whether the pinned version enables inline sub-agents |
| `reviewerInstructions` | `sessions.reviewer_instructions`: the text the Session's Approval Reviewer judges by in place of the built-in or operator's policy |

Names and descriptions come from pinned versions, never from the `agents`
row, so a rename does not change the text of a generation. The original
Agent's tool settings never override the Session's copy. Two builds of one
stored state give the same text, and HTML characters are not escaped.

The generation is the database's at the build: after two changes in a row one
delivery carries the latest generation, and a repeat of it is a duplicate at
the Runtime.

## Who advances the generation

`internal/session` advances `config_generation` by one when the Session's copy
of its tools changes and when a drive binding is added, changes access or is
removed. The change is owed while the Session is bound and its generation is
later than its binding's.

## Configuration application

The Agent Controller sends the text in `ApplyRuntimeConfig`. Runtime acknowledges
only after it has installed that generation into idle hot state, and the new
configuration then governs only work that starts after the acknowledgement or
at a later cold `LoadContext`:

| State | Meaning | Writer | Next |
| --- | --- | --- | --- |
| `delivered` | `ApplyRuntimeConfig` sent | Agent Controller | `installed` |
| `installed` | the generation is in idle hot state; Runtime acknowledges | Runtime | `effective` |
| `effective` | the configuration governs later work | Runtime | none for this generation |

The new configuration never reinterprets the request turn in
flight, emitted `agent.tool_use` events, pending approvals, pending waits or
running tool calls.

Agent Controller treats a delivery by what the Runtime can hold and by its answer:

| Case | What `delivery` does |
| --- | --- |
| the Session has no binding | nothing is owed; the next cold load reads the generation |
| `applied`, `duplicate`, `no_residency` | the binding's generation is set to the delivered one |
| `rejected` with `retryable: true` | waits and looks again; no try is counted |
| `rejected` with `retryable: false` (`APPLY_RUNTIME_CONFIG_FAILURE_CONFIG_INVALID` is one) | recorded as refused for good, and the binding's generation is set so that the same change is not sent again |
| an answer outside the protocol | waits and looks again |
