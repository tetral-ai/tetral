# internal/agent

The Agent control-plane domain: decoding and validating Agent create and update
requests, storing each change as a new immutable Agent version, and serving
Agents and their versions. The API service calls `Service`; the Session domain
reuses its model, tool and multiagent rules for a Session's copy of an Agent.

## Design rules

- `Service` (`service.go`) owns validation, the lifecycle and the order of each
  operation, including the decision that an update changes nothing. `Store` is
  scoped to one transaction, and `PostgreSQLAgentStore`
  (`postgresql_store.go`) holds only its SQL statements.
- One emitter writes both `agent_versions.config_json` and the input of
  `agent_versions.config_hash` (`Canonicalize`, `canonical.go`), so stored bytes
  and hash always agree. Its output is deterministic only because request
  decoding and `ValidateAndCanonicalizeConfig` (`input.go`) canonicalize every
  `RawArray` entry before it runs; `Canonicalize` does not marshal those entries
  again.
- A tool's setting resolves in this order: its `configs` entry, then its
  toolset's `default_config`, then enabled with the `auto` permission policy
  (`ProjectToolsetsForResponse`, `tools.go`).
- `ValidateToolConfiguration` (`tools.go`) is the one validator of tools and MCP
  servers, the checks between the two arrays included (`crossarray.go`). A
  Session update validates its resulting copy with it.
- The lineup and the platform-hosted providers (`models.go`) are the same IDs,
  in the same order, as the Gateway's model catalog, and each model's context
  window is the catalog's.
- A version may limit its model's context window with
  `model.context_window_tokens`, in the object form of `model` only: an
  integer from 32,000 to the model's own context window; anything else is a
  validation error. The stored configuration holds it as
  `context_window_tokens` and leaves the key out when the version sets none;
  an update that gives `model` replaces it, and any other update keeps it.

## Where each concern lives

| Concern | File |
| --- | --- |
| Agent, configuration and request types | `agent.go` |
| Request decoding, update patches, configuration limits | `input.go` |
| Model lineup, context windows and platform-hosted providers | `models.go` |
| Toolsets, custom tools and MCP servers | `tools.go`, `crossarray.go` |
| Sub-agents: version pinning and response rendering | `multiagent.go` |
| Canonical bytes and hash | `canonical.go` |
| Operations | `service.go` |
| Signed page tokens | `pagination.go` |
| PostgreSQL statements | `postgresql_store.go` |
