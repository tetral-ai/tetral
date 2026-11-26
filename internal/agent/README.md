# internal/agent

Package agent provides Agent control-plane domain types.

## Design notes

### `service.go`

#### `Store`

Store is the persistence surface the Agent service needs. It is
intentionally transaction-scoped so Service owns validation,
lifecycle, and no-op ordering while the concrete
PostgreSQL store owns only SQL primitives.

### `canonical.go`

#### `Canonicalize`

Canonicalize returns the canonical JSON bytes and the lowercase-hex
SHA-256 hash of those bytes for cfg. The bytes written to
agent_versions.config_json and the input to agent_versions.config_hash
come from the same emitter, so stored bytes and hash stay consistent.

Determinism: Go's encoding/json marshals struct fields in
declaration order, and storedAgentConfig + RawArray + StringMap (the
only types reachable here) all have deterministic field/key ordering.
RawArray entries are canonicalized by Agent request decoding and
ValidateAndCanonicalizeConfig before Canonicalize runs; Canonicalize
does not re-marshal them.

Errors: only json.Marshal failure surfaces. Service callers pass it
through to the downstream HTTP layer, which maps it to a generic
api_error.

#### `CanonicalHashOfBytes`

CanonicalHashOfBytes is the symmetric helper for situations where
the caller already has bytes (e.g. a stored config_json row read out
of agent_versions). Used by Service no-op detection to fall back to
recomputed hashes when an older row's stored config_hash is empty.

### `multiagent.go`

#### `Multiagent`

Multiagent is an Agent version's stored multiagent block. Subagents is nil
when sub-agents are disabled. Workflows and the advisor are always disabled
and are not stored.

#### `multiagentRequest`

multiagentRequest is a decoded multiagent field of a create or update. Each
setting is either omitted (keep the stored value), null (take the
default) or sent.

#### `pinMultiagent`

pinMultiagent checks the merged block against the workspace's Agents and
pins each entry to a version: the given one, or the Agent's latest. The
name and the multiagent block of a listed Agent are read at its pinned
version; ownName is the name of the Agent version being saved.

#### `multiagentResponse`

multiagentResponse is the multiagent block as an Agent response states it:
workflows and the advisor disabled, and each listed Agent as a reference to
its pinned version, the listing Agent's own entry included.

#### `MultiagentResponse`

MultiagentResponse renders the block of an Agent version with each listed
Agent rendered by entry; the listing Agent's own entry is passed as its ID
and the version that holds the block.

### `tools.go`

#### `ProjectToolsetsForResponse`

ProjectToolsetsForResponse returns tools as a response states them: each
toolset's default_config with both fields resolved, and its configs as the
client set them, each with both fields resolved. A tool's setting is its
configs entry's, then its toolset's default_config's, then enabled and auto.
Custom tools are returned as stored.

#### `ValidateToolConfiguration`

ValidateToolConfiguration validates tools and MCP servers as one Agent's,
the checks between the two arrays included, and returns their canonical
bytes. A Session update validates its resulting copy with it.
