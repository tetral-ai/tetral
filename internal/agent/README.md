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
