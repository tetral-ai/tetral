# internal/auth

API keys, connection keys and access tokens: generation, digest storage,
resolution to a workspace principal, and the middleware that attaches it to a
request. The package does not import `httpapi`; it returns typed errors that
`httpapi` maps in one place.

- Every authentication failure (no credential, an unknown digest, a revoked
  key) has the same public message, so the error text does not tell an
  attacker which case occurred. Logs record the outcome only. Key material is
  in neither the response nor a log.
- `CreateWorkspaceWithKey` makes a workspace and its first API key in one
  transaction; `tetral-server workspace create` is its only caller. The
  operator's `POST /v1/workspaces` makes a workspace with no key, and the
  operator then issues that workspace's keys through `POST /v1/api_keys`.
