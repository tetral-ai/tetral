# entry

The public entry (`cmd/tetral-entry`): the one process and the one address
that developers and machines connect to. It holds four parts, each a package
of its own with its own README:

| Part | Package | Serves |
| --- | --- | --- |
| API | `api` | agents, vaults, Sessions, events, drives |
| Auth | `auth` | the token exchange, `/v1/api_keys`, `/v1/workspaces`, and the admission of every request |
| Event Stream | `eventstream` | the two stream routes |
| Computer Hub | `computerhub` | machines' connections, instances and instance requests |

The four share one database handle, one object store, one log, one metrics
listener and one table of declared records
(`observability/observability.json`).

## Each request

1. The path is normalized before any part sees it: a percent-encoded
   unreserved character is decoded, dot segments are removed and repeated
   slashes are merged. A path holding an encoded `/` or `\` is refused with
   `400` as a JSON error. A request target the HTTP library cannot parse gets
   that library's plain `400`.
2. The path chooses the part:

| Path | Part |
| --- | --- |
| `/v1/sessions/{id}/events/stream`, `/v1/sessions/{id}/threads/{id}/stream` | Event Stream |
| `/v1/api_keys`, `/v1/workspaces` and below, `/v1/oauth/token` | Auth |
| `/v1/client`, `/v1/instance_requests`, `/v1/instances` and below | Computer Hub |
| any other `/v1` path | API |

   Any other path is `404 not_found_error` as a JSON error with its request
   ID. Under `/v1`, the part answers a path the public API file does not
   declare as the file's `x-undeclared-paths` states: `401` without a valid
   credential, then `400` for an unsupported surface, `405` with `Allow` for
   a declared path called with another method, and `404` otherwise. The
   machine's routes under `/v1/client/` are not part of this: an unknown
   method or path there keeps the machine protocol's `404 not_found`.
3. The part numbers the request (`request-id` on the answer; a client's own
   `X-Request-Id` is never used) and records it.
4. The part admits the request by a call inside the process
   (`auth.AdmissionMiddleware`): a connection key on the client routes, an API
   key or an exchanged bearer token everywhere else, decided within 5 s. A
   refused credential is `401`; any failure of the check itself is `500`
   `internal error`. The admitted identity travels in the request's context,
   and the credential headers are removed before the handler runs.
   `POST /v1/oauth/token` is the one route with no admission, and reaches Auth
   without any `Authorization` or `X-Api-Key` header.

## Settings

`TETRAL_ENTRY_HTTP_ADDR` (public), `TETRAL_ENTRY_METRICS_ADDR` (`/ready`,
`/health`, `/metrics`), `TETRAL_ENTRY_PAGE_TOKEN_KEY` (32 bytes as 64
hexadecimal characters, signs list cursors), `TETRAL_DATABASE_URL`,
`ENGINE_VAULT_KEY`, `ENGINE_DATA_DIR`, the object store's settings, and the
settings each part's README names. `tetral-server start` sets them all.
