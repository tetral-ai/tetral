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
(`observability/observability.json`). The process follows the shared
[Go process diagnostic contract](../../internal/workload/README.md#diagnostics)
for the restart-only `TETRAL_LOG_*` controls, the default Info level, bounded
suppression summaries, diagnostic drop and sink-failure metrics, and the
diagnostic close after listeners and business resources.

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

## Limits

The entry holds these limits itself, before a part does any work, so that one
Workspace cannot take what the others need:

| Limit | Setting (default) | At the limit |
| --- | --- | --- |
| connections of the public listener | `TETRAL_ENTRY_HTTP_MAX_CONNECTIONS` (8192) | a further connection waits to be accepted until one closes |
| idle time of a kept connection | `TETRAL_ENTRY_HTTP_IDLE_TIMEOUT_MS` (120000) | the connection is closed |
| open streams of one Workspace, and of all together | `TETRAL_ENTRY_MAX_WORKSPACE_STREAMS` (64), `TETRAL_ENTRY_MAX_STREAMS` (2048, below the connections) | `429 rate_limit_error` with `Retry-After: 5`; nothing is opened |
| what a Workspace holds: Sessions not archived or deleted, Agents and Vaults not archived, API keys not revoked or expired, registered persistent Instances | `TETRAL_WORKSPACE_MAX_SESSIONS` (100000), `_AGENTS` (10000), `_VAULTS` (100000), `_API_KEYS` (1000), `_INSTANCES` (1000) | `400 invalid_request_error` that names the limit; nothing is stored |

A stream is a `GET` of a path ending `/stream` outside `/v1/client`. Its place
is taken once its credential is admitted and given back when its handler
returns, so a closed stream makes room at once. A machine's own stream under
`/v1/client` is not counted here; its instance is.

The count of a kind and the insert are one transaction under an advisory lock
of that Workspace and kind (`internal/quota`), so creates sent at once never
pass the limit together. Only a request that came through the entry is
counted; what the Engine creates for itself is not.

### A disk that is filling

Every 15 s the entry measures the file system of its data folder and of each
folder in `TETRAL_DISK_PATHS` (comma separated; folders of this host, such as
the journal's and, when PostgreSQL runs here, its data folder)
(`internal/diskguard`):

- a disk at least `TETRAL_DISK_WARN_USED_PERCENT` (80) full that also has
  fewer than `TETRAL_DISK_WARN_FREE_BYTES` (10 GiB) free writes
  `disk.space_low` once, and `disk.space_recovered` once either holds no
  longer;
- a disk with fewer than `TETRAL_DISK_STOP_FREE_BYTES` (2 GiB) free writes
  `disk.growth_stopped`. Until it has one and a half times that floor free
  again (`disk.growth_resumed`; the Entry keeps that margin in memory, so
  after a restart it takes writes once the floor itself is free), a `POST`,
  `PUT` or `PATCH` outside
  `/v1/client` is answered `503 api_error` with `Retry-After: 60` and stores
  nothing. Still served: every read and delete, `POST /v1/oauth/token`, a path
  ending `/archive`, `/claim`, `/fail`, `/release` or `/redact`, a Session's
  events when every one of them is `user.interrupt`, and the machines, save
  that a machine's upload of a file's content
  (`PUT /v1/client/drives/{drive_id}/content/{sha256}`) is answered
  `429 rate_limited` with `Retry-After: 60` before any of its bytes are read
  or staged, which the CLI already waits out and retries, and that a
  machine's commit (`POST /v1/client/drives/{drive_id}/commits`) that writes
  any file, also one that only names content the server already holds, is
  answered `503 api_error` with `Retry-After: 60` before it is decided and
  stores nothing. The protocol gives a commit no `429`; the CLI sends a
  commit answered `503` again after 1, 2, 4, 8 and 16 seconds and then every
  30 seconds, each wait up to a fifth longer, and does not read
  `Retry-After`. A machine's commit that only deletes still lands, as a
  delete does. A refusal at the floor is no failure: it writes no
  `http.request.failed` and counts no internal error. The operator learns of
  it from `disk.growth_stopped` and from the gauge
  `tetral_disk_growth_stopped`, 1 from that record until
  `disk.growth_resumed` or a restart with the floor free and 0 otherwise, on which the alert
  `TetralDiskGrowthStopped` fires whatever the disk's size or the floor
  ([`docs/bootstrap.md`](../../docs/bootstrap.md#alerts));
- a folder that cannot be measured keeps its last standing and writes
  `disk.measure_failed` once for each time it starts to fail.

The floor must not be above the warning's free bytes. A database on another
host is watched there.

## Settings

`TETRAL_ENTRY_HTTP_ADDR` (public), `TETRAL_ENTRY_METRICS_ADDR` (`/ready`,
`/health`, `/metrics`, and `/endpoints`: the process ID, whether the provider
endpoints are on, the SHA-256 of the file it serves, its reload count and the
last refusal), `TETRAL_PROVIDER_ENDPOINTS_FILE` (the
[provider endpoints](../../docs/bootstrap.md#provider-endpoints); a file it
refuses stops the entry at start, and on `SIGHUP` it reads the file again and
keeps the last one it took when it refuses the new one; binding a key,
listing its models and admitting a Session each use the file it serves then), `TETRAL_ENTRY_PAGE_TOKEN_KEY` (32 bytes as 64
hexadecimal characters, signs list cursors), `TETRAL_DATABASE_URL`,
`ENGINE_VAULT_KEY`, `ENGINE_DATA_DIR`, the object store's settings, and the
settings each part's README names. `tetral-server start` sets them all.
