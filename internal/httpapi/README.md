# internal/httpapi

## Design notes

### `session_handler.go`

#### `decodeSessionGitIdentity`

decodeSessionGitIdentity decodes the optional github_repository commit
identity. Both fields are required when the object is present; the decoded
value is validated by Session admission, which owns the full contract.

### `session_event_handler.go`

#### `sessionEventIdempotencyKey`

sessionEventIdempotencyKey validates the optional Idempotency-Key header.
An absent header is passed on as sessionevent.NoIdempotencyKey: admission
then reads and writes no idempotency receipt.

### `errors.go`

#### `RequestTooLargeError`

RequestTooLargeError indicates the HTTP request body exceeded the
per-route size cap. The centralized writeError envelope keeps
request_id and the public `request_too_large` error type stable.

#### `SessionEventRequestTooLargeError`

SessionEventRequestTooLargeError is the Events API-specific 413
classification. The shared SDK envelope for session events uses
invalid_request_error even when HTTP status is 413.

#### `writeInternalError`

writeInternalError answers 500 api_error and records cause without
classifying it: an error that names a request fault can sit inside a
failure that is Engine's own.

#### `var`

Auth-layer error types. Public API-key management lives in
auth, but target route families still use auth errors
when signed principal or test authenticator checks fail.
