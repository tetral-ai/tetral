# entry

The public entry (`cmd/tetral-entry`): the one address users and machines
connect to. It replaces the cluster's gateway; later stretches move the
services behind it inside it.

## Each request

1. It numbers the request: a new random `X-Request-Id`, whatever the client
   sent, which Auth's check and the receiving service see.
2. It removes what a client must not send: `X-Forwarded-For`, `Forwarded`,
   `X-Real-Ip` and every header starting with
   `x-tetral-` or `x-original-`, then sets `X-Forwarded-For` to the peer's
   address.
3. It refuses a path holding an encoded `/` or `\` with `400`, and merges
   repeated slashes. A request target the HTTP library cannot parse gets that
   library's plain `400`.
4. `POST /v1/oauth/token` (the token exchange) goes to Auth without a check
   and without any `Authorization` or `X-Api-Key` header.
5. Every other routed request is checked by Auth's `Check` over gRPC, with the
   entry's role token, within 5 s (`CheckTimeout`). A denial is answered with
   Auth's status, headers and body; a failed or timed-out check is the public
   `503`. An allowed request carries the headers Auth set (the signed internal
   principal) and loses the ones Auth named, such as the raw credential.
6. It forwards by path, streaming the response as it arrives:

| Path | Service |
| --- | --- |
| `/v1/sessions/{id}/events/stream`, `/v1/sessions/{id}/threads/{id}/stream` | Event Stream |
| `/v1/api_keys` and below, `/v1/oauth/token` | Auth |
| `/v1/client`, `/v1/instance_requests`, `/v1/instances` and below | Computer Hub |
| any other `/v1` path | API |

Any other path is `404` with the request ID and no body.

## Settings

`TETRAL_ENTRY_HTTP_ADDR`, `TETRAL_ENTRY_AUTH_GRPC_ADDR`, and the base URL of
each service: `TETRAL_ENTRY_AUTH_URL`, `TETRAL_ENTRY_API_URL`,
`TETRAL_ENTRY_EVENT_STREAM_URL`, `TETRAL_ENTRY_COMPUTER_HUB_URL`; the role token
and public key as every process (`TETRAL_ROLE_TOKEN`,
`TETRAL_ROLE_PUBLIC_KEY`). `tetral-server start` sets them all.

## Records

`entry.check_failed` when Auth's check cannot be made, `entry.upstream_failed`
when a service cannot be reached; neither carries the request's credential.
