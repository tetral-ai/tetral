# internal/internalgrpc

This package serves and dials Engine's internal gRPC: every call
between Engine services goes through its server and its dial options.

- The server authenticates each call's workload identity and authorizes its
  method before the handler runs (`server.go`); a panic becomes an `Internal`
  status and one `internal.grpc.recovered` record.
- Each call is a server span that continues the caller's trace from the
  `traceparent` metadata key, carries `workspace.id`, `session.id` and
  `thread.id` read from the request message (a stream's from its first
  message), observes `grpc_server_request_duration_seconds` and writes one
  DEBUG `internal.grpc.request`, a failed call included. The component that
  handles a failure records it, so the boundary keeps even `Internal` and
  `ResourceExhausted` at DEBUG; a `ResourceExhausted` refusal is counted at its
  pressure point.
- A record or span names a gRPC status by its snake_case name in `error.code`
  (`StatusCodeName`); a number gRPC does not define is `unknown`.
- Every dial option set (`session_rpc_options.go`) installs the `traceparent`
  client interceptors of `internal/internalgrpc/auth`; the dial sites add their
  workload credentials.

## Entry points

- `Run` builds the server, binds its listener, serves and closes what it
  binds. `NewServer` builds the same authenticated server without binding, for
  a caller-owned listener.
- `RunGRPCWorkload` (`grpc_workload.go`) runs a gRPC service process with its
  health and metrics listeners.
- The `*RPCDialOptions` and `*RPCServerOptions` functions carry each service
  pair's message-size and keepalive bounds.

## Drain

`Run` reports `NOT_SERVING` before `GracefulStop` begins. `GracefulStop` keeps
already-open health `Watch` streams, so a status left at `SERVING` would linger
for the whole drain window; health watchers and the readiness layer see the
drain from its start. `GracefulStop` also waits for open streams, so a caller
holding a `Watch` open keeps the drain open until it closes.

`LongWaits` names the methods whose calls wait with no deadline. When the drain
begins, each open call of one ends with `UNAVAILABLE`, so the caller sends it
again to the server that follows instead of holding this one's drain open, and
with it every new call that the stopping server refuses, for the whole
`ShutdownTimeout`.

After `ShutdownTimeout`, `Run` stops the server: transports are cancelled and,
with `WaitForHandlers`, every handler is waited for. `CancelJoinTimeout` bounds
that forced join; an overrun returns `ErrCancelJoinTimeout`, but `Run` still
joins every handler before returning, so a caller can close the handlers'
dependencies safely afterwards.
