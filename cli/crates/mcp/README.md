# mcp

The **MCP manager** belongs here, one task per App Server, which owns the local
MCP servers this machine runs: their MCP connections and stdio processes,
their listings, each server's latest state and its tool-list reports, and
every local MCP call in flight. The servers are those `config.toml` records
under `[mcp_servers.<name>]`, each a stdio program with its arguments or a
Streamable HTTP endpoint on the loopback interface.

## Design rules

- The manager follows the owner rules of `cli/README.md`: the App Server and
  the Connection owner reach it only through `McpManager` messages and
  `protocol::ports::McpPort`, and it handles them in arrival order. Each MCP
  connection runs in its own task, which tells the manager when it opened
  and, exactly once, how it ended; a request to the server is sent from a
  task of its own, so no handler waits for a server.
- The MCP client is rmcp `=3.13.0` over the transport of `transport.rs`,
  which writes every request without `params._meta` and hands the manager
  each tagged request's answer as its raw JSON, so a listing keeps every
  value as the server sent it.
- Every configured server starts once, when the App Server starts, and has
  one MCP connection, which every Session's calls share. It never restarts
  after a failed start or an exit, and the configuration does not change
  while the App Server runs. The `initialize` result's `protocolVersion` is
  not checked.
- A stdio server's process runs its program with its arguments in `/`, in a
  process group of its own, with the App Server's environment less every
  variable whose name starts with `TETRAL_`, `TETRAL_HOME` and
  `TETRAL_DRIVES` among them, and with every descriptor but its stdin,
  stdout and stderr closed at its `exec` (`process.rs`), in container mode
  as outside it; a spawn whose descriptors cannot be closed fails.
- A Streamable HTTP server is reached over plain HTTP/1.1 at its loopback
  URL (`http.rs`): one `POST` per message, its `Mcp-Session-Id` from the
  `initialize` answer, a `202` or a `200` with a JSON body or an event
  stream, and once `notifications/initialized` is accepted one `GET` for the
  server's own event stream. A failed request, a status other than `200`
  and `202`, or an event stream that fails is the server's exit; a `GET`
  answered other than `200` leaves the connection without that stream. Its
  stop sends `DELETE` with the session's ID, waiting at most the stop grace.
- One server's failed start, exit, timeout or oversized message changes no
  other server: its latest state becomes the failure, reported with
  `tools: []` and its `error`, and its calls end as below.
- Per server, at most one tool-list report is in flight on the online
  connection and only the newest unsent one waits behind it
  (`tool_lists.rs`); a report the outbox refuses as over its byte or value
  limit becomes the failure `mcp_list_failed` with the same `seq`.
- The manager writes `tools/call` and `notifications/cancelled` itself under
  string IDs `tetral-<n>`, which never meet rmcp's numeric ones, and the
  answers to them reach only the manager. A call to a server that is not
  configured, or that failed or exited, is rejected
  `mcp_server_unavailable`; one to a server still starting waits for it.
  When the server's start fails or it exits, its waiting calls are rejected
  and its sent calls end `mcp_server_exited`.
- Every call that a binding owner hands over ends in exactly one final
  report, submitted to its Session's Report outbox, or in none when its
  Engine connection ends (`call.rs`). A terminal report takes only the
  outbox's ordinary capacity: one that does not fit becomes the small error
  `resource_exhausted`, which the reserve admits, so a full report budget
  ends that call and never the connection. From its handover to that end it
  feeds the App Server's active-task gauge and idle-exit activity
  (`ManagerConfig::activity`). A Session's cancel, a binding's release at
  its close or its connection's end, and a call's timeout send only
  `notifications/cancelled` for a sent call and leave the server's
  connection open; a release is answered at once.
- A process is stopped with SIGTERM to its process group and, when any
  member that has not exited remains after the stop grace, SIGKILL to the
  group. Every time is on the seam clock; each reading of it for the start
  bound is the test seam counter `mcp.start_checked`, each for a listing's
  deadline `mcp.listing_checked`, each for a call's bound
  `mcp.call_checked`, each for a stop's grace `mcp.stop_checked`, and the
  end of each listing is `mcp.listed`.
- The log gets a server's stderr and its `notifications/message` only as
  their sizes and level, never their content, as `observe` requires.

For a local MCP call, `queued_ms` includes waiting for the server's MCP
connection to open and ends after the replay-ledger check, immediately before
the call is handed to the connection writer. `run_ms` and the 300-second call
deadline begin when `tools/call` is written, or for a Streamable HTTP server
when its request starts. A call cancelled before that handoff has no run
phase and counts its wait in `queued_ms`.

## Where things are

- `lib.rs`: `spawn`, `McpManager`, the manager task, its messages and each
  server's state.
- `limits.rs`: the named bounds and `Limits`.
- `process.rs`: spawning and stopping a stdio server's process, and its
  stderr.
- `transport.rs`: the transport over stdio or HTTP, its raw answers and its
  message bound.
- `http.rs`: the Streamable HTTP link.
- `server.rs`: one MCP connection's task: start, the server's messages and
  how it ends.
- `listing.rs`: paging, the `ListToolsResult` checks, the limits and member
  filtering.
- `tool_lists.rs`: the latest state and the per-connection report queue.
- `call.rs`: `Calls` and its messages, check 3 (`check`), checks 4 and 5,
  `tools/call`, the call bound, cancellation, the result checks, the
  `mcp_error` bounds and the reports with their messages.
- `media.rs`: the base64 check of media strings, the replacement of refused
  images and the measured sizes.
