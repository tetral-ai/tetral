# sessionrpc

The largest gRPC message of each internal channel, in `bounds.go`. Each
channel's sender and receiver read the same value from here, so widening one
channel widens no other.

The bounds that the Runtime's Rust code shares with Go stand in
`transport-bounds.json`, which `bounds.go` embeds and the Runtime's `crates/ports`
includes at build time: the Runtime command channel, the attachment and Agent Controller
API message sizes, and the keepalive time and timeout of an internal client,
which `internal/internalgrpc` also uses as the least ping interval its servers
allow. A file that lacks one of them, or names another, fails the process at
its start.

## Why each bound has its size

A bound is a fuse above the largest message that is legal on its channel,
never a limit below legal traffic.

- The Runtime command channel, which Agent Controller dials to deliver a command to
  a Runtime, carries 4 MiB. The command's payload is held to 2 MiB, which is
  a 1 MiB admission-legal text block with room for its JSON envelope, and the
  4 MiB leaves room for the protobuf envelope above that. `ApplyRuntimeConfig`
  is the one command outside that class: it carries the Session config that the
  one builder writes, the same text that Agent Controller's cold load serves, so it
  travels under the Agent Controller's 64 MiB, measured on the whole request, at
  its sender and at the Runtime's server alike.
- A helper task result carries 4 MiB: two process streams of 1 MiB each, bounded
  apart, and the result's JSON envelope.
- The Agent Controller carries 64 MiB, which holds a complete durable declaration and
  a thread's complete cold context. Attachment transfers keep their narrower
  32 MiB.
