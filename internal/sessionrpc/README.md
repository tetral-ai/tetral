# sessionrpc

The largest gRPC message of each internal channel, in `bounds.go`. Each
channel's sender and receiver read the same value from here, so widening one
channel widens no other.

## Why each bound has its size

A bound is a fuse above the largest message that is legal on its channel,
never a limit below legal traffic.

- The Runtime command channel, which Job Runner dials to deliver a command to
  a Runtime pod, carries 4 MiB. The command's payload is held to 2 MiB, which is
  a 1 MiB admission-legal text block with room for its JSON envelope, and the
  4 MiB leaves room for the protobuf envelope above that.
- A helper task result carries 4 MiB: two process streams of 1 MiB each, bounded
  apart, and the result's JSON envelope.
- The Bridge API carries 64 MiB, which holds a complete durable declaration and
  a thread's complete cold context. Attachment transfers keep their narrower
  32 MiB.
