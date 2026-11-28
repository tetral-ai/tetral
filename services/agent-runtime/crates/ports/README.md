# Runtime ports

`tetral-runtime-ports` implements the port traits of `crates/core` once each,
over gRPC and HTTP. No error of a dependency leaves this crate: each is mapped
to `RuntimeFailure`, `SessionEventWriterError` or `GatewayClientError`, and a
cause appears only as the sanitized `Cause` that a record carries.
