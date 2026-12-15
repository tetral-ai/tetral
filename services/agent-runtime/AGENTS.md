# Tetral Agent Runtime Instructions

This directory is an agent Runtime. It is not a local CLI, desktop agent, local
filesystem operator, or deployment platform. Root project rules in
[../../AGENTS.md](../../AGENTS.md) still apply; this file adds the rules for
writing the Runtime's Rust. The service contract itself lives in
[README.md](README.md).

These are stable engineering rules. They must not encode feature-specific
architecture, event names, identity fields, storage schemas, provider payloads,
lifecycle protocols, or roadmap detail — that belongs in the active issue and
execution contract. When an approved issue or contract defines a protocol, field
set, lifecycle, or scope boundary, follow that artifact instead of adding
compensating detail here. If this file appears to conflict with the active issue
or contract, preserve the stable rule intent here and follow the issue or
contract for the concrete behavior.

## Writing Runtime Rust

The Rust workspace (`Cargo.toml`, `crates/`, and `internal/rs-observability`
at the repository root) is the Runtime's code. Run every `cargo` command in
this directory, each with `--locked` except `cargo fmt`:
`cargo fmt --check`, `cargo clippy --locked --all-targets -- -D warnings`,
`cargo nextest run --locked`. Its code follows eight rules:

- Before an item of a dependency is used, it is read in the dependency's
  source at the locked version, which `cargo` keeps on the machine. Memory,
  and examples written for another version, are no source.
- A workflow of several steps is one `async fn`, read from top to bottom.
  Each of its waits is of one of three kinds: raced against the stop signal
  of its Scope through the kernel's function, a durable write, or bounded by
  a deadline.
- A function that does no I/O, waits for nothing and cannot fail with a typed
  error is an ordinary function and is not `async`.
- A state has one owner, a task. The Runtime's code outside the kernel takes
  no lock; a value that only a metric reads is an atomic.
- A defect is a `panic!`, never a value returned as if it were an expected
  failure. Its message names the broken assumption for the reader of the
  code, holds no value of a Session and is not logged.
- In `crates/core`, each kind of ID (Session, thread, turn, tool call, write
  ID, stable ID) and each quantity with a unit (bytes, milliseconds, tokens)
  is a type of its own. The code that takes a protocol message apart makes
  these values, and past it none travels as a bare string or integer. A
  function that the crate defines takes no `bool` parameter: a choice
  between two behaviours is an enum.
- Where the expected result is a whole value (a record, an event, a request
  or a rendered text), the test compares it whole in one comparison, against
  the expected value written in the test or held in its golden file.
- Test support that production must not hold stands in `crates/testkit`,
  since no code is compiled in or out by a feature.
