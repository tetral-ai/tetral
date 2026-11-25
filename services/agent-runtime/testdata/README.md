# Shared test vectors: Bridge, the Job Runner and the Runtime

Each file here is input to both sides' tests, so a change on one side shows in
the other side's tests without running the two together.

| Vectors | Written by | Read by |
|---|---|---|
| `current-request-selection.json` | by hand: the truth table both sides implement | Bridge `bridge_api_context_current_request_test.go` |
| `installed-builtin-policy.json` | by hand | Bridge `content_context_test.go` |
| `bridge-context/*.json` | Bridge's tests and the integration tests: each is the envelope `LoadContext` returned for one stored state | no reader yet |
| `mcp-manifest-commands/*.json` | integration tests: around one MCP manifest change, the session config and manifest the Runtime has installed, the `ApplyRuntimeConfig` command the Job Runner sends, and the envelope Bridge's `LoadContext` returns to a replacement Runtime | no reader yet |

A vector stays where its writer is. A vector written by hand or by a test
that is kept stays here with its writer; a vector whose writer is removed is
removed with it, together with its row in the writer's
`testdata/pinned-vectors.json`. The Runtime's Rust code has no reader of these
files yet: the Runtime code that reads one of these inputs, or writes one of
these outputs, brings its reader or writer back as a test of that code.

A vector a test writes is the producer's real output, with generated
identifiers renamed in order of first appearance. The producer's test
compares its output with the file and fails on any difference. It rewrites
the file only when `TETRAL_UPDATE_VECTORS=1` is set, which CI never does; run
the readers after a rewrite. A reader fails on a vector it has no expectation
for and on an expectation without a vector.

A reader cannot see a vector its producer stopped writing. Each producer
package lists the vectors it writes, with the top-level test that writes each,
in its `testdata/pinned-vectors.json`, which the rewrite updates. The package's
run fails when a test it ran whole did not write a listed vector, and
`internal/testvector` fails on a vector here that no producer lists.
