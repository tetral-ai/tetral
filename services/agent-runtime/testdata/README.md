# Shared test vectors: Agent Controller and the Runtime

Each file here is input to both sides' tests, so a change on one side shows in
the other side's tests without running the two together.

| Vectors | Written by | Read by |
|---|---|---|
| `installed-builtin-policy.json` | by hand | Agent Controller `content_context_test.go` |
| `agent-controller-context/*.json` | by hand: each is the envelope `LoadContext` returns for one stored state | the Runtime's `crates/testkit/tests/thread_level.rs`: each decodes into the thread it states; `crates/testkit/tests/provider_request_vectors.rs` runs the child of `subagent-first-request-with-parent-prefix.json` to its first model request |
| `machine-table/*.json` | `integration`'s machine table test: for each of two Sessions created through the public API, the cold machine table Agent Controller would load and the machine messages the additions and removals wrote | the Runtime's `crates/testkit/tests/session_level.rs`: each Session's rows and the table after its messages |
| `queued-input/*.json` | `integration`'s undeliverable-message test: each lists a Session's runtime inputs by role and, step by step, the `AcceptInput` command Agent Controller sent with the `LoadContext` and `ReadInputContent` answers Agent Controller gave a Runtime that loaded while answering it, or the input whose delivery Agent Controller ended with no command | the Runtime's `crates/testkit/tests/thread_level.rs`: the draft and the widest measure of each loaded message row against the command Agent Controller sent |

A vector stays where its writer is. A vector written by hand or by a test
that is kept stays here with its writer; a vector whose writer is removed is
removed with it, together with its row in the writer's
`testdata/pinned-vectors.json`. The Runtime's reader decodes the protobuf JSON
of these files with `tetral_runtime_testkit::vectors`, which fails on a field
it does not read.

A vector a test writes is the producer's real output, with generated
identifiers renamed in order of first appearance. A `LoadContext` envelope
leaves out its binding token and its continuation, which are signed for one
binding, and its times are numbered in order of first appearance. In
`queued-input`, a continuation is renamed `continuation-<n>` in order instead,
and a string longer than 4,096 bytes is stored as an object: its `bytes`, its
`sha256` in hex, and `runs`, which joined in order give the string, each run a
literal string or `{"repeat": <unit>, "count": <n>}`; a reader rebuilds the
string and checks both. The producer's test
compares its output with the file and fails on any difference. It rewrites
the file only when `TETRAL_UPDATE_VECTORS=1` is set, which CI never does; run
the readers after a rewrite. A reader fails on a vector it has no expectation
for and on an expectation without a vector.

A reader cannot see a vector its producer stopped writing. Each producer
package lists the vectors it writes, with the top-level test that writes each,
in its `testdata/pinned-vectors.json`, which the rewrite updates. The package's
run fails when a test it ran whole did not write a listed vector, and
`internal/testvector` fails on a vector here that no producer lists.
