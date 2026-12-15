# Shared test vectors across services

Each file here is input to the tests of more than one service, so a change on
one side shows in the other side's tests without running them together.

| Vectors | Written by | Read by |
|---|---|---|
| `provider-requests/subagent-first-request-with-parent-prefix.json` | the Runtime's `crates/testkit/tests/provider_request_vectors.rs`: the first ProviderRequest a child thread sends, built from the Agent Controller context vector of the same name | Gateway `provider-gateway/test/unit/runtime-provider-requests.test.ts` |
| `provider-requests/invalid-tool-repair-continued.json`, `provider-requests/multi-tool-settled-out-of-order.json` | by hand, until the Runtime's writer builds them | Gateway `provider-gateway/test/unit/runtime-provider-requests.test.ts` |
| `task-notifications/*.json` | `internal/runtimecontrol` `task_test.go`: the canonical task-notification payloads the Agent Controller delivers | none: the producer's test pins each file byte for byte |
| `provider-stream-events/*.json` | Gateway `provider-gateway/test/unit/provider-stream-event-vectors.test.ts`: the frames and final gRPC status its server sends for one provider outcome | none: the producer's test pins each file byte for byte |

A vector a test writes is the producer's real output. The producer's test
compares its output with the file and fails on any difference. It rewrites the
file only when `TETRAL_UPDATE_VECTORS=1` is set, which CI never does; run the
readers, if any, after a rewrite. A reader fails on a vector it has no expectation for
and on an expectation without a vector.

A reader cannot see a vector its producer stopped writing. A Go producer
package lists the vectors it writes, with the top-level test that writes each,
in its `testdata/pinned-vectors.json`, which the rewrite updates; the package's
run fails when a test it ran whole did not write a listed vector, and
`internal/testvector` fails on a vector that no producer lists. The Gateway's
`provider-stream-event-vectors.test.ts` fails when a row it ran declares a
vector it did not write.

The Runtime's Rust code writes one file of `provider-requests/` and reads none
of the others. `task-notifications/` and `provider-stream-events/` have no
reader in another service; their producers' tests keep each payload's exact
bytes, so a change to what the Agent Controller delivers or what the Gateway
sends shows as a diff in review.
