# Shared test vectors across services

Each file here is input to the tests of more than one service, so a change on
one side shows in the other side's tests without running them together.

| Vectors | Written by | Read by |
|---|---|---|
| `run-tool-canonical-vectors.json` | by hand | no reader at present: the Go test that read it was removed |
| `provider-requests/*.json` | no writer yet: the ProviderRequest the Runtime builds from one Agent Controller context | Gateway `provider-gateway/test/unit/runtime-provider-requests.test.ts` |
| `task-notifications/*.json` | `internal/runtimecontrol` `task_test.go`: the canonical task-notification payloads the Agent Controller delivers | no reader yet |
| `admitted-pdfs/*.json` | `internal/sessionevent` `admitted_pdf_test.go`: PDFs of 60 pages the public API admits, one for each way a PDF stores its cross-reference and object streams, each with the pages the entry counted | Gateway `provider-gateway/test/unit/media.test.ts`; `integration` `engine_chain_media_test.go` |
| `provider-stream-events/*.json` | Gateway `provider-gateway/test/unit/provider-stream-event-vectors.test.ts`: the frames and final gRPC status its server sends for one provider outcome | no reader yet |

A vector a test writes is the producer's real output. The producer's test
compares its output with the file and fails on any difference. It rewrites the
file only when `TETRAL_UPDATE_VECTORS=1` is set, which CI never does; run the
readers after a rewrite. A reader fails on a vector it has no expectation for
and on an expectation without a vector.

A reader cannot see a vector its producer stopped writing. A Go producer
package lists the vectors it writes, with the top-level test that writes each,
in its `testdata/pinned-vectors.json`, which the rewrite updates; the package's
run fails when a test it ran whole did not write a listed vector, and
`internal/testvector` fails on a vector that no producer lists. The Gateway's
`provider-stream-event-vectors.test.ts` fails when a row it ran declares a
vector it did not write.

The Runtime's Rust code has no writer or reader of these files yet: the
Runtime code that builds provider requests writes `provider-requests/` again,
and the Runtime code that reads task notifications and provider streams brings
back the readers of `task-notifications/` and `provider-stream-events/`.
