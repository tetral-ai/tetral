# Review

What a review of this repository asks, and what may block a change. Read this
file from the pull request's pinned base on `main`, never from its head: a
change is judged by the rules it started from. A pull request that edits this
file is judged by the version on its base.

## The bar

- **Start at the receiver.** Name the caller, operator or process that sees
  the result, and what its next action shows. Compare that with the goal.
- **A path selects a question, not a finding.** The table below says what to
  ask when a path changes. Most changes answer it without a defect.
- **A claim without evidence stays open.** Write what would settle it and who
  can. An open claim is neither a finding nor an approval.
- **Block only for** a harm you can reach from a legal input, order or
  dependency failure, or for a verifier you have shown to accept a wrong
  outcome. Give the trigger, the consequence, the source lines, the smallest
  repair and what will show it closed.
- **A missing trigger is not a pass.** Say whether the failure was driven and
  did not happen, or was never driven. A skipped test proves nothing.

## Findings

Group them by cause, most severe first.

| Label | Meaning | Limit |
|---|---|---|
| `Important` | This change adds or worsens a reachable harm, or its verifier accepts a wrong outcome. Blocks. | none |
| `Pre-existing` | The harm is on the base already. Goes to its own issue and does not block. | none |
| `Nit` | Everything else worth saying. Does not block. | 2 |

## Rounds

- A re-review checks the open outcomes, then the callers that the new commits
  affect. It does not start over, and it reuses runs of unchanged code.
- A finding closes on the journey that showed it, or is withdrawn with the
  reason.
- After three rounds on the same outcome, stop. Give the owner the two
  positions, the evidence for each and the decision that is needed.

## Questions by path

Run the named tests with `python3 scripts/chain.py run NAME...` and look for
others with `find`. Each row goes when its last column holds.

| Paths | Risk / Failure Mode | Required Boundary Proof & Control | Retire when |
|---|---|---|---|
| **Delivery identity and test relays**: `services/agent-controller/delivery/`, `integration/engine_chain_relay_test.go`, `services/agent-runtime/crates/ports/` | A settlement that arrives late lets a redelivery replace the identity of the first call. A test relay that ends HTTP/2 itself hides a `GOAWAY` from the Runtime. | Hold the first delivery through its commit, then send the late input. Check the next turn and how often the receiver was asked. Control: a stale write that may be replaced is replaced. Both in `integration/engine_chain_interrupt_test.go`. For a retirement, the Runtime's own connection retires with a live stream (`retiringPeer`), and a request that was accepted and then cancelled is not sent again. | Delivery identity is a constraint of the database, and no test relay ends HTTP/2. |
| **Gateway turn admission**: `services/gateway/packages/provider-gateway/` (`admission.ts` and its callers) | One workspace starves another, a free slot stays idle, a waiter that left still counts, or a token that ran out in the queue reaches the provider. | Both workspace orders, dispatch order, the counts after a cancelled and an expired waiter, the binding token checked again on leaving the queue, the limits on queued turns and bytes, and a healthy turn afterwards (`integration/engine_chain_turn_admission_test.go`). Only when admission changes. | A model of the queue checks all of these against the real Gateway in CI. |
| **Provider and customer-key failures**: `services/gateway/packages/provider-gateway/`, `services/agent-runtime/crates/core/src/ports/model_port.rs`, `services/agent-runtime/crates/ports/src/gateway_client.rs` | A failure gets the wrong class: a Session ends for good on a passing fault, a rejected key is retried, or the developer is told the wrong remedy. | How often the provider was asked, the public error and its remedy, and a healthy next turn. Follow the code to its consumer in the Runtime (`provider_*`, `credential_required`), even when only the Gateway changed. Control: a neighbouring code that must keep its class. | One shared vector file drives both sides for every code. |
| **Failure events**: `**/observability.json` and the code that emits a failure | Under the default `TETRAL_LOG_BURST=1` the second Session's failure is suppressed, so an operator cannot attribute it. | List every service that emits the outcome. Where operators rely on the event, show two Sessions still told apart in the real logs, and a bounded `diagnostic.suppressed` summary past the limit. A declared `burst: 32` counts occurrences of the event, not per Session. | The recorder limits by Session. |
| **Script host drain**: `services/script-host/` | A test of the race between admission and drain fails on its own cold connection, or a warm-up hides a real cold-connection fault. | For the race, first show health on the same channel (`services/script-host/tests/drain.rs`). Keep the cold-connection tests without it. | The script host's client reports a connection as ready by itself. |
| **CLI isolation on Linux**: `cli/crates/execution/src/isolation/` | A launcher chosen on the host differs from the one the command gets, or a case that needs root is skipped unseen. | The outer `planted_launcher()`, the probe for `--argv0`, and `PATH` unset, never set to `""`. Run root-owned cases in [the container](docs/testing.md#cases-that-need-passwordless-sudo) when the host has no `sudo -n`. | CI runs these cases and fails when one does not run. |
| **Classifiers, graders and validators**: any code that sorts, grades or admits | Two legal inputs that look alike get the same answer, or a verifier passes what it should refuse. | Compare the two most confusable legal inputs by the action or grade that follows. For malformed fields, the cases in the [`verify` skill](.agents/skills/verify/SKILL.md). | Never as a class. A single classifier leaves when its whole input domain is enumerated in a test. |
| **Release switching, unit order and launcher identity**: `deploy/promote.sh`, `deploy/rollback.sh`, `deploy/systemd/`, `internal/launcher/` | An old process outlives the switch and serves beside the new schema, and a healthy stale Gateway passes as the new release. | `go test ./internal/release ./internal/launcher`: every old Engine member stopped before `migrate` and the swap, `/ready` plus the intended `exe` or the Bun process's exact `gateway.js` argument for every expected unit, a clean rollback, and a repeat that changes nothing. A healthy stale Gateway must fail. For a lifecycle change also a live host with an open stream, the CLI, a drive and the next turn. | Automated proof covers the actual service manager and the process-identity check together. |
