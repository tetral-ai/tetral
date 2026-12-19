---
name: verify
description: Check a change. Runs the fast checks of what changed before a commit. Before a pull request, and only then, runs the full gate once.
---

# Verify

Two speeds. Use the first unless you are about to open a pull request or were
asked for the full gate. [docs/testing.md](../../../docs/testing.md#before-a-push)
holds the commands of both.

## Before a commit (default)

Run the cheapest checks that can fail because of this change:
[Before a commit](../../../docs/testing.md#before-a-commit). For behavior that
crosses processes, also run the one or two tests of that path:

```sh
python3 scripts/chain.py run TestName 'TestOther/one case'
```

Do not run whole suites here, and do not repeat a run whose inputs have not
changed.

A change to a shape that others read (a column a query selects, a table, a
wire or record field, a generated file) also runs its unchanged callers. Find
them by the changed name, not by the changed tests: `git grep -n NAME` and
`python3 scripts/chain.py find WORD...`. A test that seeds its own copy of a
table or stands in for a peer, such as the seed of
`integration/protected_store_test.go`, keeps the old shape until it is run.

## Before a pull request (once, on the final commit)

Run the full gate: [Before a pull request](../../../docs/testing.md#before-a-pull-request).
It includes all new and changed whole-system tests together in one process
under CI's limit of two Engine stacks. Tests that pass alone can wait for each
other there.

Gated files are compared with the pull request's base commit, not with the
branch's previous commit or an older merge base. An approval in
`api/approved-transitions.json` names the exact base and final API files
([api/README.md](../../../api/README.md)), so every later change of the API
file needs the gate run again on the final commit. An approval may name the
final file only when the gate reports the same findings its reason covers; a
new or different finding needs a reason of its own, reviewed like any other
API change.

## Where a new check goes

A new feature or fix first extends a shared check that already crosses the
receiver: a whole-system journey, a contract check or a property over the
catalog or the rules. Add no unit test by default. A focused test needs the
concrete wrong outcome it catches, and the reason no shared check can catch it
reliably at a reasonable cost; write both in the pull request's `Tests`
heading.

## When a change removes or moves a test

Show what the test caught before it goes: change the product behaviour it
guarded, one change at a time, and name the shared check that fails instead,
such as a whole-system journey, the catalog-wide wire test in
`services/gateway/packages/provider-gateway/test/golden/anthropic-wire.test.ts`
or the rule invariants in
`services/gateway/packages/lowering/test/unit/rules-invariants.test.ts`.

A shared check that stays green does not make a change unobservable. Capture
what the receiver gets, such as the outbound provider request, and sort each
change that survives:

- the bytes are unchanged
- only an input no supported caller can send differs, shown by tracing the
  callers, including history inherited from another Session or model
- a supported route sends something else

The last kind needs an expectation at the receiver in a shared check, keyed
by provider, family or capability, never a copy of a record or a test per
model. Keep a focused test only for a gap that no shared check reaches, and
record why each removed case is no longer needed.

## When the change is itself a check

A validator, grader, gate or parser of structured input is tested on what it
must refuse. For each field it relies on:

- the field is missing
- the field has the wrong type
- the field is present but empty or null
- control: a valid input that differs legitimately is still reported as a
  difference, and a valid input without one passes

A check that turns any of the first three into "nothing to report" accepts a
wrong outcome. Fix each case's expected outcome before observing it: a check
that picks its expectation from what happened (a request went out, so check
its effort; none did, so expect the refusal) passes when a supported case is
refused or an unsupported one is sent.

## The record

A skip, a case that did not run and a result from another revision are not
passes. Name them. On a hosted run, read which steps and jobs ran: a failed
step stops the later steps of its job unless they run on failure, and a job
that needs it is skipped unless it runs always. What did not run did not pass
on that revision. Put the commands, counts and times under the pull request's
`Tests` heading. When someone else continues the work, hand over one record:

`goal | artifact (revision, digest, evidence link) | trigger and actual peer (distinguish absent trigger vs observed failure) | receiver counts and next action | control | unknown and next owner`
