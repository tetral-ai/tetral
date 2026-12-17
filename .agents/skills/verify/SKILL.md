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

## Before a pull request (once, on the final commit)

Run the full gate: [Before a pull request](../../../docs/testing.md#before-a-pull-request).
It includes all new and changed whole-system tests together in one process
under CI's limit of two Engine stacks. Tests that pass alone can wait for each
other there.

## When the change is itself a check

A validator, grader, gate or parser of structured input is tested on what it
must refuse. For each field it relies on:

- the field is missing
- the field has the wrong type
- the field is present but empty or null
- control: a valid input that differs legitimately is still reported as a
  difference, and a valid input without one passes

A check that turns any of the first three into "nothing to report" accepts a
wrong outcome.

## The record

A skip, a case that did not run and a result from another revision are not
passes. Name them. Put the commands, counts and times under the pull request's
`Tests` heading. When someone else continues the work, hand over one record:

`goal | artifact (revision, digest, evidence link) | trigger and actual peer (distinguish absent trigger vs observed failure) | receiver counts and next action | control | unknown and next owner`
