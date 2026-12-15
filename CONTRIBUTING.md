# Contributing

Contributions of any size and any authorship — human, AI, or both — are
welcome. Contributions nobody understands are not. A 300k-line change with a
clear paper trail can merge; a 3-line change nobody can explain cannot.

Read [AGENTS.md](AGENTS.md) first for the repository map, build and test
commands, and where each service's contract lives. What follows is the
pre-PR self-check, and it is tool-neutral: run it by hand, or have whatever
coding agent you use run it. Claude Code also exposes it as `/pr-selfcheck`,
and the check before a push as `/verify`.

This procedure extracts the evidence of understanding. Run it before opening a
PR and paste the filled answer sheet into the PR description. **If you cannot
fill a field truthfully, you are not ready to submit** — resolve the gap first,
do not paper over it. Reviewers spot-check the sheet against the diff; an
unexplained load-bearing change is grounds for rejection without further
review. Polish is the contributor's cost; clarity is everyone's gain.

## Local verification

Run `make test` while iterating; it needs no Docker, PostgreSQL, or MinIO.
Before submitting, run `make lint` and the tests that own what you changed:
`go test` for a package, with `TETRAL_TEST_DATABASE_URL` set when its tests
need a database, and the whole-system tests of
[integration](integration/README.md) for a path of the product. Native
`go test` and `bun test` commands remain available for a single owning
package.

Before a push, run the check of
[Before a push](docs/testing.md#before-a-push): the cheapest checks of what
changed, the five processes once, and the record of what ran under `Tests`.
See [docs/testing.md](docs/testing.md) for the test layers and each command.
On GitHub the workflows of [CI](docs/testing.md#ci) run the commands again;
a red workflow is read, never run again in the hope it turns green.

## During the work, not after

Keep an implementation-notes file while you work. Whenever reality forces you
off your plan — an edge case, a surprising dependency, a rejected approach —
log it under a `Deviations` heading and keep going. The answer sheet below is
distilled from these notes; a sheet reconstructed from memory after the fact
reads differently from one grown during the work, and reviewers can tell.

## The five steps

1. **Inventory.** Read your own full diff (`git diff main...HEAD`). Classify
   every hunk: behavior / test / doc / mechanical. If you cannot say what a
   hunk is for, stop here.
2. **Interrogate the load-bearing hunks.** For each behavior hunk, answer in
   writing:
   - What breaks or is missing without this change?
   - Why this shape — why here, why this way, what alternative did you reject?
   - What could it break? Who calls this code; which invariant is nearby?
   For the third question, open the touched service's `README.md`, find its
   invariants (the *Seams* and *States & lifecycle* sections), quote the one
   your change lives next to, and state why it still holds.
3. **Docs follow behavior.** For each behavior change, name the owning doc
   (the touched service's README section) and either point at your doc delta
   or state in one line why no doc is affected.
4. **Tests prove claims.** Every behavioral claim in your sheet names the test
   that pins it. Run the focused suites and `make test`; record the counts.
5. **Fill the answer sheet** below and paste it into the PR description.

## The answer sheet

Fixed headings, fixed order. Write `none` under an axis that does not apply —
do not delete the heading. No free-form walls of prose: short entries under
the right heading.

```markdown
## Intent
<one or two sentences: the problem and the outcome>

## Information flow
- before: <who sent what to whom>
- after: <what moves differently now>

## Life cycle
- <object whose states/timing changed>: <the change>

## Ownership
- <fact or resource>: <owner before> → <owner after>

## Invariants
- "<verbatim quote>" (<which service README>) — <why your change preserves it>

## Deviations
- <what the work forced you to discover or change, from your notes; `none`
  on a large diff is itself a review signal>

## Docs
- <owning service README>: updated | not affected because <one line>

## Tests
- <claim> → <test name / file>, <pass counts>
- verification: <each command run before the push, its counts and time>, or
  `none` and the reason

## Risk
- <what could go wrong once merged, who would notice and how>

## How to revert
- <the revert of the merge commit is enough | what else must be undone: a
  migration, stored data, a setting>
```
