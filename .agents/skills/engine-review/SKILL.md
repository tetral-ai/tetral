---
name: engine-review
description: Review Tetral Engine or CLI code changes and verify repairs through real caller outcomes. Use for independent code review and incremental re-review.
---

# Engine review

[REVIEW.md](../../../REVIEW.md) holds the bar, the labels, the rounds and the
questions by path. Read it from the pinned base, not from the change:

```sh
git show "$(git merge-base origin/main HEAD):REVIEW.md"
```

1. Pin the revision, the comparison base and the agreed scope. Start with the
   user's or operator's goal. Before reading test expectations, identify what
   the receiver can observe, what else must keep working and what the next
   action could reveal.
2. Trace the journey through the diff and its callers. Vary a legal input,
   order or dependency failure where ownership changes. An acknowledgement
   proves acceptance only. For example, while one workspace retries, stop a
   stream in another: the provider disconnects, the public turn ends, no late
   reply appears, and the next message works. Compare both workspace orders
   and a healthy control. When a shape that others read changes (a column, a
   wire or record field, the API file), find its unchanged callers by name,
   including tests that seed their own copy of a table or stand in for a
   peer, and judge the final file against the pull request's base, not the
   branch's previous commit.
3. Verify at the real boundary. Reuse matching runs. For an Engine chain, in a
   prepared checkout with a private local test database, use
   [chain.py](../../../scripts/chain.py) from the repository root:

   ```sh
   python3 scripts/chain.py find WORD...
   python3 scripts/chain.py run TestName[/case]... [--driver EXTERNAL_TEST_FILE]
   ```

   It refuses programs that differ from a build of the checkout. For a baseline
   built elsewhere add `--artifact-only`. Its receipts say so and prove nothing
   about the checkout. Inspect a failed run before repeating it.
   [Testing](../../../docs/testing.md) gives the commands of each product.
4. To test a verifier, compare a valid observation with one wrong outcome and
   name the check that told them apart. Keep a verifier's miss separate from a
   product failure. Use a lower-level check only for an outcome that the real
   journey cannot exercise economically. A new focused test names the wrong
   outcome it catches and why no shared check can; without both, ask for the
   shared check instead. When a change removes tests, change what each
   guarded and name the shared check that still fails; where none does, read
   what the receiver gets (the outbound request, the stored row) before
   calling the difference unobservable.
5. Read a hosted run by the steps and jobs that ran: a failed step stops the
   steps after it unless they run on failure, and a job that needs it is
   skipped unless it runs always. A step that did not run did not pass.
6. Report as `REVIEW.md` says. Settle business expectations with the owner.
   Keep reusable, sanitized reproductions where permitted.

Close with one record:

`goal | artifact (revision, digest, evidence link) | trigger and actual peer (distinguish absent trigger vs observed failure) | receiver counts and next action | control | unknown and next owner`
