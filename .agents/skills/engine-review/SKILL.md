---
name: engine-review
description: Review Tetral Engine or CLI code changes and verify repairs through real caller outcomes. Use for independent code review and incremental re-review.
---

Pin the revision, comparison base and agreed scope. Start with the user's or
operator's goal. Before reading test expectations, identify what the receiver
can observe, what else must keep working and what the next action could reveal.
Vary a legal input, order or dependency failure where ownership changes.

Trace the journey through the diff and its callers. Compare actual evidence
with the intended outcome. An acknowledgement proves acceptance. For example,
while one workspace retries, stop a stream in another. Check the provider
disconnects, the public turn ends and no late reply appears. Check the next
message separately. Compare both workspace orders and a healthy control.

Reuse matching runs. For a re-review, cover open outcomes and regressions in
the delta. Follow [testing](../../../docs/testing.md) for the affected product.
For an Engine chain in a prepared disposable checkout, use
[chain.py](scripts/chain.py) with `find WORD...` or
`run TestName[/case] [--driver EXTERNAL_TEST_FILE]`. Use the candidate's
programs and a private local test database. Check the actual executable after
a rebuild. Inspect a failed run before repeating an expensive suite.

Establish the impact at the real boundary. Use internal observations to
explain it. When testing a verifier, compare a valid observation with one
wrong outcome and name the exact check that detected it. Keep a verifier
miss separate from a product failure. Use a lower-level check only when it
protects a specific outcome the real journey cannot exercise economically.

Group findings by cause. Give the trigger, consequence, source lines, smallest
repair and observable closure. Separate inherited behavior and unverified
risks. Resolve uncertainty about business expectations with the owner.
Preserve reusable, sanitized reproductions where permitted. On the next
review, verify the repair on that journey or withdraw the finding with reasons.
