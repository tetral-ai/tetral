---
name: investigate
description: Trace a Tetral Engine or CLI symptom to the process that owns it. Use for a failed run, a log line, an error code or a report of wrong behavior, before anything is changed.
---

# Investigate

Ends with the owner of the fault and evidence for it, not with a fix.

1. **State the symptom as its receiver saw it.** Who saw what, when, at which
   revision, and what they did next. Keep the first failure's log.
2. **Find the seam.** From the repository root:

   ```sh
   python3 scripts/chain.py find THE LOG LINE, ERROR CODE OR SUBJECT
   ```

   It gives the contract that covers the symptom, the test that holds it and
   the peers that test starts. Without a match, use the service map in
   [AGENTS.md](../../../AGENTS.md#service-map) and follow the work through
   [the architecture](../../../docs/architecture.md). For a log event, search
   for its name in the `observability.json` files: several services can emit
   the same outcome.
3. **Read the record's writer.** A cause comes from the code that wrote the
   line or the row, read now. The process that logged a failure is often not
   the one that caused it: check both sides of the call.
4. **Separate the trigger from its absence.** Name the actual peer. Say
   whether the condition was driven and the failure observed, or never driven.
   A peer in a test may hide what the real one does; `find` says which.
5. **Reproduce at the cheapest boundary that still shows it**, with a control
   that must stay healthy. For a whole-system test,
   `python3 scripts/chain.py run TestName[/case]`. For one that is not in the
   checkout, add `--driver FILE`.
6. **Tell the apparatus from the product.** A database out of connections, an
   old program or a runner without resources is a fault of the run. See
   [Diagnosis](../../../docs/testing.md#diagnosis).

Then hand over one record:

`goal | artifact (revision, digest, evidence link) | trigger and actual peer (distinguish absent trigger vs observed failure) | receiver counts and next action | control | unknown and next owner`
