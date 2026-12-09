---
name: verify
description: Run before a push. Checks what the change touched, starts the four Engine processes once through a whole-system test, confirms nothing is left running, and records what ran for the pull request.
---

# Verify

The procedure lives in [docs/testing.md](../../../docs/testing.md#before-a-push)
at the repository root, so that every contributor and every coding agent reads
the same text. Read it there and follow its three steps: the cheapest checks
of what changed, the four processes once, and the record for the pull
request's `Tests` heading.

This file exists only so the skill is reachable by name from this repository.
