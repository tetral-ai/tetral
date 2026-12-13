---
name: verify
description: Run before a push. Checks what the change touched, starts the five Engine processes once through a whole-system test, confirms nothing is left running, and records what ran for the pull request.
---

# Verify

The procedure lives in [docs/testing.md](../../../docs/testing.md#before-a-push)
at the repository root, so that every contributor and every coding agent reads
the same text. Read it there and follow its three steps: the cheapest checks
of what changed, the five processes once, and the record for the pull
request's `Tests` heading. A change under `cli/` or `protocol/` runs the
profiles of `scripts/verify-cli.py` for its system: on Linux `functional`,
`release`, `task-capacity` and `reference`, on macOS `functional`, `release`,
`full-ledger` and `reference`.

A release also runs, by hand, the
[release smoke of Engine and the CLI](../../../docs/testing.md#the-release-smoke-of-engine-and-the-cli),
the real `tetral-server` against the real `tetral`. It is no step of this
check and no part of a make target, a CI job or a profile.

This file exists only so the skill is reachable by name from this repository.
