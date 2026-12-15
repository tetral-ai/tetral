---
name: verify
description: Run before a push. Check the affected products independently, run a whole-system test for Engine process changes and record the results.
---

# Verify

The procedure lives in [docs/testing.md](../../../docs/testing.md#before-a-push)
at the repository root. Run the cheapest checks of what changed. For
Engine process changes, run the five processes once. Record the results
under the pull request's `Tests` heading.

For changes to `cli/` or `protocol/`, run the profiles of
`scripts/verify-cli.py` for the current system. Linux uses `functional`,
`release`, `task-capacity` and `reference`. macOS uses `functional`,
`release`, `full-ledger` and `reference`.

Each product tests its side of the public protocol. Use the optional
[manual compatibility check](../../../docs/testing.md#manual-compatibility-check)
only when checking two real products together. Both release independently.

This file exists only so the skill is reachable by name from this repository.
