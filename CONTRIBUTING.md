# Contributing

Contributions of any size and any authorship (human, AI, or both) are
welcome. Contributions nobody understands are not. A 300k-line change with a
clear paper trail can merge; a 3-line change nobody can explain cannot.

[AGENTS.md](AGENTS.md) has the repository map and the commands.
[docs/testing.md](docs/testing.md#before-a-push) has the checks to run while
you work and the one to run before a pull request. [REVIEW.md](REVIEW.md) is
what a reviewer asks of your change.

## The pull request

The description has three headings, which the template carries. Answer each
from what you ran and read. If you cannot, resolve the gap first or name it.

- **Goal.** The problem, the scope, and the boundary whose behavior changes:
  which caller sees what.
- **Tests.** For each behavior claim, the test at that real boundary, red
  without the change and green with it. The exact commands with their counts
  and times. What you did not observe.
- **Risk and revert.** What could still go wrong and who would notice. The
  settings that change or override the behavior. What a revert must undo
  beyond the merge commit: a migration, stored data, a setting.

Docs move in the same pull request as the behavior they describe. A red
workflow is read, never run again in the hope it turns green.

## Commits

Commits and pull request titles follow
[Conventional Commits](https://www.conventionalcommits.org/);
[AGENTS.md](AGENTS.md#contributing) gives the types and scopes.
