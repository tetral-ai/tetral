import os
from pathlib import Path
import subprocess
import tempfile
import unittest

from loading import ROOT, script

gate = script("ci-gate")


def git(*arguments, folder):
    identity = ["-c", "user.name=test", "-c", "user.email=test@example.invalid", "-c", "core.symlinks=true"]
    return subprocess.run(["git", *identity, *arguments], cwd=folder, check=True, capture_output=True, text=True).stdout


class Selection(unittest.TestCase):
    """Selects from the real `git diff` of a scratch repository."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(self.folder)
        git("init", "-q", folder=self.folder)

    def commit(self, **files):
        for name, text in files.items():
            path = self.folder / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
        git("add", "-A", folder=self.folder)
        git("commit", "-q", "--allow-empty", "-m", "change", folder=self.folder)
        return git("rev-parse", "HEAD", folder=self.folder).strip()

    def paths(self, before, after):
        return set(git("diff", "--no-renames", "--name-only", before, after, folder=self.folder).split())

    def test_a_changed_link_is_reported_as_the_link_and_is_a_verification_document(self):
        before = self.commit(**{".agents/skills/verify/SKILL.md": "a", ".claude/skills/README": "b"})
        link = self.folder / ".claude/skills/verify"
        link.symlink_to("../../.agents/skills/verify")
        after = self.commit()
        self.assertEqual(self.paths(before, after), {".claude/skills/verify"})
        self.assertLessEqual(self.paths(before, after), gate.VERIFICATION_DOCS)

    def test_a_copy_in_place_of_the_link_is_no_verification_document(self):
        before = self.commit(**{".agents/skills/verify/SKILL.md": "a"})
        after = self.commit(**{".claude/skills/verify/SKILL.md": "a copy"})
        self.assertFalse(self.paths(before, after) & gate.VERIFICATION_DOCS)

    def test_the_text_behind_the_link_is_reported_at_its_own_path(self):
        before = self.commit(**{".agents/skills/verify/SKILL.md": "a"})
        after = self.commit(**{".agents/skills/verify/SKILL.md": "b"})
        self.assertLessEqual(self.paths(before, after), gate.VERIFICATION_DOCS)

    def test_the_products_of_a_path(self):
        before = self.commit(README="a")
        for path, products in {
            ".claude/skills/verify": (True, False),
            ".agents/skills/engine-review/SKILL.md": (True, False),
            "REVIEW.md": (True, False),
            "scripts/chain.py": (True, False),
            "scripts/tests/test_ci_gate.py": (True, False),
            "cli/README.md": (False, True),
            "scripts/verify-cli.py": (False, True),
            "protocol/README.md": (True, True),
            "scripts/ci-gate.py": (True, True),
        }.items():
            with self.subTest(path):
                after = self.commit(**{path: path})
                self.assertEqual(gate.select({"before": before, "after": after}), products)
                git("reset", "-q", "--hard", before, folder=self.folder)

    def test_an_unreadable_diff_selects_both(self):
        self.assertEqual(gate.select({"before": "0" * 40, "after": "1" * 40}), (True, True))

    def test_the_checkout_holds_every_verification_document(self):
        present = {path for path in gate.VERIFICATION_DOCS if os.path.lexists(ROOT / path)}
        self.assertEqual(gate.VERIFICATION_DOCS - present, set())


if __name__ == "__main__":
    unittest.main()
