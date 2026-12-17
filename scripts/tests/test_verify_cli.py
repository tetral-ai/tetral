from pathlib import Path
import tempfile
import unittest

from loading import script

verify = script("verify-cli")

RECORD = """# isolation_linux.each_bwrap_offer on linux-x86_64 at 0123abc

- Run: 1-2

## bwrap files a user can write

Result: passed

## bwrap files in directories that root owns

Result: not run: `sudo -n install -d /tmp/x` needs passwordless sudo: sudo: a password is required

Observations:

- none

## names that are no UTF-8

Result: not run: macOS file systems
hold only UTF-8 names
"""


class NotRun(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.acceptance = Path(folder.name)

    def report(self, **fields):
        return {"profile": "functional", "success": True, **fields}

    def test_each_case_is_named_with_its_reason_and_where_it_can_run(self):
        (self.acceptance / "record.md").write_text(RECORD)
        found = verify.cases_not_run(self.acceptance)
        self.assertEqual([(entry["test"], entry["case"]) for entry in found], [
            ("isolation_linux.each_bwrap_offer", "bwrap files in directories that root owns"),
            ("isolation_linux.each_bwrap_offer", "names that are no UTF-8"),
        ])
        shown = verify.summary(self.report(not_run=found))
        self.assertIn("functional: passed, 2 not run", shown)
        self.assertIn("not run: isolation_linux.each_bwrap_offer: bwrap files in directories that root owns", shown)
        self.assertIn("reason: `sudo -n install -d /tmp/x` needs passwordless sudo: sudo: a password is required", shown)
        self.assertIn("reason: macOS file systems hold only UTF-8 names", shown)
        self.assertEqual(shown.count("instead: run it in a container"), 1)
        self.assertNotIn("bwrap files a user can write", shown)

    def test_a_case_whose_reason_or_name_is_missing_is_still_reported(self):
        for name, record in {
            "no reason": "# t.a on linux-x86_64 at 0\n\n## a case\n\nResult: not run\n",
            "an empty reason": "# t.a on linux-x86_64 at 0\n\n## a case\n\nResult: not run: \n",
            "no name": "# t.a on linux-x86_64 at 0\n\nResult: not run: a reason\n",
        }.items():
            with self.subTest(name):
                (self.acceptance / "record.md").write_text(record)
                shown = verify.summary(self.report(not_run=verify.cases_not_run(self.acceptance)))
                self.assertIn("1 not run\n  not run: t.a", shown)

    def test_the_records_of_an_earlier_run_in_the_same_folder_are_left_out(self):
        (self.acceptance / "old.md").write_text(RECORD)
        earlier = set(self.acceptance.glob("*.md"))
        self.assertEqual(verify.cases_not_run(self.acceptance, earlier), [])

    def test_a_skipped_reference_test_is_named(self):
        tests = [{"package": "p", "name": "TestA", "result": "skip"}, {"package": "p", "name": "TestB", "result": "pass"}]
        self.assertIn("1 not run\n  not run: p TestA", verify.summary(self.report(profile="reference", tests=tests)))

    def test_a_run_with_nothing_left_out_says_so(self):
        self.assertEqual(verify.summary(self.report(not_run=[])), "functional: passed, 0 not run")

    def test_the_container_recipe_it_names_exists(self):
        guide = (Path(verify.__file__).parents[1] / "docs" / "testing.md").read_text()
        self.assertIn("### Cases that need passwordless sudo\n", guide)


if __name__ == "__main__":
    unittest.main()
