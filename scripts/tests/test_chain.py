import contextlib
import io
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest
from unittest import mock

from loading import ROOT, script

chain = script("chain")

RETIREMENT = "integration/engine_chain_connection_retirement_test.go"
OWNERS = {
    "retirement": RETIREMENT,
    "goaway": RETIREMENT,
    "quota": "integration/engine_chain_provider_fault_test.go",
    "bwrap": "cli/tests/tests/isolation_linux.rs",
    "relay": "integration/",
    "remaining connection slots are reserved": "internal/storage/storagetest/storagetest_test.go",
    "connection reset by peer": "services/script-host/tests/drain.rs",
    "interrupt closeout call is stale": "integration/engine_chain_interrupt_test.go",
    "gateway_stream_error": RETIREMENT,
    "bwrap: execvp codex-linux-sandbox: No such file or directory": "cli/tests/tests/isolation_linux.rs",
    "connection age": (RETIREMENT, "integration/engine_chain_default_age_retirement_test.go"),
}


class InTheCheckout(unittest.TestCase):
    def setUp(self):
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(ROOT)


class Find(InTheCheckout):
    def setUp(self):
        super().setUp()
        self.listed = chain.journeys(chain.Suite(), json.loads(chain.INDEX.read_text()))

    def test_each_symptom_reaches_its_owner_with_a_contract_a_selector_and_a_peer(self):
        for query, owner in OWNERS.items():
            with self.subTest(query):
                first = chain.search(query, self.listed)[0]
                entry = self.listed[first]
                self.assertTrue(entry["file"].startswith(owner), f"{query}: {first} in {entry['file']}")
                self.assertTrue(entry["contract"] and entry["peer"])
                shown = io.StringIO()
                with contextlib.redirect_stdout(shown):
                    chain.find(query)
                for part in ("contract  ", "peer      ", "run       "):
                    self.assertIn(part, shown.getvalue())

    def test_a_log_line_that_holds_a_symptom_reaches_the_symptoms_owner(self):
        line = "FATAL: remaining connection slots are reserved for roles with the SUPERUSER attribute (SQLSTATE 53300)"
        self.assertEqual(chain.search(line, self.listed), chain.search("remaining connection slots are reserved", self.listed))

    def test_a_word_inside_another_word_is_no_match(self):
        listed = {
            "TestAPackageMessage": {"contract": "the connection of a package in storage", "symptoms": []},
            "TestTheAgeOfAConnection": {"contract": "a connection reaches its age", "symptoms": []},
        }
        self.assertEqual(chain.search("age", listed), ["TestTheAgeOfAConnection"])
        self.assertEqual(chain.search("connection age", listed), ["TestTheAgeOfAConnection"])
        for name in chain.search("connection age", self.listed):
            self.assertIn("connection age", self.listed[name]["symptoms"])

    def test_one_word_of_a_longer_symptom_does_not_hide_the_other_tests_of_that_word(self):
        self.assertGreater(len(chain.search("interrupt", self.listed)), 20)

    def test_a_query_without_a_match_fails(self):
        for query in ("zyzzyva", "..."):
            with self.subTest(query), self.assertRaises(SystemExit) as stopped:
                chain.find(query)
            self.assertIn("No journey", str(stopped.exception))

    def test_an_entry_whose_test_is_gone_fails(self):
        with self.assertRaises(SystemExit) as stopped:
            chain.journeys(chain.Suite(), {"peers": [], "journeys": {"TestThatWasRenamed": {"contract": "x"}}})
        self.assertIn("TestThatWasRenamed", str(stopped.exception))

    def test_an_entry_without_a_usable_contract_or_symptom_fails(self):
        name = next(iter(chain.Suite().tests))
        for entry in ({}, {"contract": ""}, {"contract": None}, {"contract": 1}, {"contract": "x", "symptoms": "age"},
                      {"contract": "x", "symptoms": [""]}, {"contract": "x", "symptoms": [None]}, {"contract": "x", "run": "make"}):
            with self.subTest(entry), self.assertRaises(SystemExit) as stopped:
                chain.journeys(chain.Suite(), {"peers": [], "journeys": {name: entry}})
            self.assertIn(name, str(stopped.exception))
        self.assertIn(name, chain.journeys(chain.Suite(), {"peers": [], "journeys": {name: {"contract": "x"}}}))

    def test_a_test_that_starts_the_fake_provider_itself_is_not_shown_as_one_without_a_model(self):
        for name in (
            "TestAPlatformKeyThatIsRateLimitedCoolsForTheTimeItWasToldAndOneThatIsRefusedIsSetAsideWhileEachTurnGoesOnWithTheNextKey",
            "TestADueOpenAISignInIsRenewedOnceForTwoSessionsAskingTogetherStoredSealedAndWhenTheIssuerRefusesItTheTurnEndsWithNothingWritten",
            "TestAVaultAndItsCredentialsGoThroughTheirLifeAndTheSessionsOwnKeyIsUsedBeforeThePlatformKeysAndIsNotReplacedByThemWhenRefused",
            "TestTwoPDFsOfSixtyPagesReachAModelThatReadsAHundredWithTheOlderOneReplacedWhereItStood",
            "TestAPDFOfSixtyPagesIsStoredWithItsSixtyPagesAndCountsAgainstTheHundredAModelReadsHoweverItWasWritten",
        ):
            with self.subTest(name):
                peer = " ".join(self.listed[name]["peer"])
                self.assertIn("the fake model provider. The Gateway under test is bundled from services/gateway", peer)
                self.assertNotIn("no model", peer)
        control = " ".join(self.listed["TestEngineChainInitWorkspacesStartStopAndRepeat"]["peer"])
        self.assertIn("bin/gateway.js among them, with no model", control)
        self.assertNotIn("fake model provider", control)

    def test_a_test_that_attaches_a_machine_by_any_helper_shows_it(self):
        machine = "a machine played by the protocol client of `integration/enginetest`"
        for name in (
            "TestALocalMCPCallThatFailsThrowsWhatItsComputerReportedAndOneOverItsBoundIsNotSent",
            "TestAnAcceptedReadyOfANewConnectionKeepsOnlyTheToolListsOfTheLocalMCPServersItNames",
            "TestAContainerCLIOnAComputerOfASandboxedInstanceIsSentNoCommandNotEvenOneTheReviewerAllowedOutOfTheSandbox",
            "TestAnEphemeralComputersFirstCommandAsksForAMachineAndACommandAfterItsLeaseRanOutWakesIt",
            "TestADriveSyncReportWhoseStoredAnswerIsLostIsReadFromWhatIsStoredAndToldToTheModelOnce",
        ):
            with self.subTest(name):
                self.assertTrue(any(machine in peer for peer in self.listed[name]["peer"]))
        shown = io.StringIO()
        with contextlib.redirect_stdout(shown):
            chain.find("local mcp call fails")
        first = shown.getvalue().split("\nTest")[0]
        self.assertTrue(first.startswith("TestALocalMCPCallThatFails"), first)
        self.assertIn(f"peer      {machine}", first)
        self.assertIn("peer      the five real processes and the fake model provider", first)
        without = self.listed["TestAMessageIsAnsweredByTheModelThroughTheFourProcessesAndTheSessionRestsIdle"]["peer"]
        self.assertFalse(any(machine in peer for peer in without))

    def test_a_test_whose_peers_the_index_cannot_tell_is_shown_as_unknown(self):
        for name in ("TestPostgreSQLProtectedStoreConnections", "TestObjectStoreProtectedConnections"):
            with self.subTest(name):
                self.assertEqual(self.listed[name]["peer"], [])
                shown = io.StringIO()
                with contextlib.redirect_stdout(shown):
                    chain.find(name)
                first = shown.getvalue().split("\nTest")[0]
                self.assertTrue(first.startswith(name), first)
                self.assertIn("peer      unknown: ", first)
                self.assertNotIn("harness", first)

    def test_a_name_of_mixed_case_is_found_in_any_case(self):
        for spelled in ("OpenAI sign in", "DeepSeek", "PostgreSQL protected store"):
            with self.subTest(spelled):
                self.assertTrue(chain.search(spelled, self.listed))
                self.assertEqual(chain.search(spelled.lower(), self.listed), chain.search(spelled, self.listed))
        self.assertIn("TestADueOpenAISignInIsRenewedOnce", chain.search("openai sign in", self.listed)[0])

    def test_every_helper_that_names_a_peer_exists(self):
        source = "\n".join(path.read_text() for path in chain.SUITE.rglob("*.go"))
        defined = set(re.findall(r"^func (?:\([^)]*\) )?(\w+)\(", source, re.M))
        named = {helper for peer in json.loads(chain.INDEX.read_text())["peers"] for helper in peer["started_by"]}
        self.assertEqual(named - defined, set())

    def test_a_relayed_conversation_is_never_shown_as_a_retirement_peer(self):
        peers = json.loads(chain.INDEX.read_text())["peers"]
        suite = chain.Suite()
        retiring = suite.peers("TestARequestTheGatewayTookAndThenCancelledIsNotSentAgain", peers)
        relayed = suite.peers("TestARequestEndRefusedForAnEarlierDeliveryOfItsInterruptIsEndedByTheNextDeliveryAndNotAskedAgain", peers)
        self.assertTrue(any("retiringPeer" in peer for peer in retiring))
        self.assertFalse(any("retiringPeer" in peer for peer in relayed))
        self.assertTrue(any("never reaches the Runtime" in peer for peer in relayed))


def ended(test, action, elapsed=1.0):
    return {"Action": action, "Test": test, "Elapsed": elapsed}


class Run(InTheCheckout):
    def judged(self, names, events, code=0):
        receipts = chain.Receipts(names)
        for event in events:
            receipts.take(event)
        shown = io.StringIO()
        with contextlib.redirect_stdout(shown):
            failure = receipts.show(2.0, code)
        return failure, shown.getvalue()

    def test_every_selected_test_that_passed_is_named(self):
        failure, shown = self.judged(["TestA", "TestB"], [ended("TestA/one", "pass"), ended("TestA", "pass"), ended("TestB", "pass")])
        self.assertIsNone(failure)
        self.assertIn("PASS      TestA (1.0s; cases: 1 pass)", shown)
        self.assertIn("2 selected, 2 passed, 0 failed, 0 skipped, 0 without a result", shown)

    def test_a_skip_at_any_depth_or_a_missing_result_is_no_pass(self):
        for name, events in {
            "a skipped test": [ended("TestA", "skip"), ended("TestB", "pass")],
            "a skipped case": [ended("TestA/one", "skip"), ended("TestA", "pass"), ended("TestB", "pass")],
            "a case of a case": [ended("TestA/one/two", "skip"), ended("TestA/one", "pass"), ended("TestA", "pass"), ended("TestB", "pass")],
            "no result": [ended("TestB", "pass")],
            "nothing ran": [],
        }.items():
            with self.subTest(name):
                failure, shown = self.judged(["TestA", "TestB"], events)
                self.assertIn("Incomplete evidence", failure)
                self.assertNotIn("PASS      TestA", shown)

    def test_a_case_that_matched_nothing_is_not_covered_by_its_parents_pass(self):
        failure, shown = self.judged(["TestA/renamed"], [ended("TestA", "pass")])
        self.assertIn("Incomplete evidence", failure)
        self.assertIn("NO RESULT TestA/renamed", shown)

    def test_a_failed_process_fails_the_run_whatever_the_receipts_say(self):
        self.assertIn("exited 1", self.judged(["TestA"], [ended("TestA", "pass")], code=1)[0])

    def test_names_are_exact_and_one_pattern_selects_them_all(self):
        self.assertEqual(chain.pattern(["TestA", "TestB/by its parent".replace(" ", "_")]), "^TestA$|^TestB$/^by_its_parent$")
        self.assertEqual(chain.selector("TestB/by its parent"), "TestB/by_its_parent")
        for wrong in ("testA", "Test", "TestA|TestB", "TestA.*", "TestA/"):
            with self.subTest(wrong), self.assertRaises(SystemExit):
                chain.selector(wrong)

    def test_an_unknown_test_stops_before_anything_is_built(self):
        with mock.patch.object(chain.subprocess, "Popen") as started, self.assertRaises(SystemExit) as stopped:
            chain.run(["TestThatDoesNotExist"])
        started.assert_not_called()
        self.assertIn("TestThatDoesNotExist is no test", str(stopped.exception))

    def test_a_journey_of_another_suite_is_answered_with_its_own_command(self):
        name = "TestARefusedConnectionKeepsItsSQLStateWhetherOrNotTheConnectionLimitCanBeRead"
        with self.assertRaises(SystemExit) as stopped:
            chain.run([name])
        self.assertIn("./internal/storage/storagetest", str(stopped.exception))


class Preflight(InTheCheckout):
    def test_another_go_version_stops_the_run(self):
        with mock.patch.object(chain, "output", return_value="go1.0"), self.assertRaises(SystemExit) as stopped:
            chain.check_go()
        self.assertIn("Set GOTOOLCHAIN=go", str(stopped.exception))

    def test_the_stacks_asked_for_must_fit_the_servers_limit(self):
        address = {"TETRAL_TEST_DATABASE_URL": "postgres://localhost/postgres"}
        with mock.patch.dict(os.environ, address), contextlib.redirect_stdout(io.StringIO()):
            with mock.patch.object(chain, "output", return_value="100"):
                chain.check_database(2)
                with self.assertRaises(SystemExit) as stopped:
                    chain.check_database(3)
        self.assertIn("max_connections=150", str(stopped.exception))

    def test_a_database_on_another_host_is_refused_without_its_address(self):
        with mock.patch.dict(os.environ, {"TETRAL_TEST_DATABASE_URL": "postgres://u:secret@db.example/x"}):
            with self.assertRaises(SystemExit) as stopped:
                chain.check_database(2)
        self.assertNotIn("secret", str(stopped.exception))

    def test_missing_and_linked_programs_stop_the_run(self):
        with tempfile.TemporaryDirectory() as folder:
            folder = Path(folder)
            with self.assertRaises(SystemExit) as stopped:
                chain.report_programs(folder)
            self.assertIn("omits the Runtime", str(stopped.exception))
            for name in (*chain.REBUILT_TO_COMPARE, *chain.OTHER_PROGRAMS):
                (folder / name).write_bytes(b"program")
            (folder / "tetral-server").unlink()
            (folder / "tetral-server").symlink_to(folder / "tetral-entry")
            with self.assertRaises(SystemExit) as stopped:
                chain.report_programs(folder)
            self.assertIn("real model providers", str(stopped.exception))


class Programs(InTheCheckout):
    name = "TestAMessageIsAnsweredByTheModelThroughTheFourProcessesAndTheSessionRestsIdle"

    def setUp(self):
        super().setUp()
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        for name in (*chain.REBUILT_TO_COMPARE, *chain.OTHER_PROGRAMS):
            (self.folder / name).write_bytes(b"program")

    def run_with(self, build, **options):
        """Runs one test through `chain.run`. Only `make` and `go test` are played."""
        real, start, tests = subprocess.run, subprocess.Popen, []

        def make(command, **settings):
            if command[0] != "make":
                return real(command, **settings)
            target = Path(command[-1].removeprefix("BIN="))
            for name, content in build.items():
                (target / name).write_bytes(content)
            return mock.Mock(returncode=0 if build else 2, stdout="", stderr="broken.go:7:2: undefined: gone\n")

        tested = mock.MagicMock(returncode=0, stdout=[json.dumps(ended(self.name, "pass"))])
        tested.__enter__.return_value = tested

        def go_test(command, *arguments, **settings):
            if command[:2] != ["go", "test"]:
                return start(command, *arguments, **settings)
            tests.append(command)
            return tested

        shown, stopped = io.StringIO(), None
        with mock.patch.dict(os.environ, {"TETRAL_TEST_ENGINE_BIN": str(self.folder)}), \
                mock.patch.object(chain, "check_go"), mock.patch.object(chain, "check_database"), \
                mock.patch.object(chain.subprocess, "run", side_effect=make) as ran, \
                mock.patch.object(chain.subprocess, "Popen", side_effect=go_test), \
                contextlib.redirect_stdout(shown):
            try:
                chain.run([self.name], **options)
            except SystemExit as stop:
                stopped = str(stop)
        built = any(call.args[0][0] == "make" for call in ran.call_args_list)
        return stopped, shown.getvalue(), bool(tests), built

    def test_programs_identical_to_a_build_of_the_checkout_run(self):
        stopped, shown, tested, _ = self.run_with(dict.fromkeys(chain.REBUILT_TO_COMPARE, b"program"))
        self.assertIsNone(stopped)
        self.assertTrue(tested)
        self.assertIn("\nreceipts:\n", shown)
        self.assertNotIn("ARTIFACT-ONLY", shown)
        self.assertIn("not shown to be built from this checkout: tetral-agent-runtime.", shown)
        self.assertIn("a hint, not proof", shown)

    def test_a_stale_program_is_refused_before_any_test_runs(self):
        for stale in chain.REBUILT_TO_COMPARE:
            with self.subTest(stale):
                build = {**dict.fromkeys(chain.REBUILT_TO_COMPARE, b"program"), stale: b"another"}
                stopped, shown, tested, _ = self.run_with(build)
                self.assertFalse(tested)
                self.assertIn(f"Nothing ran: {stale} in {self.folder} differs from a build of this checkout", stopped)
                self.assertNotIn("receipts", shown)

    def test_a_program_that_the_build_did_not_make_is_refused(self):
        stopped, _, tested, _ = self.run_with({"tetral-server": b"program"})
        self.assertFalse(tested)
        self.assertIn("tetral-entry, tetral-agent-controller, tetral-auth-policy, gateway.js", stopped)

    def test_a_checkout_that_does_not_build_is_refused_with_the_compilers_reason(self):
        stopped, shown, tested, _ = self.run_with({})
        self.assertFalse(tested)
        self.assertIn("Nothing ran: `make engine-programs` fails in this checkout", stopped)
        self.assertIn("broken.go:7:2: undefined: gone", stopped)
        self.assertNotIn("receipts", shown)

    def test_artifact_only_runs_the_programs_as_they_are_and_labels_the_receipts(self):
        for build in ({}, dict.fromkeys(chain.REBUILT_TO_COMPARE, b"another")):
            with self.subTest(build):
                stopped, shown, tested, built = self.run_with(build, artifact_only=True)
                self.assertIsNone(stopped)
                self.assertTrue(tested)
                self.assertFalse(built)
                self.assertIn("\nreceipts: ARTIFACT-ONLY, not checkout verification\n", shown)
                self.assertRegex(shown, r"1 selected, 1 passed, .*s, ARTIFACT-ONLY, not checkout verification\n")
                self.assertNotIn("identical", shown)

    def test_artifact_only_is_off_unless_asked_for(self):
        for arguments, asked in ((["run", "TestA"], False), (["run", "TestA", "--artifact-only"], True)):
            with self.subTest(arguments), mock.patch.object(chain.sys, "argv", ["chain.py", *arguments]), \
                    mock.patch.object(chain, "run") as ran:
                chain.main()
                self.assertIs(ran.call_args.args[-1], asked)


if __name__ == "__main__":
    unittest.main()
