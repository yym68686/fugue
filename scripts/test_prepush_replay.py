import io
import os
from pathlib import Path
import tempfile
import unittest
from threading import Event
from unittest import mock

from scripts import prepush, prepush_replay


class ReplayTest(unittest.TestCase):
    def test_full_fallback_checks_exact_snapshot_and_does_not_qualify_for_p95(self):
        broad = {"paths": ["internal/a/a.go", "internal/b/b.go"], **prepush_replay.prepush_shadow.full("multiple owners")}
        for selected, snapshots, should_fail in (
            (broad, ["source", "source"], False),
            (broad, ["source", "different"], True),
            ({**broad, "goTests": [["go", "test", "./internal/a"]]}, ["source", "source"], True),
        ):
            with self.subTest(selected=selected, snapshots=snapshots):
                comparison = {
                    "disposition": "full-verification-required",
                    "sourceSnapshot": "source",
                    "native": {"selection": selected},
                }

                def gate(*, shadow_select, shadow_result, shadow_build_first, shadow_full_timeout):
                    self.assertTrue(shadow_build_first)
                    self.assertEqual(shadow_full_timeout, prepush_replay.prepush_local.FULL_VERIFICATION_TIMEOUT_SECONDS)
                    shadow_result({
                        "status": "pass", "elapsedLimitMs": shadow_full_timeout * 1000,
                        "selection": shadow_select("base"),
                    })
                    return 0

                with (
                    mock.patch.object(prepush, "_run_gate", side_effect=gate),
                    mock.patch.object(prepush_replay.prepush_shadow, "snapshot", side_effect=snapshots),
                    mock.patch.object(prepush_replay.prepush_shadow, "compare_targets", return_value=comparison) as compare,
                ):
                    if should_fail:
                        with self.assertRaises(ValueError):
                            prepush_replay.replay_full_fallback("cross-domain", "base")
                    else:
                        result = prepush_replay.replay_full_fallback("cross-domain", "base")
                        compare.assert_called_once_with("base", ("linux/amd64", "linux/arm64"))
                        self.assertEqual(result["result"]["status"], "pass")
                        self.assertFalse(result["productionAuthorization"])
                        self.assertNotIn("summary", result)

    def test_target_checked_sample_uses_the_conservative_selector_in_the_timed_gate(self):
        def gate(*, shadow_select, shadow_result, shadow_build_first):
            self.assertIs(shadow_select, prepush_replay.prepush_shadow.conservative_report)
            self.assertTrue(shadow_build_first)
            shadow_result({"status": "pass"})
            return 0

        with mock.patch.object(prepush, "_run_gate", side_effect=gate):
            result = prepush_replay.candidate_sample(build_first=True, verify_targets=True)
        self.assertEqual(result["status"], "pass")
        self.assertGreaterEqual(result["elapsedMs"], 0)

    def test_candidate_keeps_non_selection_checks_and_cannot_write_production_receipt(self):
        results = []
        seen = []

        def command(args, _timeout):
            seen.append(args)
            return 0, ""

        selection = {"goTests": [["go", "test", "./internal/api"]], "goBuilds": []}
        with (
            mock.patch.dict(os.environ, {"PREPUSH_TIMEOUT_SECONDS": "5"}),
            mock.patch.object(prepush, "resolve_base", return_value="HEAD"),
            mock.patch.object(prepush, "changed_files", return_value=["internal/api/backup_usage_test.go"]),
            mock.patch.object(prepush, "diff_check", return_value=(0, "")),
            mock.patch.object(prepush, "gofmt_check", return_value=(0, "")),
            mock.patch.object(prepush, "shell_syntax_check", return_value=(0, "")),
            mock.patch.object(prepush, "git_output", return_value=b"1" * 40 + b"\n"),
            mock.patch.object(prepush, "run", side_effect=command),
            mock.patch.object(prepush, "write_receipt", side_effect=AssertionError("shadow must never issue a receipt")),
            mock.patch("sys.stderr", new=io.StringIO()),
        ):
            code = prepush._run_gate(shadow_select=lambda _: selection, shadow_result=results.append)
        self.assertEqual(code, 0)
        self.assertEqual([cmd for cmd in seen if cmd[:2] == ["go", "test"]], selection["goTests"])
        self.assertTrue(any(cmd[:3] == ["go", "run", "./cmd/fugue-openapi-gen"] for cmd in seen))
        self.assertIn(["go", "vet", "./internal/api"], seen)
        self.assertFalse(any(cmd[:2] == ["go", "build"] for cmd in seen))
        self.assertEqual(results[0]["checks"]["compile-all"]["status"], "skipped")
        self.assertNotIn("kind", results[0])

    def test_build_first_orders_only_shadow_execution_and_keeps_affected_tests(self):
        self.assert_ordered_shadow("shadow_build_first", ["build", "test"])

    def test_tests_first_orders_only_shadow_execution_and_keeps_builds(self):
        self.assert_ordered_shadow("shadow_test_first", ["test", "build"])

    def test_compile_exports_first_keeps_the_runtime_build_and_tests(self):
        self.assert_ordered_shadow("shadow_exports_first", ["runtime-export-compile", "run-verification", "run-verification"])

    def test_test_archive_cache_seed_keeps_the_runtime_build_and_tests(self):
        self.assert_ordered_shadow("shadow_test_exports_first", ["test-export-compile", "run-verification", "run-verification"])
        self.assertEqual(
            prepush.test_archive_command(
                ["go", "build", "-o", os.devnull, "./cmd/app"],
                [["go", "test", "./internal/app", "-run", "^TestAPI$"],
                 ["go", "test", "-count=1", "./internal/app", "./internal/contract"]],
            ),
            ["go", "list", "-export", "-test", "./cmd/app", "./internal/app", "./internal/contract"],
        )

    def test_graph_owner_is_compiled_before_dependent_code_and_tests(self):
        self.assert_ordered_shadow("shadow_owner_first", ["owner-compile", "run-verification", "run-verification"])

    def test_primary_batch_seeds_build_while_contract_tests_finish(self):
        results = []
        primary = ["go", "test", "./internal/backupworker"]
        contract = ["go", "test", "-count=1", "./internal/releasesourceaudit"]
        build = ["go", "build", "-o", os.devnull, "./internal/backupworker"]
        selection = {"scope": "dependency-closure", "goTests": [primary, contract], "goBuilds": [build]}
        primary_may_finish = Event()
        build_started = Event()

        def command(args, _timeout):
            if args == primary:
                self.assertTrue(primary_may_finish.wait(timeout=2), "contract must start during primary batch")
            if args == contract:
                self.assertFalse(build_started.is_set(), "build started before primary batch finished")
                primary_may_finish.set()
                self.assertTrue(build_started.wait(timeout=2), "build waited for the contract batch")
            if args == build:
                self.assertTrue(primary_may_finish.is_set(), "build started before the primary batch could finish")
                build_started.set()
            return 0, ""

        with self.assertRaisesRegex(ValueError, "non-authorizing shadow"):
            prepush._run_gate(shadow_primary_tests_first=True)
        with (
            mock.patch.dict(os.environ, {"PREPUSH_TIMEOUT_SECONDS": "5"}),
            mock.patch.object(prepush, "resolve_base", return_value="HEAD"),
            mock.patch.object(prepush, "changed_files", return_value=["internal/backupworker/execute.go"]),
            mock.patch.object(prepush, "diff_check", return_value=(0, "")),
            mock.patch.object(prepush, "gofmt_check", return_value=(0, "")),
            mock.patch.object(prepush, "shell_syntax_check", return_value=(0, "")),
            mock.patch.object(prepush, "git_output", return_value=b"1" * 40 + b"\n"),
            mock.patch.object(prepush, "run", side_effect=command),
            mock.patch.object(prepush, "write_receipt", side_effect=AssertionError("shadow must never issue a receipt")),
        ):
            code = prepush._run_gate(shadow_select=lambda _: selection, shadow_result=results.append,
                                     shadow_primary_tests_first=True)

        self.assertEqual(code, 0)
        self.assertEqual(results[0]["checks"]["compile-all"]["status"], "pass")
        self.assertEqual([row["command"] for row in results[0]["goTestTimings"]], [primary, contract])

    def assert_ordered_shadow(self, option, expected_order):
        results = []
        seen = []
        compile_command = ["go", "build", "./internal/backupusage"]
        test_command = ["go", "test", "./internal/backupusage"]
        vet_command = ["go", "vet", "./internal/backupusage"]
        vet_started = Event()
        openapi_started = Event()
        owner_compiled = Event()
        owner_compile = ["go", "build", "-o", os.devnull, "./internal/backupusage"]
        export_compile = ["go", "list", "-export", "./internal/backupusage"]
        cache_commands = {tuple(owner_compile): "owner-compile", tuple(export_compile): "runtime-export-compile"}
        cache_commands[("go", "list", "-export", "-test", "./internal/backupusage")] = "test-export-compile"

        def command(args, _timeout):
            if args == vet_command:
                vet_started.set()
            if args[:3] == ["go", "run", "./cmd/fugue-openapi-gen"]:
                openapi_started.set()
            if args == test_command and option == "shadow_test_first":
                self.assertTrue(vet_started.wait(timeout=2), "vet should start before affected tests finish")
                self.assertTrue(openapi_started.wait(timeout=2), "OpenAPI should start before affected tests finish")
            if args == compile_command and option == "shadow_build_first":
                self.assertFalse(openapi_started.is_set(), "build-first keeps OpenAPI after the build")
            if tuple(args) in cache_commands:
                self.assertTrue(openapi_started.wait(timeout=2), "OpenAPI can run during runtime archive compilation")
                seen.append(cache_commands[tuple(args)])
                owner_compiled.set()
            if args in (compile_command, test_command):
                if option in ("shadow_owner_first", "shadow_exports_first", "shadow_test_exports_first"):
                    self.assertTrue(owner_compiled.is_set())
                    seen.append("run-verification")
                else:
                    seen.append(args[1])
            return 0, ""

        with self.assertRaisesRegex(ValueError, "non-authorizing shadow"):
            prepush._run_gate(**{option: True})
        selection = {"scope": "dependency-closure", "goRuntimeOwner": "./internal/backupusage",
                     "goTests": [test_command], "goBuilds": [compile_command]}
        with (
            mock.patch.dict(os.environ, {"PREPUSH_TIMEOUT_SECONDS": "5"}),
            mock.patch.object(prepush, "resolve_base", return_value="HEAD"),
            mock.patch.object(prepush, "changed_files", return_value=["internal/backupusage/inventory.go"]),
            mock.patch.object(prepush, "diff_check", return_value=(0, "")),
            mock.patch.object(prepush, "gofmt_check", return_value=(0, "")),
            mock.patch.object(prepush, "shell_syntax_check", return_value=(0, "")),
            mock.patch.object(prepush, "git_output", return_value=b"1" * 40 + b"\n"),
            mock.patch.object(prepush, "run", side_effect=command),
            mock.patch.object(prepush, "write_receipt", side_effect=AssertionError("shadow must never issue a receipt")),
        ):
            code = prepush._run_gate(shadow_select=lambda _: selection, shadow_result=results.append,
                                     **{option: True})
        self.assertEqual(code, 0)
        self.assertEqual(seen, expected_order)
        self.assertTrue(vet_started.is_set())
        self.assertTrue(openapi_started.is_set())
        self.assertEqual(results[0]["checks"]["affected-vet"]["status"], "pass")
        self.assertEqual(results[0]["selection"], selection)
        timing, = results[0]["goTestTimings"]
        self.assertEqual(timing["command"], test_command)
        self.assertEqual(timing["status"], "pass")

    def test_nearest_rank_and_failure_are_not_censored(self):
        candidate = {"status": "pass", "elapsedMs": 12_000}
        legacy = {"status": "pass", "elapsedMs": 30_000}
        pairs = [{"candidate": candidate, "legacy": legacy}] * 19
        selection = {"scope": "test-only", "omittedLegacyPackagesBeforeFallback": []}
        oracle = {"status": "pass"}
        self.assertFalse(prepush_replay.summarize(pairs, selection, oracle)["warmReplayCriteriaMet"])
        self.assertFalse(prepush_replay.summarize(pairs + [pairs[0]], selection, None)["warmReplayCriteriaMet"])
        report = prepush_replay.summarize(pairs + [pairs[0]], selection, oracle)
        self.assertTrue(report["warmReplayCriteriaMet"])
        self.assertEqual(report["activationReadiness"], "not-evaluated")
        failed = {"status": "fail", "elapsedMs": 55_000}
        report = prepush_replay.summarize(pairs + [{"candidate": failed, "legacy": legacy}], selection, oracle)
        self.assertEqual(report["candidateP95Ms"], 12_000)
        self.assertEqual(report["candidateFailedSamples"], 1)
        self.assertFalse(report["warmReplayCriteriaMet"])

    def test_full_oracle_collects_failure_packages_and_timeout(self):
        with mock.patch.object(prepush, "run", return_value=(
            124, '\n'.join([
                "unstructured output",
                '{"Package":"sample/contract","Action":"run","Test":"TestProjection"}',
                '{"Package":"sample/contract","Action":"fail","Test":"TestProjection"}',
                '{"Package":"sample/contract","Action":"fail"}',
            ]),
        )):
            result = prepush_replay.go_oracle(3)
        self.assertEqual(result, {
            "status": "fail", "failedPackages": ["sample/contract"],
            "failedTests": [{"package": "sample/contract", "test": "TestProjection"}],
            "failedTestCount": 1,
            "packagesWithExecutedTests": 1, "timedOut": True,
        })

    def test_incremental_readiness_rejects_target_disagreement_even_within_budget(self):
        passed = {"status": "pass", "elapsedMs": 12_000}
        pairs = [{"candidate": passed, "legacy": passed}] * 20
        selection = {"scope": "test-only", "omittedLegacyPackagesBeforeFallback": []}
        oracle = {"status": "pass"}
        for disposition, expected in (
            ("same-selection-across-requested-profiles", True),
            ("full-verification-required", False),
        ):
            with self.subTest(disposition=disposition):
                summary = prepush_replay.summarize_incremental(pairs, selection, oracle, {
                    "disposition": disposition,
                })
                self.assertEqual(summary["incrementalReplayCriteriaMet"], expected)
                self.assertEqual(summary["candidateP95Ms"], 12_000)
                self.assertEqual(summary["activationReadiness"], "not-evaluated")

    def test_incremental_replay_isolates_both_caches_and_restores_fixture(self):
        selection = {
            "scope": "test-only", "paths": ["suite_test.go"], "goTests": [],
            "goBuilds": [], "omittedLegacyPackagesBeforeFallback": [],
        }
        target_comparison = {
            "gate": "report-only", "disposition": "same-selection-across-requested-profiles",
            "native": {"selection": selection},
        }
        with tempfile.TemporaryDirectory() as location:
            path = Path(location) / "suite_test.go"
            path.write_text("package demo\n", encoding="ascii")
            original = path.read_bytes()
            seen = {"legacy": [], "candidate": []}

            def sample(name):
                seen[name].append((os.environ["GOCACHE"], path.read_bytes()))
                return {"status": "pass", "elapsedMs": 12, "selection": dict(selection)}

            with (
                mock.patch.object(prepush, "ROOT", path.parent),
                mock.patch.object(prepush, "git_output", return_value=b"head\n"),
                mock.patch.object(prepush_replay.prepush_shadow, "git_paths", return_value=[]),
                mock.patch.object(prepush_replay.prepush_shadow, "snapshot", side_effect=lambda _base: path.read_text()),
                mock.patch.object(prepush_replay.prepush_shadow, "compare_targets", return_value=target_comparison) as compare,
                mock.patch.dict(prepush_replay.prepush_shadow_fixture.CASES, {"sample": (("suite_test.go", "", ""),)}),
                mock.patch.object(prepush_replay.prepush_shadow_fixture, "prepare",
                                  side_effect=lambda _case: path.write_bytes(original + b"const identifier = \"fugue_shadow_sample_001\"\n")),
                mock.patch.object(prepush_replay.subprocess, "check_output", return_value="{}"),
                mock.patch.object(prepush, "run", return_value=(0, "")),
                mock.patch.object(prepush_replay, "legacy_sample", side_effect=lambda: sample("legacy")),
                mock.patch.object(prepush_replay, "candidate_sample", side_effect=lambda: sample("candidate")),
                mock.patch.object(prepush_replay, "go_oracle", return_value={"status": "pass"}),
            ):
                report = prepush_replay.replay_incremental("sample", "HEAD", 2, 60)
            self.assertEqual(path.read_bytes(), original)
            legacy_cache, candidate_cache = [values[0][0] for values in seen.values()]
            self.assertNotEqual(legacy_cache, candidate_cache)
            self.assertEqual([data for _, data in seen["legacy"]], [data for _, data in seen["candidate"]])
            self.assertNotEqual(seen["legacy"][0][1], seen["legacy"][1][1])
            self.assertNotEqual(report["samples"][0]["sourceSnapshot"], report["samples"][1]["sourceSnapshot"])
            self.assertFalse(report["productionAuthorization"])
            compare.assert_called_once_with("HEAD", ("linux/amd64", "linux/arm64"))
            self.assertEqual(report["targetComparison"], target_comparison)


if __name__ == "__main__":
    unittest.main()
