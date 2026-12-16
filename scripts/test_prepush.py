import json
import io
import os
from pathlib import Path
import sys
import subprocess
import tempfile
import threading
import time
import unittest
from unittest import mock

from scripts import prepush

EXPECTED_FULL_BUILD = ["go", "build", "-p", "4", "-ldflags=-w", "./..."]


class DeploymentCompilationTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / "fixture"
        self.root.mkdir()
        self.git("init", "-q")
        self.git("config", "user.name", "Test")
        self.git("config", "user.email", "test@example.test")
        self.git("config", "commit.gpgsign", "false")
        (self.root / "scripts").mkdir()
        (self.root / "scripts/prepush.py").write_bytes(Path(prepush.__file__).read_bytes())
        self.intent = self.root / "deploy/releases/api/intent.json"
        self.intent.parent.mkdir(parents=True)
        self.intent.write_text("{}")
        self.old = self.root / "old.go"
        self.old.write_text("package example")
        self.commit()
        self.old.unlink()
        self.commit()
        self.base = self.git("rev-parse", "HEAD")
        self.enterContext(mock.patch.dict(os.environ, {"GITHUB_REF_TYPE": "branch"}))
        self.source = prepush.ROOT
        self.enterContext(mock.patch.object(prepush, "ROOT", self.root))

    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.root, text=True).strip()

    def commit(self):
        self.git("add", ".")
        self.git("commit", "-q", "-m", "fixture")

    def preparation(self):
        command = self.root.parent / "go"
        command.write_text('#!/bin/sh\necho "$*" >> "$BUILDS"\n')
        command.chmod(0o755)
        record = self.root.parent / "commands"
        record.write_text("")
        selection = self.root.parent / "output"
        selection.write_text("")
        env = dict(os.environ, PYTHONPATH=str(self.source), GITHUB_EVENT_NAME="pull_request", GITHUB_OUTPUT=str(selection),
                   BASE_SHA=self.base, PATH=str(command.parent) + os.pathsep + os.environ["PATH"],
                   BUILDS=str(record))
        subprocess.run(["bash", str(self.source / "scripts/production_synthetic_ci_build.sh")],
                       check=True, cwd=self.root, env=env, capture_output=True)
        return record.read_text().splitlines(), selection.read_text().splitlines()

    def test_hosted_preparation_and_prepush_use_the_same_conservative_scope(self):
        self.intent.write_text('{"generation":2}')
        self.commit()
        self.assertTrue(prepush.declaration_only(self.base))
        release_only = ["test ./cmd/fugue-declarative-release ./internal/declarativerelease ./internal/releasesourceaudit -run ^$"]
        full = (["mod download", "test ./... -run ^$"], [])
        self.assertEqual(self.preparation(), (release_only, ["declaration_only=true"]))
        self.assertFalse(prepush.declaration_only("HEAD~2"), "deletions cannot be omitted")
        with mock.patch.dict(os.environ, {"GITHUB_REF_TYPE": "tag"}):
            self.assertEqual(self.preparation(), full)
        self.old.write_text("package example")
        self.assertFalse(prepush.declaration_only(self.base), "uncommitted file")
        self.commit()
        self.assertEqual(self.preparation(), full)

    def test_embeds_symlinks_unknown_and_empty_changes_fall_back(self):
        self.assertFalse(prepush.declaration_only(self.base))
        self.assertFalse(prepush.deployment_data("deploy/other.json"))
        self.intent.unlink()
        self.intent.symlink_to(self.root / "scripts/prepush.py")
        self.commit()
        self.assertFalse(prepush.declaration_only(self.base))
        self.intent.unlink()
        self.intent.write_text('{}')
        (self.intent.parent / 'reader_windows.go').write_text('package example')
        self.commit()
        self.intent.write_text('{"data":true}')
        self.commit()
        self.assertFalse(prepush.declaration_only('HEAD^'))

    def test_planner_and_compiler_must_agree_before_building(self):
        self.intent.write_text('{"generation":2}')
        self.commit()
        with mock.patch.dict(os.environ, {"PLANNED_DECLARATION_ONLY": "false"}):
            with self.assertRaises(subprocess.CalledProcessError) as result:
                self.preparation()
            self.assertIn(b"Planned declaration_only=false, checkout declaration_only=true", result.exception.stderr)
            self.assertEqual((self.root.parent / "commands").read_text(), "")
        with mock.patch.dict(os.environ, {"PLANNED_DECLARATION_ONLY": "true"}):
            self.assertEqual(self.preparation()[1], ["declaration_only=true"])
            self.old.write_text("package changed")
            with self.assertRaises(subprocess.CalledProcessError) as result:
                self.preparation()
            self.assertIn(b"Planned declaration_only=true, checkout declaration_only=false", result.exception.stderr)
            self.assertEqual((self.root.parent / "commands").read_text(), "")


class CommandTimeoutTest(unittest.TestCase):
    @unittest.skipUnless(os.name == "posix", "process-group cleanup requires POSIX")
    def test_timeout_stops_compiler_like_subprocesses(self):
        with tempfile.TemporaryDirectory() as tmp:
            started = Path(tmp) / "child-started"
            lingering = Path(tmp) / "child-finished"
            child = (
                "from pathlib import Path; import sys, time; "
                "Path(sys.argv[1]).touch(); time.sleep(1.5); Path(sys.argv[2]).touch()"
            )
            parent = (
                "import subprocess, sys, time; "
                "subprocess.Popen([sys.executable, '-c', *sys.argv[1:]]); "
                "print('command started', flush=True); time.sleep(5)"
            )
            status, output = prepush.run([sys.executable, "-c", parent, child, str(started), str(lingering)], 1)
            self.assertEqual(status, 124)
            self.assertIn("command started", output)
            self.assertIn("command exceeded 1.0s", output)
            self.assertTrue(started.exists())
            time.sleep(1.0)
            self.assertFalse(lingering.exists())


class LocalPVGenerationTest(unittest.TestCase):
    renderer = f"{prepush.LOCALPV_HOST_DIR}/localpv_unit.py"
    library = f"{prepush.LOCALPV_HOST_DIR}/localpv_unit.go"

    def test_changed_boot_implementation_requires_new_updater_generation(self):
        for version, expected in [("v7", 1), ("v6", 1), ("v8", 0)]:
            with self.subTest(version=version), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                (root / self.renderer).parent.mkdir(parents=True)
                (root / "internal/model").mkdir(parents=True)
                (root / self.renderer).write_text("new implementation")
                (root / "internal/model/model.go").write_text(f'const NodeUpdaterCurrentVersion = "{version}"')
                def previous(command, timeout):
                    if command[-1].endswith("model.go"):
                        return 0, 'const NodeUpdaterCurrentVersion = "v7"'
                    return 0, "old implementation"
                with mock.patch.object(prepush, "ROOT", root), mock.patch.object(prepush, "run", side_effect=previous):
                    status, _ = prepush.localpv_updater_generation_check("base", [self.renderer], 5)
                self.assertEqual(status, expected)

    def test_unchanged_implementation_does_not_require_a_bump(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / self.renderer).parent.mkdir(parents=True)
            (root / self.renderer).write_text("same implementation")
            with mock.patch.object(prepush, "ROOT", root), mock.patch.object(prepush, "run", return_value=(0, "same implementation")):
                self.assertEqual(prepush.localpv_updater_generation_check("base", [self.renderer], 5), (0, ""))

    def test_relocation_only_allows_equivalent_sources(self):
        def previous(command, _timeout):
            before = {"base:internal/api/localpv_unit.py": "same renderer\n", "base:internal/api/localpv_unit.go": "package api\n\nfunc localPVUnitShellLibrary() string {\n\treturn `same`\n}\n", "base:internal/model/model.go": 'const NodeUpdaterCurrentVersion = "v7"'}
            return (0, before[command[-1]]) if command[-1] in before else (128, "")

        equivalent_library = (
            "package host\n\n"
            "// BootUnitShellLibrary renders the LocalPV functions bundled by the node updater.\n"
            "func BootUnitShellLibrary() string {\n\treturn `same`\n}\n"
        )
        for renderer, library, expected in [("same renderer\n", equivalent_library, 0), ("different renderer\n", equivalent_library, 1), ("same renderer\n", equivalent_library.replace("return `same`", "return `different`"), 1)]:
            with self.subTest(expected=expected, renderer=renderer, library=library), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                (root / self.renderer).parent.mkdir(parents=True)
                (root / self.renderer).write_text(renderer)
                (root / self.library).write_text(library)
                (root / "internal/model").mkdir(parents=True)
                (root / "internal/model/model.go").write_text('const NodeUpdaterCurrentVersion = "v7"')
                with mock.patch.object(prepush, "ROOT", root), mock.patch.object(prepush, "run", side_effect=previous):
                    status, _ = prepush.localpv_updater_generation_check("base", [self.renderer, self.library], 5)
                self.assertEqual(status, expected)


class CanonicalReceiptTest(unittest.TestCase):
    def test_localpv_host_contract_runs_uncached_for_external_inputs(self):
        for path in prepush.LOCALPV_HOST_CONTRACT_INPUTS:
            with self.subTest(path=path):
                commands = []

                def fake_run(command, _timeout):
                    commands.append(command)
                    return 0, ""

                with mock.patch.object(prepush, "localpv_updater_generation_check", return_value=(0, "")):
                    status, receipt = self.run_main_with_fake(fake_run, paths=[path])
                self.assertEqual(status, 0)
                self.assertEqual(receipt["checks"]["localpv-host-contract"]["status"], "pass")
                self.assertIn(["go", "test", "-count=1", "./internal/localpvsafety/hostcontract"], commands)

    def test_localpv_renderer_runs_uncached_for_external_inputs(self):
        for path in prepush.LOCALPV_RENDERER_TEST_INPUTS:
            with self.subTest(path=path):
                commands = []

                def fake_run(command, _timeout):
                    commands.append(command)
                    return 0, ""

                with mock.patch.object(prepush, "localpv_updater_generation_check", return_value=(0, "")):
                    status, receipt = self.run_main_with_fake(fake_run, paths=[path])
                self.assertEqual(status, 0)
                self.assertEqual(receipt["checks"]["localpv-host-renderer"]["status"], "pass")
                self.assertIn(["go", "test", "-count=1", "./internal/localpvsafety/host"], commands)

    def test_history_capability_gate_and_import_dependencies_are_checked(self):
        for dependency in ('internal/inputhistory/capabilities.json', 'internal/inputhistory/capabilities.go', 'scripts/compiler_input_history_compatibility.py', 'scripts/test_compiler_input_history_compatibility.py', 'scripts/compiler_input_storage.py', 'deploy/releases/components.json'):
            with self.subTest(dependency=dependency):
                status, receipt = self.run_main_with_fake(lambda *args: (0, ''), paths=[dependency])
                self.assertEqual(status, 0)
                self.assertEqual(receipt['checks']['input-history-compatibility-tests']['status'], 'pass')
        workflow = (Path(__file__).resolve().parent.parent / '.github/workflows/ci.yml').read_text()
        for line in workflow.splitlines():
            if 'scripts/compiler_input_storage.py' in line:
                self.assertIn('scripts/compiler_input_history_compatibility.py', line)
    def test_retired_input_coordinators_are_not_in_production_workflow(self):
        root = Path(__file__).resolve().parent.parent
        workflow = (root / ".github/workflows/ci.yml").read_text()
        for name in ("readonly", "copy", "hot_index", "stage1", "task_prepare", "publication_prepare", "consumer_prepare"):
            with self.subTest(name=name):
                self.assertNotIn("-m scripts.compiler_input_" + name, workflow)
                self.assertFalse((root / ("scripts/compiler_input_" + name + ".py")).exists())
        self.assertIn("-m scripts.compiler_input_storage --operation", workflow)
        self.assertNotIn("-m scripts.compiler_input_archive --operation", workflow)
        self.assertNotIn("requirements-input-readonly", workflow)
        self.assertNotIn("INPUT_READONLY_PYTHON", workflow)

    def test_nested_modules_use_their_own_go_gate(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            (root/"tools/isolated").mkdir(parents=True)
            (root/"tools/isolated/go.mod").write_text("module isolated\n")
            with mock.patch.object(prepush,"ROOT",root):
                files=["internal/sample/main.go","tools/isolated/main.go"]
                self.assertEqual(prepush.affected_packages(files),["./internal/sample"])
                self.assertEqual(prepush.affected_test_commands("base",files),[["go","test","./internal/sample"]])

    def test_ci_always_runs_the_single_repository_prepush_entrypoint(self) -> None:
        source = (Path(__file__).resolve().parent.parent / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        self.assertEqual(source.count("run: make prepush"), 1)
        self.assertEqual(source.count('PREPUSH_TIMEOUT_SECONDS: "360"'), 1)
        self.assertEqual(source.count('PREPUSH_MAX_ELAPSED_SECONDS: "360"'), 1)
        self.assertEqual(prepush.MAX_CONFIGURED_TIMEOUT_SECONDS, 360.0)
        self.assertEqual(prepush.MAX_CONFIGURED_ELAPSED_SECONDS, 360.0)
        self.assertNotIn("Classify release-related", source)
        self.assertNotIn("grep -Eq", source)

    def run_main_with_fake(self, fake_run, paths=None):
        receipts = []

        def capture_receipt(receipt):
            receipts.append(receipt)
            return b""

        with (
            mock.patch.dict(os.environ, {"PREPUSH_TIMEOUT_SECONDS": "5"}),
            # Scheduling tests use a synthetic diff and a real 5s deadline.
            # The script dependency graph has its own temporary-tree tests.
            mock.patch.object(prepush.script_tests, "affected", return_value=[]),
            mock.patch.object(prepush, "resolve_base", return_value="HEAD"),
            mock.patch.object(prepush, "changed_files", return_value=paths or ["cmd/fugue-api/main.go"]),
            mock.patch.object(prepush, "diff_check", return_value=(0, "")),
            mock.patch.object(prepush, "gofmt_check", return_value=(0, "")),
            mock.patch.object(prepush, "shell_syntax_check", return_value=(0, "")),
            mock.patch.object(prepush, "git_output", return_value=b"1" * 40 + b"\n"),
            mock.patch.object(prepush, "run", side_effect=fake_run),
            mock.patch.object(prepush, "write_receipt", side_effect=capture_receipt),
            mock.patch("sys.stderr", new=io.StringIO()),
        ):
            result = prepush.main()
        self.assertEqual(len(receipts), 1)
        return result, receipts[0]

    def test_cold_compile_and_non_go_tests_overlap(self) -> None:
        barrier = threading.Barrier(2)
        intervals = {}

        def fake_run(command, _timeout):
            key = None
            if command == EXPECTED_FULL_BUILD:
                key = "compile-all"
            elif "scripts.test_prepush" in command:
                self.assertIn("scripts.test_prepush_shadow", command)
                key = "prepush-selection-tests"
            if key is None:
                return 0, ""
            started = time.monotonic()
            barrier.wait(timeout=2)
            ended = time.monotonic()
            intervals[key] = (started, ended)
            return 0, ""

        result, receipt = self.run_main_with_fake(fake_run, paths=["scripts/prepush.py"])
        self.assertEqual(result, 0)
        self.assertLess(intervals["compile-all"][0], intervals["prepush-selection-tests"][1])
        self.assertLess(intervals["prepush-selection-tests"][0], intervals["compile-all"][1])
        self.assertEqual(receipt["checks"]["compile-all"]["status"], "pass")
        self.assertEqual(receipt["checks"]["prepush-selection-tests"]["status"], "pass")

    def test_declarative_compile_then_vet_warm_full_tests_without_cpu_contention(self) -> None:
        order = []

        def fake_run(command, _timeout):
            if command == EXPECTED_FULL_BUILD:
                order.append("compile")
                return 0, ""
            if command[:2] == ["go", "vet"]:
                order.append("vet")
                return 0, ""
            if command == ["go", "test", "./internal/declarativerelease", "./cmd/fugue-declarative-release", "./internal/releasesourceaudit"]:
                order.append("test")
            return 0, ""

        result, receipt = self.run_main_with_fake(fake_run, paths=["cmd/fugue-declarative-release/edge_group_transition.go"])
        self.assertEqual(result, 0)
        self.assertLess(order.index("compile"), order.index("vet"))
        self.assertLess(order.index("vet"), order.index("test"))
        self.assertEqual(receipt["checks"]["affected-vet"]["status"], "pass")
        self.assertEqual(receipt["checks"]["declarative-release-tests"]["status"], "pass")

    def test_data_only_declarative_change_warms_compile_before_focused_contracts(self) -> None:
        order = []

        def fake_run(command, _timeout):
            if command == EXPECTED_FULL_BUILD:
                order.append("compile")
            elif command == ["go", "test", "./internal/declarativerelease", "-run", prepush.DECLARATIVE_DATA_TEST_PATTERN]:
                order.append("test")
            return 0, ""

        result, receipt = self.run_main_with_fake(fake_run, paths=["deploy/releases/edge-worker-de/intent.json"])
        self.assertEqual(result, 0)
        self.assertLess(order.index("compile"), order.index("test"))
        self.assertEqual(receipt["checks"]["declarative-release-tests"]["status"], "pass")

    def test_workflow_changes_always_run_declarative_safety_tests(self) -> None:
        suite = ["go", "test", "./internal/declarativerelease", "./cmd/fugue-declarative-release", "./internal/releasesourceaudit"]

        def broken_policy(command, _timeout):
            if command == suite:
                return 1, "workflow contract is invalid"
            return 0, ""

        for path in (".github/workflows/daily-audit.yml", ".github/workflows/build-cli.yml", ".github/workflows/extra-workflow.yml"):
            with self.subTest(path=path):
                status, receipt = self.run_main_with_fake(broken_policy, paths=[path])
                self.assertNotEqual(0, status)
                self.assertEqual("fail", receipt["checks"]["declarative-release-tests"]["status"])

    def test_prepush_implementation_change_does_not_run_declarative_engine_suite(self) -> None:
        commands = []

        def fake_run(command, _timeout):
            commands.append(command)
            return 0, ""

        result, receipt = self.run_main_with_fake(fake_run, paths=["scripts/prepush.py", "scripts/test_prepush.py"])
        self.assertEqual(result, 0)
        self.assertNotIn("declarative-release-tests", receipt["checks"])
        self.assertNotIn(["go", "test", "./internal/declarativerelease", "./cmd/fugue-declarative-release", "./internal/releasesourceaudit"], commands)

    def test_compile_and_affected_tests_overlap(self) -> None:
        barrier = threading.Barrier(2)
        intervals = {}

        def fake_run(command, _timeout):
            key = None
            if command == EXPECTED_FULL_BUILD:
                key = "compile-all"
            elif command[:2] == ["go", "test"]:
                key = "affected-tests"
            if key is None:
                return 0, ""
            started = time.monotonic()
            barrier.wait(timeout=2)
            ended = time.monotonic()
            intervals[key] = (started, ended)
            return 0, ""

        result, receipt = self.run_main_with_fake(fake_run)
        self.assertEqual(result, 0)
        self.assertLess(intervals["compile-all"][0], intervals["affected-tests"][1])
        self.assertLess(intervals["affected-tests"][0], intervals["compile-all"][1])
        self.assertEqual(receipt["checks"]["compile-all"]["status"], "pass")
        self.assertEqual(receipt["checks"]["affected-tests"]["status"], "pass")

    def test_large_api_tests_warm_cache_before_compile(self) -> None:
        test_finished = threading.Event()
        compile_observed = []

        def fake_run(command, _timeout):
            if command == ["go", "test", "./internal/api", "-run", "^$"]:
                test_finished.set()
                return 0, ""
            if command == EXPECTED_FULL_BUILD:
                compile_observed.append(test_finished.is_set())
            return 0, ""

        result, receipt = self.run_main_with_fake(fake_run, paths=["internal/api/routes_gen.go"])
        self.assertEqual(result, 0)
        self.assertEqual(compile_observed, [True])
        self.assertEqual(receipt["checks"]["affected-tests"]["status"], "pass")
        self.assertEqual(receipt["checks"]["compile-all"]["status"], "pass")

    def test_api_compile_warmup_does_not_serialize_full_test_execution(self):
        warmed = threading.Event()
        compiling = threading.Event()
        testing = threading.Event()
        full_runs = []

        def fake_run(command, _timeout):
            if command == ["go", "test", "./internal/api", "-run", "^$"]:
                warmed.set()
            elif command == ["go", "test", "./internal/api"]:
                full_runs.append(command)
                testing.set()
                self.assertTrue(compiling.wait(timeout=0.2), "full API tests serialized ahead of compile/vet budget")
            elif command == EXPECTED_FULL_BUILD:
                self.assertTrue(warmed.is_set(), "cold API compilation contends with whole-module compilation")
                compiling.set()
                self.assertTrue(testing.wait(timeout=0.2))
            return 0, ""

        result, receipt = self.run_main_with_fake(fake_run, paths=["internal/api/observer.go"])
        self.assertEqual(result, 0)
        self.assertEqual(len(full_runs), 1, "compile-only warming cannot replace actual API tests")
        self.assertEqual(receipt["checks"]["affected-tests"]["status"], "pass")

    def test_offline_preview_changes_run_both_python_consumers_in_go_slots(self):
        worker = threading.local()

        class GoSlot:
            def __enter__(self):
                worker.compiling = True

            def __exit__(self, *_):
                worker.compiling = False

        def fake_run(command, _timeout):
            if "scripts.test_configure_edge_offline" in command or "scripts.test_dns_availability_recovery" in command:
                self.assertTrue(getattr(worker, "compiling", False), "preview builds must hold a Go slot")
            return 0, ""

        with mock.patch.object(prepush.threading, "BoundedSemaphore", return_value=GoSlot()):
            result, receipt = self.run_main_with_fake(fake_run, paths=["cmd/fugue-offline-preview/main.go"])
        self.assertEqual(result, 0)
        self.assertEqual(receipt["checks"]["edge-offline-configuration-tests"]["status"], "pass")
        self.assertEqual(receipt["checks"]["dynamic-quality-configuration-tests"]["status"], "pass")

    def test_other_go_tasks_start_only_after_compile_success(self) -> None:
        compile_finished = threading.Event()
        dependent_observations = []

        def fake_run(command, _timeout):
            if command == EXPECTED_FULL_BUILD:
                time.sleep(0.01)
                compile_finished.set()
                return 0, ""
            if command and command[0] == "go" and command[:2] != ["go", "test"]:
                dependent_observations.append(compile_finished.is_set())
            return 0, ""

        result, receipt = self.run_main_with_fake(fake_run)
        self.assertEqual(result, 0)
        self.assertEqual(len(dependent_observations), 2)
        self.assertTrue(all(dependent_observations))
        for name in ("affected-vet", "openapi-generated"):
            self.assertEqual(receipt["checks"][name]["status"], "pass")

    def test_api_warmup_does_not_serialize_unrelated_affected_packages(self):
        api_finished = threading.Event()
        barrier = threading.Barrier(2)
        executed = []

        def fake_run(command, _timeout):
            executed.append(command)
            if command == ["go", "test", "./internal/api", "-run", "^$"]:
                api_finished.set()
            elif command in (EXPECTED_FULL_BUILD, ["go", "test", "./internal/model"]):
                self.assertTrue(api_finished.is_set())
                barrier.wait(timeout=2)
            return 0, ""

        result, receipt = self.run_main_with_fake(fake_run, paths=["internal/api/ssh_ack.go", "internal/model/ssh_ack.go"])
        self.assertEqual(result, 0)
        self.assertEqual(executed.count(["go", "test", "./internal/api"]), 1)
        self.assertEqual(executed.count(["go", "test", "./internal/api", "-run", "^$"]), 1)
        self.assertEqual(executed.count(["go", "test", "./internal/model"]), 1)
        self.assertEqual(receipt["checks"]["affected-tests"]["status"], "pass")

    def test_api_warm_failure_is_not_overwritten_by_later_success(self):
        def fake_run(command, _timeout):
            if command == ["go", "test", "./internal/api", "-run", "^$"]:
                return 1, "synthetic API failure"
            return 0, ""

        result, receipt = self.run_main_with_fake(fake_run, paths=["internal/api/ssh_ack.go", "internal/model/ssh_ack.go"])
        self.assertEqual(result, 1)
        self.assertEqual(receipt["checks"]["affected-tests"]["status"], "fail")

    def test_helm_checks_start_only_after_compile_success(self) -> None:
        compile_finished = threading.Event()
        helm_observations = []

        def fake_run(command, _timeout):
            if command == EXPECTED_FULL_BUILD:
                time.sleep(0.01)
                compile_finished.set()
                return 0, ""
            if command[0] == "helm":
                helm_observations.append(compile_finished.is_set())
            return 0, ""

        result, receipt = self.run_main_with_fake(fake_run, paths=["deploy/helm/fugue/values.yaml"])
        self.assertEqual(result, 0)
        self.assertEqual(helm_observations, [True, True, True])
        self.assertEqual(receipt["checks"]["helm-lint-render"]["status"], "pass")

    def test_compile_failure_does_not_start_helm_checks(self) -> None:
        helm_commands = []

        def fake_run(command, _timeout):
            if command == EXPECTED_FULL_BUILD:
                return 9, "compile failed"
            if command[0] == "helm":
                helm_commands.append(command)
            return 0, ""

        result, receipt = self.run_main_with_fake(fake_run, paths=["deploy/helm/fugue/values.yaml"])
        self.assertEqual(result, 1)
        self.assertEqual(helm_commands, [])
        self.assertEqual(receipt["checks"]["helm-lint-render"], {"durationMs": 0, "status": "skipped"})

    def test_compile_failure_does_not_start_go_dependent_tasks(self) -> None:
        dependent_commands = []

        def fake_run(command, _timeout):
            if command == EXPECTED_FULL_BUILD:
                return 9, "compile failed"
            if command and command[0] == "go" and command[:2] != ["go", "test"]:
                dependent_commands.append(command)
            return 0, ""

        result, receipt = self.run_main_with_fake(fake_run)
        self.assertEqual(result, 1)
        self.assertEqual(dependent_commands, [])
        self.assertEqual(receipt["status"], "fail")
        self.assertEqual(receipt["checks"]["compile-all"]["status"], "fail")
        self.assertEqual(receipt["checks"]["affected-tests"]["status"], "pass")
        for name in ("affected-vet", "openapi-generated"):
            self.assertEqual(receipt["checks"][name], {"durationMs": 0, "status": "skipped"})

    def test_test_only_package_selects_exact_current_tests(self) -> None:
        diff = b"\n".join((b"@@ -2855 +2855 @@ func TestControlPlaneDeployRequiresInternalReleaseGate(t *testing.T) {", b"@@ -5699 +5700 @@ func TestControlPlaneReleaseConvergenceAuthorizationHarness(t *testing.T) {"))
        with mock.patch.object(prepush, "unified_diff_for_path", return_value=diff):
            commands = prepush.affected_test_commands("HEAD^", ["internal/platformsafety/release_workflow_test.go"])
        self.assertEqual(commands, [["go", "test", "./internal/platformsafety", "-run", "^(TestControlPlaneDeployRequiresInternalReleaseGate|" "TestControlPlaneReleaseConvergenceAuthorizationHarness)$"]])

    def test_helper_or_global_hunk_falls_back_to_full_package(self) -> None:
        for header in (b"@@ -12 +12 @@ func helper(t *testing.T) {", b"@@ -1 +1 @@",):
            with self.subTest(header=header):
                with mock.patch.object(prepush, "unified_diff_for_path", return_value=header):
                    commands = prepush.affected_test_commands("HEAD^", ["internal/example/example_test.go"])
                self.assertEqual(commands, [["go", "test", "./internal/example"]])

    def test_non_test_go_change_runs_full_package(self) -> None:
        with mock.patch.object(prepush, "unified_diff_for_path") as unified:
            commands = prepush.affected_test_commands("HEAD^", ["internal/declarativerelease/execution.go"])
        unified.assert_not_called()
        self.assertEqual(commands, [["go", "test", "./internal/declarativerelease"]])

    def test_near_miss_test_name_falls_back_to_full_package(self) -> None:
        diff = b"@@ -12 +12 @@ func Testhelper(t *testing.T) {"
        with mock.patch.object(prepush, "unified_diff_for_path", return_value=diff):
            commands = prepush.affected_test_commands("HEAD^", ["internal/example/example_test.go"])
        self.assertEqual(commands, [["go", "test", "./internal/example"]])

    def test_package_tests_overlap_and_aggregate_failures(self) -> None:
        barrier = threading.Barrier(2)
        intervals = {}

        def fake_run(command, _timeout):
            package = command[2]
            started = time.monotonic()
            barrier.wait(timeout=2)
            ended = time.monotonic()
            intervals[package] = (started, ended)
            if package == "./internal/a":
                return 7, "a failed"
            return 9, "b failed"

        commands = [["go", "test", "./internal/a"], ["go", "test", "./internal/b"]]
        with mock.patch.object(prepush, "run", side_effect=fake_run):
            status, output = prepush.run_test_commands(commands, time.monotonic() + 2)
        self.assertEqual(status, 7)
        self.assertLess(intervals["./internal/a"][0], intervals["./internal/b"][1])
        self.assertLess(intervals["./internal/b"][0], intervals["./internal/a"][1])
        self.assertIn("$ go test ./internal/a\na failed", output)
        self.assertIn("$ go test ./internal/b\nb failed", output)

    def test_full_heavy_packages_start_first_but_failures_keep_input_order(self) -> None:
        small = ["go", "test", "./internal/a"]
        focused = ["go", "test", "./internal/api", "-run", "^TestOne$"]
        api = ["go", "test", "./internal/api"]
        controller = ["go", "test", "./internal/controller"]
        store = ["go", "test", "./internal/store"]
        commands = [small, focused, store, controller, api]
        self.assertEqual(sorted(commands, key=prepush.test_command_priority), [api, controller, store, small, focused])
        started = []
        lock = threading.Lock()
        barrier = threading.Barrier(2)

        def fake_run(command, _timeout):
            with lock:
                started.append(command)
                first_pair = len(started) <= 2
            if first_pair:
                barrier.wait(timeout=2)
            if command == small:
                return 7, "small failed"
            if command == api:
                return 9, "api failed"
            return 0, ""

        with mock.patch.object(prepush, "run", side_effect=fake_run):
            status, output = prepush.run_test_commands(commands, time.monotonic() + 5)
        self.assertCountEqual(started[:2], [api, controller])
        self.assertCountEqual(started, commands)
        self.assertEqual(status, 7)
        self.assertEqual(output, "$ go test ./internal/a\nsmall failed\n$ go test ./internal/api\napi failed")

    def test_shadow_test_command_timings_keep_order_and_distinguish_a_timeout(self) -> None:
        normal = ["go", "test", "./internal/example"]
        guard = ["go", "test", "-count=1", "./internal/guard"]
        commands = [normal, guard]
        timing = []

        def fake_run(command, _remaining):
            return (124, "deadline") if command == guard else (0, "")

        with mock.patch.object(prepush, "run", side_effect=fake_run):
            status, output = prepush.run_test_commands(commands, time.monotonic() + 5, prioritized=False, shadow_timings=timing)
        self.assertEqual(status, 124)
        self.assertEqual(output, "$ go test -count=1 ./internal/guard\ndeadline")
        self.assertEqual([item["command"] for item in timing], commands)
        self.assertEqual([item["status"] for item in timing], ["pass", "timeout"])
        for item in timing:
            self.assertGreaterEqual(item["queueMs"], 0)
            self.assertGreaterEqual(item["durationMs"], 0)

        timing.clear()
        with mock.patch.object(prepush, "run") as run:
            status, _ = prepush.run_test_commands(commands, time.monotonic() - 1, prioritized=False, shadow_timings=timing)
        run.assert_not_called()
        self.assertEqual(status, 124)
        self.assertEqual([item["status"] for item in timing], ["not-started", "not-started"])
        self.assertEqual([item["durationMs"] for item in timing], [0, 0])

    def test_bounded_failure_output_keeps_failure_context_and_ends(self) -> None:
        output = (
            "head sentinel\n"
            + ("before noise\n" * 700)
            + "--- FAIL: TestCanonicalTime (0.01s)\n"
            + "    edge_dns_test.go:619: precision mismatch\n"
            + ("after noise\n" * 700)
            + "tail sentinel\n"
        )

        bounded = prepush.bounded_failure_output(output, 1200)

        self.assertLessEqual(len(bounded), 1200)
        self.assertIn("head sentinel", bounded)
        self.assertIn("--- FAIL: TestCanonicalTime", bounded)
        self.assertIn("precision mismatch", bounded)
        self.assertIn("tail sentinel", bounded)

    def test_dedicated_declarative_packages_are_not_run_twice(self) -> None:
        commands = [["go", "test", "./cmd/fugue-declarative-release"], ["go", "test", "./internal/api", "-run", "^(TestOne)$"], ["go", "test", "./internal/declarativerelease"], ["go", "test", "./internal/releasesourceaudit"], ["go", "test", "./internal/cli"]]
        self.assertEqual(prepush.without_dedicated_declarative_tests(commands), [["go", "test", "./internal/api", "-run", "^(TestOne)$"], ["go", "test", "./internal/cli"]])

    def test_affected_go_tests_have_a_global_two_process_limit(self) -> None:
        lock = threading.Lock()
        active = 0
        peak = 0

        def fake_run(_command, _timeout):
            nonlocal active, peak
            with lock:
                active += 1
                peak = max(peak, active)
            time.sleep(0.02)
            with lock:
                active -= 1
            return 0, ""

        commands = [["go", "test", "./internal/a"], ["go", "test", "./internal/b"], ["go", "test", "./internal/c"]]
        with mock.patch.object(prepush, "run", side_effect=fake_run):
            status, output = prepush.run_test_commands(commands, time.monotonic() + 2)
        self.assertEqual((status, output), (0, ""))
        self.assertEqual(peak, 2)

    def test_default_deadline_and_receipt_schema_are_unchanged(self) -> None:
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertEqual(prepush.DEFAULT_TIMEOUT_SECONDS, 55.0)
            self.assertEqual(prepush.DEFAULT_MAX_ELAPSED_SECONDS, 60.0)
            for name in ("compile-all", "affected-tests", "declarative-release-tests"):
                self.assertEqual(prepush.task_timeout_seconds(name, 55.0), 55.0)
            self.assertEqual(prepush.elapsed_timeout_seconds({"compile-all"}), 60.0)
            self.assertFalse(prepush.elapsed_timeout_exceeded({"compile-all"}, 59_999))
            self.assertTrue(prepush.elapsed_timeout_exceeded({"compile-all"}, 60_000))

        with mock.patch.dict(os.environ, {"PREPUSH_TIMEOUT_SECONDS": "150", "PREPUSH_MAX_ELAPSED_SECONDS": "160"}, clear=True):
            self.assertEqual(prepush.elapsed_timeout_seconds({"compile-all"}), 160.0)
            result, _ = self.run_main_with_fake(lambda _command, _timeout: (0, ""))
            self.assertEqual(result, 0)

        result, receipt = self.run_main_with_fake(lambda _command, _timeout: (0, ""))
        self.assertEqual(result, 0)
        self.assertEqual(set(receipt), {"apiVersion", "baseCommit", "changedFilesDigest", "checks", "elapsedMs", "kind", "sourceCommit", "status"})

    def test_command_environment_preserves_default_and_explicit_go_cache(self) -> None:
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertNotIn("GOCACHE", prepush.command_env())
        explicit = "/tmp/fugue-explicit-go-cache"
        with mock.patch.dict(os.environ, {"GOCACHE": explicit}, clear=True):
            self.assertEqual(prepush.command_env()["GOCACHE"], explicit)

    def test_rejects_tuple_readback_for_json_array(self) -> None:
        with self.assertRaisesRegex(TypeError, "tuple"):
            prepush.validate_json_value({"images": ("api", "edge")}, "$")
        prepush.validate_json_value({"images": ["api", "edge"]}, "$")
        self.assertFalse(prepush.exact_json_types_equal({"images": ["api", "edge"]}, {"images": ("api", "edge")}))

    def test_writer_round_trips_array_type_exactly(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "receipt.json")
            with mock.patch.dict(os.environ, {"PREPUSH_RECEIPT": path}):
                with self.assertRaisesRegex(TypeError, "tuple"):
                    prepush.write_receipt({"images": ("api", "edge")})
                self.assertFalse(os.path.exists(path))
                encoded = prepush.write_receipt({"images": ["api", "edge"]})
            with open(path, "rb") as handle:
                persisted = handle.read()
            self.assertEqual(encoded, persisted)
            self.assertEqual(json.loads(persisted), {"images": ["api", "edge"]})


if __name__ == "__main__":
    unittest.main()
