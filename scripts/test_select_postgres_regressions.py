import json
import os
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

from scripts.select_postgres_regressions import main, step_name, verified_run


class PostgresRegressionsTest(unittest.TestCase):
    def setUp(self):
        self.repo = "example/service"
        self.sha = "a" * 40
        self.inputs = [self.sha, "b" * 40, ["ubuntu", "1", "Linux", "X64"], "go-version", "fixture@sha256:" + "c" * 64]
        self.name = step_name(*self.inputs)
        self.workflow = dict(repository={"full_name": self.repo}, path=".github/workflows/ci.yml",
                             head_branch="main", event="push", head_sha=self.sha, status="completed",
                             conclusion="success", id=20, run_attempt=2)
        self.step = dict(name=self.name, conclusion="success")
        self.job = dict(name="postgres_regressions", head_sha=self.sha, conclusion="success", steps=[self.step])

    def verified(self):
        def read(path):
            if path.startswith("actions/workflows/ci.yml/runs?"):
                self.assertIn(f"head_sha={self.sha}", path)
                return {"workflow_runs": [self.workflow]}
            self.assertEqual(path, "actions/runs/20/attempts/2/jobs?per_page=100")
            return {"jobs": [self.job]}
        return verified_run(read, self.repo, self.sha, self.name)

    def test_latest_main_attempt_must_have_run_the_exact_suite(self):
        self.assertEqual(self.verified(), 20)
        self.assertIsNone(verified_run(Mock(return_value={"workflow_runs": []}), self.repo, self.sha, self.name))
        for record, fields in [
            (self.workflow, dict(repository={"full_name": "other/service"}, path="other.yml", head_branch="release",
                                 head_sha="c" * 40, event="pull_request", status="in_progress", conclusion="failure")),
            (self.job, dict(name="prepush", head_sha="d" * 40, conclusion="failure", steps=[])),
            (self.step, dict(name="different suite", conclusion="skipped")),
        ]:
            for field, value in fields.items():
                with self.subTest(field=field, value=value), patch.dict(record, {field: value}):
                    self.assertIsNone(self.verified())

    def test_large_workflow_finds_the_exact_successful_job_on_the_next_page(self):
        pages = Mock(side_effect=[{"workflow_runs": [self.workflow]},
                                  {"jobs": [{"name": "other"}] * 100, "total_count": 101},
                                  {"jobs": [self.job]}])
        self.assertEqual(verified_run(pages, self.repo, self.sha, self.name), 20)
        self.assertTrue(pages.call_args.args[0].endswith("/attempts/2/jobs?per_page=100&page=2"))

    def test_every_input_matters(self):
        for index in range(len(self.inputs)):
            inputs = self.inputs.copy()
            inputs[index] = "changed"
            self.assertNotEqual(step_name(*inputs), self.name)
            inputs[index] = ""
            self.assertIsNone(step_name(*inputs))

    def test_only_a_matching_tag_can_reuse_a_result(self):
        evidence = [json.dumps({"workflow_runs": [self.workflow]}), json.dumps({"jobs": [self.job]})]
        for ref, responses, reuse in [
            ("branch", [], False), ("tag", evidence, True), ("tag", ["{}"], False),
            ("tag", [subprocess.TimeoutExpired("gh", 15)], False),
        ]:
            with self.subTest(ref=ref, reuse=reuse), tempfile.NamedTemporaryFile() as result:
                env = dict(GITHUB_SHA=self.sha, GITHUB_REPOSITORY=self.repo, GITHUB_EVENT_NAME="push",
                           GITHUB_REF_TYPE=ref, GITHUB_OUTPUT=result.name, POSTGRES_IMAGE=self.inputs[4],
                           ImageOS="ubuntu", ImageVersion="1", RUNNER_OS="Linux", RUNNER_ARCH="X64")
                with patch.dict(os.environ, env), patch("subprocess.run"), patch("scripts.select_postgres_regressions.output",
                                                       side_effect=[self.inputs[3]] + responses):
                    main(self.inputs[1])
                outputs = result.read().decode().splitlines()
                self.assertIn(f"name={self.name}", outputs)
                self.assertEqual("reused=true" in outputs, reuse)


class PostgresScopeTests(unittest.TestCase):
    def test_scoped_run_cannot_be_reused_by_a_tag(self):
        from scripts.select_postgres_regressions import main
        suites = ["./internal/store", "./internal/api"]
        with tempfile.NamedTemporaryFile() as output:
            env = dict(GITHUB_REF_TYPE="branch", GITHUB_OUTPUT=output.name, GITHUB_SHA="a"*40)
            with patch.dict(os.environ, env), patch("scripts.select_production_maintenance.changed_paths", return_value={"internal/worker/a.go":"M"}), \
                 patch("scripts.select_postgres_regressions.scoped_suites",return_value=suites[1:]), \
                 patch("scripts.select_postgres_regressions.select") as full:
                main("b"*40,suites)
            full.assert_not_called()
            receipt = output.read().decode()
            self.assertIn("suites=./internal/api", receipt)
            self.assertNotIn("Run store-backed regressions", receipt)

    def test_no_graph_consumer_still_runs_transaction_checks_and_uncertain_scope_runs_full(self):
        suites = ["./internal/store", "./internal/operationqueue/integration"]
        for changes, selected, full_required in [
            ({"internal/worker/a_test.go": "M"}, [], False),
            ({"internal/model/m.go": "M"}, suites, True),
            ({}, suites, True),
        ]:
            with self.subTest(changes=changes), tempfile.NamedTemporaryFile() as out:
                env = dict(GITHUB_REF_TYPE="branch", GITHUB_OUTPUT=out.name, GITHUB_SHA="a"*40, POSTGRES_IMAGE="fixture")
                with (patch.dict(os.environ, env), patch("subprocess.run"),
                      patch("scripts.select_production_maintenance.changed_paths", return_value=changes),
                      patch("scripts.select_postgres_regressions.scoped_suites", return_value=selected),
                      patch("scripts.select_postgres_regressions.select") as full):
                    main("b"*40, suites)
                self.assertEqual(full.called, full_required)
                if not full_required:
                    self.assertIn("suites=./internal/operationqueue/integration", out.read().decode())

    def test_unknown_and_shared_inputs_keep_the_full_batch(self):
        from scripts.select_postgres_regressions import local_edits, postgres_input
        self.assertTrue(postgres_input("openapi/openapi.yaml"))
        self.assertFalse(postgres_input("docs/guide.md"))
        for path in ("internal/store/x.go", "internal/model/x.go", "internal/schemamigrate/x.sql",
                     "internal/controller/x.go", "internal/operationqueue/x.go", "internal/operationexecution/x.go",
                     "internal/workspacetransferschema/x.go", "scripts/prepush.py"):
            self.assertTrue(postgres_input(path))
            self.assertIsNone(local_edits({path:"M"}))
        for changes in ({"internal/worker/a.go":"D"}, {"internal/worker/a.go":"M","internal/store/b.go":"M"},
                        {"internal/worker/a.go":"M","other/input":"A"}):
            self.assertIsNone(local_edits(changes))

    def test_mixed_inputs_require_proven_independence(self):
        from pathlib import Path
        from scripts import prepush
        from scripts.select_postgres_regressions import local_edits

        with tempfile.TemporaryDirectory() as temp, patch.object(prepush, "ROOT", Path(temp).resolve()):
            document = "docs/notes.md"
            script = "scripts/check_status.py"
            go = "internal/client/status.go"
            for name in (document, script):
                path = prepush.ROOT / name
                path.parent.mkdir()
                path.write_text("")
            changes = {document: "M", script: "A", go: "M"}
            consumer = prepush.ROOT / "scripts/test_observer.py"
            consumer.write_text('from scripts import check_status\nTEST_ENVIRONMENT = "unit"\n')
            self.assertEqual(local_edits(changes), [go])
            self.assertEqual(local_edits({document: "M", script: "M"}), [])
            self.assertIsNone(local_edits({**changes, document: "D"}))
            self.assertIsNone(local_edits({**changes, "internal/store/query.go": "M"}))
            self.assertIsNone(local_edits({**changes, "scripts/ci_postgres.sh": "A"}))
            for declaration in ("", 'TEST_ENVIRONMENT = "postgres"', 'TEST_ENVIRONMENT = "typo"',
                                'TEST_ENVIRONMENT = "unit"\nTEST_ENVIRONMENT = "postgres"'):
                with self.subTest(declaration=declaration):
                    consumer.write_text("from scripts import check_status\n" + declaration)
                    self.assertIsNone(local_edits(changes))
            (prepush.ROOT / document).unlink()
            (prepush.ROOT / document).symlink_to(prepush.ROOT / script)
            self.assertIsNone(local_edits({document: "M", go: "M"}))

    def test_repository_graph_separates_fleet_scripts_from_database_consumers(self):
        from scripts import script_tests
        from scripts.select_postgres_regressions import local_edits, scoped_suites

        for group in (["scripts/edge_fleet_front.py", "docs/runbooks/lightweight-edge.md"],
                      ["scripts/edge_fleet_access.py", "scripts/edge_fleet_plan.py",
                       "scripts/edge_fleet_worker.py", "scripts/test_http3_worker_access.py"]):
            with self.subTest(files=group):
                changes = dict.fromkeys(group + ["scripts/test_edge_fleet.py"], "M")
                self.assertEqual(local_edits(changes), [])
        scripts = ["scripts/reconcile_edge_fleet.py", "scripts/test_edge_fleet.py"]
        consumers = script_tests.affected(["scripts/edge_fleet.py"])
        self.assertIn("scripts.test_apply_edge_placement", consumers)
        self.assertIn("scripts.test_edge_fleet", consumers)
        sources = ["internal/releasequery/fleet.go", "internal/releasequery/fleet_test.go"]
        mixed = dict.fromkeys(scripts + ["docs/runbooks/edge-transport.md"] + sources, "M")
        self.assertEqual(local_edits(mixed), sources)
        suites = subprocess.check_output(["bash", "scripts/test_postgres_store.sh", "--list-suites"],
                                         text=True).splitlines()
        self.assertEqual(set(scoped_suites(sources, suites)), {"./internal/cli", "./internal/cli/datacontract"})

    def test_unaffected_and_scoped_jobs_do_not_pull_for_reuse(self):
        with tempfile.NamedTemporaryFile() as out:
            env = dict(GITHUB_REF_TYPE="branch", GITHUB_OUTPUT=out.name, GITHUB_SHA="a"*40)
            with (patch.dict(os.environ, env),
                  patch("scripts.select_production_maintenance.changed_paths", return_value={"README.md": "M"}),
                  patch("subprocess.run") as run):
                main("b"*40, ["./internal/store"])
            run.assert_not_called()
            self.assertEqual(out.read(), b"unaffected=true\n")

    def test_mutable_postgres_cannot_reuse_or_publish_a_full_result(self):
        with tempfile.NamedTemporaryFile() as out:
            env = dict(GITHUB_REF_TYPE="tag", GITHUB_SHA="a"*40, GITHUB_REPOSITORY="example/project",
                       GITHUB_OUTPUT=out.name, POSTGRES_IMAGE="postgres:17")
            with patch.dict(os.environ, env), patch("subprocess.run") as run:
                main("b"*40)
            run.assert_not_called()
            self.assertEqual(out.read(), b"")

    def test_binary_graph_checks_test_imports_and_requires_agreement(self):
        from scripts import prepush, prepush_shadow
        from scripts.select_postgres_regressions import affected_suites
        def package(name,**kw):
            return dict(Dir=str(prepush.ROOT/"internal"/name),ImportPath="example/internal/"+name,**kw)
        graph=[package("worker",GoFiles=["changed.go"]),package("reader",TestImports=["example/internal/worker"]),
               package("independent")]
        suites=["./internal/reader","./internal/independent"]
        binaries={"example/internal/reader.test":{"example/internal/worker"}, "example/internal/independent.test":set()}
        with patch.object(prepush_shadow,"REPOSITORY_TEST_CONSUMERS",set()), \
             patch.object(prepush_shadow,"APPLICATION_SOURCE_TEST_CONSUMERS",{"./internal/independent": "TestStaticBoundary"}):
            def selected():
                return affected_suites(["internal/worker/changed.go"], suites, graph, binaries)
            self.assertEqual(selected(), suites[:1])
            binaries["example/internal/independent.test"].add("example/internal/worker")
            self.assertEqual(selected(), suites)
            del binaries["example/internal/independent.test"]
            self.assertEqual(selected(), suites)

    def test_multi_package_union_preserves_indirect_test_only_and_implicit_inputs(self):
        from scripts import prepush, prepush_shadow
        from scripts.select_postgres_regressions import affected_suites, local_edits

        def package(name, **facts):
            return dict(Dir=str(prepush.ROOT / "internal" / name), ImportPath="example/internal/" + name, **facts)

        graph = [
            package("worker", GoFiles=["changed.go"]),
            package("relay", Imports=["example/internal/worker"]),
            package("reader", XTestImports=["example/internal/relay"]),
            package("policy", GoFiles=["policy.go"]),
            package("consumer", Imports=["example/internal/policy"]),
            package("contract"), package("independent"),
        ]
        suites = ["./internal/consumer", "./internal/contract", "./internal/reader", "./internal/independent"]
        binaries = {
            "example/internal/reader.test": {"example/internal/worker", "example/internal/relay"},
            "example/internal/consumer.test": {"example/internal/policy"},
            "example/internal/contract.test": set(),
            "example/internal/independent.test": set(),
        }
        edits = {"internal/worker/changed.go": "A", "internal/policy/policy.go": "M"}
        with patch.object(prepush_shadow, "REPOSITORY_TEST_CONSUMERS", {"./internal/contract"}), \
             patch.object(prepush_shadow, "APPLICATION_SOURCE_TEST_CONSUMERS", {}):
            def selected(changes):
                return affected_suites(local_edits(changes), suites, graph, binaries)

            self.assertEqual(selected(edits), suites[:3])
            self.assertEqual(selected(dict(reversed(list(edits.items())))), suites[:3])
            self.assertEqual(selected({**edits, "internal/other/unknown.go": "A"}), suites)
            binaries["example/internal/independent.test"].add("example/internal/policy")
            self.assertEqual(selected(edits), suites, "an extra test import for the second owner must force full regression")
