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
        self.inputs = [self.sha, "b" * 40, ["ubuntu", "1", "Linux", "X64"], "go-version", "image-id"]
        self.name = step_name(*self.inputs)
        self.workflow = dict(repository={"full_name": self.repo}, path=".github/workflows/ci.yml",
                             head_branch="main", event="push", head_sha=self.sha, status="completed",
                             conclusion="success", id=20, run_attempt=2)
        self.step = dict(name=self.name, conclusion="success")
        self.job = dict(name="prepush", head_sha=self.sha, conclusion="success", steps=[self.step])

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
            (self.job, dict(name="build", head_sha="d" * 40, conclusion="failure", steps=[])),
            (self.step, dict(name="different suite", conclusion="skipped")),
        ]:
            for field, value in fields.items():
                with self.subTest(field=field, value=value), patch.dict(record, {field: value}):
                    self.assertIsNone(self.verified())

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
                           GITHUB_REF_TYPE=ref, GITHUB_OUTPUT=result.name, POSTGRES_CONTAINER="test",
                           ImageOS="ubuntu", ImageVersion="1", RUNNER_OS="Linux", RUNNER_ARCH="X64")
                with patch.dict(os.environ, env), patch("scripts.select_postgres_regressions.output",
                                                       side_effect=self.inputs[3:] + responses):
                    main(self.inputs[1])
                outputs = result.read().decode().splitlines()
                self.assertIn(f"name={self.name}", outputs)
                self.assertEqual("reused=true" in outputs, reuse)
