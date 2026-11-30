import unittest
from urllib.parse import parse_qs, urlsplit

from scripts.select_app_mail_receipt import JOBS, WORKFLOW, production_run


class SelectAppMailReceiptTest(unittest.TestCase):
    def setUp(self):
        self.repository = "owner/example"
        self.revision = "a" * 40
        self.run = {"id": 123, "run_attempt": 2, "status": "completed", "conclusion": "failure",
                    "head_sha": self.revision, "head_branch": "main", "event": "push",
                    "path": WORKFLOW, "repository": {"full_name": self.repository}}

    def test_selects_only_the_successful_job_in_the_exact_attempt(self):
        calls = []

        def read(path):
            calls.append(path)
            if len(calls) == 1:
                self.assertEqual(parse_qs(urlsplit(path).query), {"branch": ["main"], "event": ["push"],
                                 "head_sha": [self.revision], "per_page": ["100"]})
                return {"total_count": 2, "workflow_runs": [self.run, {**self.run, "head_branch": "review"}]}
            if len(calls) == 2:
                self.assertEqual(path, "/actions/runs/123/attempts/2/jobs?per_page=100&page=1")
                return {"total_count": 101, "jobs": [{"name": "other"}] * 100}
            self.assertEqual(path, "/actions/runs/123/attempts/2/jobs?per_page=100&page=2")
            return {"total_count": 101, "jobs": [self.job("controller", "success")]}

        self.assertEqual(production_run(read, self.repository, self.revision, "controller"), (123, 2))
        self.assertEqual(len(calls), 3)

    def test_rejects_failed_or_nonunique_production_job(self):
        for runs, conclusion, expected in [([self.run], "failure", 0),
                                           ([self.run, {**self.run, "id": 124}], "success", 2)]:
            with self.subTest(conclusion=conclusion, count=len(runs)):
                def read(path):
                    if "/workflows/" in path:
                        return {"total_count": len(runs), "workflow_runs": runs}
                    return {"total_count": 1, "jobs": [self.job("api", conclusion)]}

                with self.assertRaisesRegex(ValueError, f"expected one successful deploy_api job .* found {expected}"):
                    production_run(read, self.repository, self.revision, "api")

    @staticmethod
    def job(purpose, conclusion):
        return {"name": JOBS[purpose], "status": "completed", "conclusion": conclusion}


if __name__ == "__main__":
    unittest.main()
