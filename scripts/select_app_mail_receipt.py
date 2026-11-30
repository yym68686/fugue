"""Select a receipt from the successful production job for a reviewed commit."""

import argparse
import json
import os
import re
from urllib.parse import urlencode
from urllib.request import Request, urlopen


JOBS = {
    "handoff": "app_mail_reconcile_handoff",
    "controller": "deploy_controller",
    "api": "deploy_api",
    "backup-execution-worker": "deploy_backup_execution_worker",
}
WORKFLOW = ".github/workflows/ci.yml"


def production_run(read, repository, revision, purpose):
    if not re.fullmatch(r"[a-f0-9]{40}", revision):
        raise ValueError("an exact source commit is required")
    query = urlencode({"branch": "main", "event": "push", "head_sha": revision, "per_page": 100})
    runs = read(f"/actions/workflows/ci.yml/runs?{query}")
    if runs["total_count"] > len(runs["workflow_runs"]):
        raise ValueError("too many runs to identify a unique production receipt")

    successful = []
    for run in runs["workflow_runs"]:
        if (run["status"] != "completed" or run["head_sha"] != revision or run["event"] != "push"
                or run["head_branch"] != "main" or run["path"] != WORKFLOW
                or run["repository"]["full_name"] != repository):
            continue
        run_id, attempt = run["id"], run["run_attempt"]
        if type(run_id) is not int or type(attempt) is not int or min(run_id, attempt) < 1:
            raise ValueError("invalid run or attempt identity")
        jobs = []
        for page in range(1, 11):
            path = f"/actions/runs/{run_id}/attempts/{attempt}/jobs?per_page=100&page={page}"
            result = read(path)
            jobs.extend(result["jobs"])
            if len(jobs) >= result["total_count"]:
                break
        else:
            raise ValueError("too many jobs to identify a unique production receipt")
        selected = [job for job in jobs if job["name"] == JOBS[purpose]]
        if len(selected) == 1 and selected[0]["status"] == "completed" and selected[0]["conclusion"] == "success":
            successful.append((run_id, attempt))

    if len(successful) != 1:
        raise ValueError(f"expected one successful {JOBS[purpose]} job for {revision}; found {len(successful)}")
    return successful[0]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("purpose", choices=JOBS)
    parser.add_argument("revision")
    args = parser.parse_args()
    repository, token = os.environ.get("GITHUB_REPOSITORY", ""), os.environ.get("GH_TOKEN")
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repository) or not token:
        parser.error("authenticated repository context is required")

    def read(path):
        request = Request("https://api.github.com/repos/" + repository + path, headers={
            "Authorization": "Bearer " + token,
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        })
        try:
            with urlopen(request, timeout=15) as response:
                body = response.read(8 * 1024 * 1024 + 1)
        except OSError:
            raise ValueError("GitHub rejected the receipt provenance lookup or was unreachable") from None
        if len(body) > 8 * 1024 * 1024:
            raise ValueError("GitHub receipt provenance response exceeds the size limit")
        return json.loads(body)

    try:
        run_id, attempt = production_run(read, repository, args.revision, args.purpose)
    except ValueError as exc:
        parser.exit(1, f"production receipt selection stopped: {exc}\n")
    except (KeyError, TypeError):
        parser.exit(1, "production receipt selection received malformed GitHub metadata\n")
    print(f"{run_id} {attempt}")


if __name__ == "__main__":
    main()
