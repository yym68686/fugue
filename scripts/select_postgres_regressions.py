"""A tag may reuse the same successful PostgreSQL step from a main push."""

import hashlib
import json
import os
import subprocess
import sys


def step_name(revision, base, runner, go, postgres):
    inputs = [revision, base, runner, go, postgres]
    if not all(inputs) or not all(runner):
        return None
    key = hashlib.sha256(json.dumps(inputs).encode()).hexdigest()
    return f"Run store-backed regressions on disposable PostgreSQL [{key}]"


def verified_run(read, repository, revision, name):
    runs = read(f"actions/workflows/ci.yml/runs?event=push&branch=main&head_sha={revision}&per_page=1")
    for run in runs["workflow_runs"]:
        if (run["repository"]["full_name"] != repository or run["path"] != ".github/workflows/ci.yml"
                or run["head_branch"] != "main" or run["event"] != "push" or run["head_sha"] != revision
                or run["status"] != "completed" or run["conclusion"] != "success"):
            continue
        jobs = read(f"actions/runs/{run['id']}/attempts/{run['run_attempt']}/jobs?per_page=100")
        for job in jobs["jobs"]:
            if (job["name"] == "prepush" and job["head_sha"] == revision and job["conclusion"] == "success"
                    and any(step["name"] == name and step["conclusion"] == "success" for step in job["steps"])):
                return run["id"]
    return None


def output(*args):
    return subprocess.check_output(args, text=True, timeout=15).strip()


def select(base):
    env = os.environ
    revision, repository = env["GITHUB_SHA"], env["GITHUB_REPOSITORY"]
    runner = [env.get(k) for k in ("ImageOS", "ImageVersion", "RUNNER_OS", "RUNNER_ARCH")]
    name = step_name(revision, base, runner, output("go", "version"),
                     output("docker", "inspect", "--format", "{{.Image}}", env["POSTGRES_CONTAINER"]))
    if not name:
        return
    with open(env["GITHUB_OUTPUT"], "a", encoding="utf-8") as result:
        print(f"name={name}", file=result)
        if env["GITHUB_EVENT_NAME"] != "push" or env["GITHUB_REF_TYPE"] != "tag":
            return

        def read(path):
            return json.loads(output("gh", "api", f"repos/{repository}/{path}"))

        run = verified_run(read, repository, revision, name)
        if run:
            print(f"Reusing {name} from main run {run} for {revision}")
            print("reused=true", file=result)


def main(base):
    try:
        select(base)
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError) as error:
        print(f"PostgreSQL evidence unavailable ({type(error).__name__}), running the suite")


if __name__ == "__main__":
    main(sys.argv[1])
