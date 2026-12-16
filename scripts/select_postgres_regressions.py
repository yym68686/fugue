"""A tag may reuse the same successful PostgreSQL step from a main push."""

import hashlib
import json
import os
import subprocess
import sys


# Never narrow schema, transaction, public contract, shared state or test harness
# changes. The disposable setup, ACL and restart rehearsals run before this batch.
FULL_INPUTS = ("internal/store/", "internal/testpostgres/", "internal/schemamigrate/",
               "internal/api/", "internal/controller/", "internal/model/", "internal/operationqueue/",
               "internal/releaseflow/", "internal/platformconfig/", "internal/apispec/", "cmd/fugue-store-setup/")


def local_edits(changes):
    """Only owned Go inputs and regular release data can enter dependency selection."""
    from scripts import prepush
    sources = []
    for path, status in changes.items():
        if status not in ("A", "M") or path.startswith(FULL_INPUTS):
            return []
        if path.startswith("deploy/releases/") and prepush.deployment_data(path):
            continue
        if not path.startswith(("internal/", "cmd/")) or not path.endswith(".go"):
            return []
        sources.append(path)
    return sources


def affected_suites(sources, suites, graph, compiled):
    """Require both reverse-import coverage and Go's real test binary graph."""
    from scripts import prepush, prepush_shadow as deps
    by_directory = {}
    for path in sources:
        by_directory.setdefault(path.rpartition("/")[0], []).append(path)
    tests = set()
    owners = set()
    for directory, paths in by_directory.items():
        selection = deps.select(paths, graph, prepush.ROOT,
                                repository_tests=deps.REPOSITORY_TEST_CONSUMERS,
                                application_source_tests=deps.APPLICATION_SOURCE_TEST_CONSUMERS)
        if selection["scope"] == "full":
            return suites
        # Discard test-name filters. A selected package runs all its tests.
        tests.update(deps.test_scopes(selection["goTests"]))
        matches = {pkg["ImportPath"] for pkg in graph if pkg["Dir"] == str(prepush.ROOT / directory)}
        if len(matches) != 1:
            return suites
        owners.update(matches)

    # Resolve each test binary from the same checkout, including any test-only
    # imports. Missing owners and disagreement always widen the whole batch.
    packages = {pkg["Dir"]: pkg["ImportPath"] for pkg in graph}
    for suite in suites:
        target = packages.get(str(prepush.ROOT / suite))
        if not target or target + ".test" not in compiled:
            return suites
        if owners.intersection(compiled[target + ".test"]) and suite not in tests:
            return suites
    return [suite for suite in suites if suite in tests]


def scoped_suites(changes, suites):
    from scripts import prepush_shadow as deps
    try:
        sources = local_edits(changes)
        if not sources:
            return suites
        graph = deps.packages_from_stream(output(*deps.graph_command()))
        binaries = output("go", "list", "-test", "-f",
                          '{{if and (not .ForTest) (eq .Name "main")}}{{.ImportPath}} {{join .Deps " "}}{{end}}', *suites)
        compiled = {row[0]: set(row[1:]) for row in map(str.split, binaries.splitlines()) if row}
        return affected_suites(sources, suites, graph, compiled)
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError, StopIteration) as error:
        print(f"Dependency evidence unavailable ({type(error).__name__}), running all packages", file=sys.stderr)
        return suites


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
        path = f"actions/runs/{run['id']}/attempts/{run['run_attempt']}/jobs?per_page=100"
        # A workflow has more than 100 jobs. The target may be on a later page.
        for page in range(1, 6):
            batch = read(path if page == 1 else f"{path}&page={page}")
            for job in batch["jobs"]:
                if job["name"] != "postgres_regressions":
                    continue
                if (job["head_sha"] == revision and job["conclusion"] == "success"
                        and any(step["name"] == name and step["conclusion"] == "success" for step in job["steps"])):
                    return run["id"]
                return None
            if len(batch["jobs"]) < 100 or batch.get("total_count", 501) <= page * 100:
                break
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


def postgres_input(path):
    return path.startswith(("internal/", "cmd/", "openapi/")) or path in {
        "go.mod", "go.sum", ".github/workflows/ci.yml", "scripts/test_postgres_store.sh",
        "scripts/select_postgres_regressions.py", "scripts/rehearse_postgres_cold_direct.sh",
        "scripts/prepush.py", "scripts/prepush_shadow.py", "scripts/test_select_postgres_regressions.py",
        "scripts/script_tests.py", "scripts/production_synthetic_ci_build.sh", "scripts/check_release_plan.sh",
        "scripts/test_provision_guardian_route_recovery_preview.py", "scripts/test_passive_asn_comparison_access.py",
        "scripts/test_provision_automation_shadow_worker.py", "scripts/provision_automation_shadow_worker.py",
        "scripts/provision_guardian_route_recovery_preview.py", "scripts/passive_asn_comparison_access.py",
    }


def main(base, suites=()):
    try:
        if suites and os.environ.get("GITHUB_REF_TYPE") == "branch":
            from scripts.select_production_maintenance import changed_paths
            changes = changed_paths(base, os.environ["GITHUB_SHA"])
            if changes and not any(postgres_input(path) for path in changes):
                with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as result:
                    print("unaffected=true", file=result)
                return
            selected = scoped_suites(changes, suites)
            print(f"PostgreSQL package batch: full={len(suites)}, affected={len(selected)}")
            if not selected and "./internal/operationqueue/integration" in suites:
                # Both complete graphs found no consumer. Keep an independent
                # transaction and claim smoke test alongside the rehearsals.
                selected = ["./internal/operationqueue/integration"]
            if selected and len(selected) < len(suites):
                # A narrower run never publishes the full step name eligible for tag reuse.
                with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as result:
                    print("suites=" + " ".join(selected), file=result)
                    print("name=Run affected packages and mandatory PostgreSQL rehearsals", file=result)
                return
        select(base)
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError) as error:
        print(f"PostgreSQL evidence unavailable ({type(error).__name__}), running the suite")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2:])
