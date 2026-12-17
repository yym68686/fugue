"""A tag may reuse the same successful PostgreSQL step from a main push."""

import hashlib
import json
import os
import re
import subprocess
import sys


# Never narrow schema, transaction, public contract, shared state or test harness
# changes. The disposable setup, ACL and restart rehearsals run before this batch.
FULL_INPUTS = ("internal/store/", "internal/testpostgres/", "internal/schemamigrate/",
               "internal/api/", "internal/controller/", "internal/model/", "internal/operationqueue/",
               "internal/operationexecution/", "internal/workspacetransferschema/",
               "internal/releaseflow/", "internal/platformconfig/", "internal/apispec/", "cmd/fugue-store-setup/")


def local_edits(changes):
    """None means unknown/shared input. An empty list proves no SQL impact."""
    from scripts import prepush, prepush_shadow, script_tests
    if any(status not in ("A", "M") for status in changes.values()):
        return None
    if prepush_shadow.edge_event_scope(changes) == "isolated":
        return []
    sources = []
    scripts = []
    for path in changes:
        if path.startswith(FULL_INPUTS):
            return None
        if path.startswith(("internal/", "cmd/")) and path.endswith(".go"):
            sources.append(path)
            continue
        if postgres_input(path):
            return None
        if prepush.deployment_data(path):
            continue
        file = prepush.ROOT / path
        if not file.is_file() or file.resolve() != file:
            return None
        if path.endswith(".md") and (path.startswith("docs/") or path == "README.md"):
            continue
        if path.startswith("scripts/") and path.endswith(".py"):
            scripts.append(path)
            continue
        return None
    if scripts:
        consumers = script_tests.impact(scripts, prepush.ROOT)
        if not consumers:
            print("Script test dependencies unknown, running all PostgreSQL packages")
            return None
        for name, chain in sorted(consumers.items()):
            environment = script_tests.environment(name, prepush.ROOT)
            print(f"Script test ({environment}): {' -> '.join(chain)}")
            if environment not in ("unit", "kubernetes"):
                return None
    return sources


def affected_suites(sources, suites, graph, compiled):
    """Require both reverse-import coverage and Go's real test binary graph."""
    from scripts import prepush, prepush_shadow as deps
    try:
        impact = deps.go_impact(sources, graph, prepush.ROOT, repository_tests=deps.REPOSITORY_TEST_CONSUMERS)
    except ValueError as error:
        print(f"Full PostgreSQL batch: {error}")
        return suites
    # Repository checks own the named source guards. Keep whole SQL packages
    # for actual runtime, test and declared implicit dependencies.
    tests = impact.test_packages | impact.implicit_tests
    packages = {label: name for name, label in impact.labels.items()}
    if len(packages) != len(graph):
        return suites
    for suite in suites:
        target = packages.get(suite)
        if not target or target + ".test" not in compiled:
            print(f"Missing test binary for {suite}, running all PostgreSQL packages")
            return suites
        if impact.owners.intersection(compiled[target + ".test"]) and suite not in tests:
            print(f"Test binary disagrees with import graph for {suite}, running all PostgreSQL packages")
            return suites
    return [suite for suite in suites if suite in tests]


def scoped_suites(sources, suites):
    from scripts import prepush_shadow as deps
    try:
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
    # A pinned OCI index plus the runner platform identifies the exact
    # fixture without contacting the registry or starting a container.
    image = env["POSTGRES_IMAGE"]
    if not re.fullmatch(r"[^\s@]+@sha256:[a-f0-9]{64}", image):
        print("PostgreSQL image is not pinned, disabling result reuse")
        return
    name = step_name(revision, base, runner, output("go", "version"), image)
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
    return path.startswith(("internal/", "cmd/", "openapi/", "deploy/releases/controller/")) or path in {
        "go.mod", "go.sum", ".github/workflows/ci.yml", "scripts/test_postgres_store.sh",
        "scripts/ci_postgres.sh", "deploy/environments/production/cnpg-controller/release.json",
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
            sources = local_edits(changes) if changes else None
            if sources == []:
                print("PostgreSQL unaffected: only independent inputs changed")
                with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as result:
                    print("unaffected=true", file=result)
                return
            if sources is None:
                print("Shared or unclassified input, running all PostgreSQL packages")
                selected = suites
            else:
                selected = scoped_suites(sources, suites)
            if not selected and "./internal/operationqueue/integration" in suites:
                # Both complete graphs found no consumer. Keep an independent
                # transaction and claim smoke test alongside the rehearsals.
                selected = ["./internal/operationqueue/integration"]
            print(f"PostgreSQL package batch: full={len(suites)}, affected={len(selected)}")
            if selected and len(selected) < len(suites):
                print("Selected PostgreSQL packages:", *selected)
                # A narrower run never publishes the full step name eligible for tag reuse.
                with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as result:
                    print("suites=" + " ".join(selected), file=result)
                    print("name=Run affected packages and mandatory PostgreSQL rehearsals", file=result)
                return
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError) as error:
        print(f"PostgreSQL scope unavailable ({type(error).__name__}), running the suite")
    try:
        select(base)
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError) as error:
        print(f"Reuse evidence unavailable ({type(error).__name__}), running the suite")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2:])
