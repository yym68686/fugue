"""Discover repository script tests and select their consumers without importing writers."""
import argparse
import ast
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parent.parent
FLEET = ("scripts.test_edge_fleet", "scripts.test_check_http3_ingress", "scripts.test_http3_worker_access",
         "scripts.test_node_worker_handoff", "scripts.test_run_node_worker_handoff")


def modules(root):
    return sorted("scripts." + p.stem for p in (root / "scripts").glob("test_*.py"))


def dependencies(file):
    for node in ast.walk(ast.parse(file.read_bytes(), filename=str(file))):
        if isinstance(node, ast.ImportFrom) and node.module == "scripts":
            for item in node.names:
                yield "scripts." + item.name
        elif isinstance(node, ast.ImportFrom) and (node.module or "").startswith("scripts."):
            yield node.module
        elif isinstance(node, ast.Import):
            for item in node.names:
                if item.name.startswith("scripts."):
                    yield item.name


def affected(paths, root=ROOT):
    """Include ordinary test_name.py siblings, indirect imports and explicit wire/data inputs."""
    changed = {p for p in paths if p.startswith("scripts/") and p.endswith(".py")}
    tests = set(modules(root))
    if "scripts/script_tests.py" in changed or "Makefile" in paths:
        return sorted(tests)
    selected = set()
    if any(p in {"internal/releasequery/edge_v1.json", "deploy/environments/production/edge-fleet/policy.json",
                 ".github/actions/deploy-declarative-component/action.yml", "scripts/passive_asn_backend_policy.py"}
           or p.startswith(("deploy/releases/edge-client-http3-", "deploy/environments/production/node-worker-handoff/",
                            "scripts/edge_fleet", "scripts/reconcile_edge_fleet")) for p in paths):
        selected.update(FLEET)
    if not changed:
        return sorted(selected)
    consumers = defaultdict(set)
    try:
        for path in (root / "scripts").glob("*.py"):
            for dep in dependencies(path):
                consumers[dep].add("scripts." + path.stem)
    except (OSError, SyntaxError, ValueError):
        return sorted(tests)
    for file in changed:
        stem = Path(file).stem
        if not (root / file).is_file() or len(Path(file).parts) != 2:
            return sorted(tests)
        pending = ["scripts." + stem, "scripts.test_" + stem]
        seen = set()
        while pending:
            name = pending.pop()
            if name in seen:
                continue
            seen.add(name)
            pending.extend(consumers[name])
        owned = tests.intersection(seen)
        if not owned:
            return sorted(tests)
        selected.update(owned)
    return sorted(selected)


def run(suite):
    tests = modules(ROOT) if suite == "all" else FLEET
    if not tests:
        raise RuntimeError("no Python test modules found")
    workers = 3 if suite == "all" else 1
    def batch(names):
        return subprocess.call([sys.executable, "-B", "-m", "unittest", *names], cwd=ROOT)
    with ThreadPoolExecutor(max_workers=workers) as executor:
        results = list(executor.map(batch, [tests[i::workers] for i in range(workers)]))
    return int(any(results))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=("all", "fleet"))
    sys.exit(run(parser.parse_args().suite))
