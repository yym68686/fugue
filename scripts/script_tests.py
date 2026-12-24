"""Discover repository script tests and select their consumers without importing writers."""
import argparse
import ast
from collections import defaultdict, deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parent.parent
FLEET = ("scripts.test_edge_fleet", "scripts.test_edge_fleet_gateway", "scripts.test_edge_host_enrollment",
         "scripts.test_edge_host_ssh", "scripts.test_edge_host_checkpoint", "scripts.test_edge_host_admin",
         "scripts.test_check_http3_ingress", "scripts.test_http3_worker_access",
         "scripts.test_node_worker_handoff", "scripts.test_run_node_worker_handoff")


def modules(root):
    return sorted("scripts." + p.stem for p in (root / "scripts").glob("test_*.py"))


def dependencies(file):
    for node in ast.walk(ast.parse(file.read_bytes(), filename=str(file))):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "__import__":
            raise ValueError("dynamic import in " + file.name)
        if isinstance(node, ast.ImportFrom):
            module = node.module or ""
            if node.level == 1:
                module = "scripts." + module if module else "scripts"
            if node.level > 1 or module == "importlib":
                raise ValueError("unresolved import in " + file.name)
            if module == "scripts":
                for item in node.names:
                    yield "scripts." + item.name
            elif module.startswith("scripts."):
                yield module
        elif isinstance(node, ast.Import):
            for item in node.names:
                if item.name == "importlib":
                    raise ValueError("dynamic imports in " + file.name)
                if item.name.startswith("scripts."):
                    yield item.name


def impact(paths, root=ROOT):
    """Return one import or explicit input path per consumer. None means the graph is incomplete."""
    changed = sorted({p for p in paths if p.startswith("scripts/") and p.endswith(".py")})
    tests = set(modules(root))
    if "scripts/script_tests.py" in changed or "Makefile" in paths:
        return None
    selected = {}
    for path in sorted(paths):
        if path.startswith("deploy/native/") and not path.endswith(".md"):
            selected.setdefault("scripts.test_native_release", (path, "scripts.test_native_release"))
        if path in {"internal/releasequery/edge_v1.json",
                    ".github/actions/deploy-declarative-component/action.yml", "scripts/passive_asn_backend_policy.py"} or path.startswith((
                        "deploy/releases/edge-client-http3-", "deploy/environments/production/node-worker-handoff/",
                        "deploy/environments/production/edge-fleet/",
                        "scripts/edge_fleet", "scripts/reconcile_edge_fleet")):
            for name in FLEET:
                selected.setdefault(name, (path, name))
    if not changed:
        return selected
    consumers = defaultdict(set)
    try:
        for path in (root / "scripts").glob("*.py"):
            for dep in dependencies(path):
                consumers[dep].add("scripts." + path.stem)
    except (OSError, SyntaxError, ValueError):
        return None
    for file in changed:
        stem = Path(file).stem
        if not (root / file).is_file() or len(Path(file).parts) != 2:
            return None
        pending = deque([("scripts." + stem,), ("scripts.test_" + stem,)])
        seen = set()
        while pending:
            chain = pending.popleft()
            name = chain[-1]
            if name in seen:
                continue
            seen.add(name)
            if name in tests:
                selected[name] = (file, *chain[1:]) if chain[0] == "scripts." + stem else (file, *chain)
            for reader in sorted(consumers[name]):
                pending.append((*chain, reader))
        if not tests.intersection(seen):
            return None
    return selected


def affected(paths, root=ROOT):
    selected = impact(paths, root)
    return modules(root) if selected is None else sorted(selected)


def environment(name, root=ROOT):
    """Read a single literal declaration without importing test modules or their writers."""
    file = root / (name.replace(".", "/") + ".py")
    try:
        tree = ast.parse(file.read_bytes(), filename=str(file))
    except (OSError, SyntaxError, ValueError):
        return "unknown"
    declarations = [node.value for node in tree.body if isinstance(node, ast.Assign)
                    and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name)
                    and node.targets[0].id == "TEST_ENVIRONMENT"]
    if len(declarations) == 1 and isinstance(declarations[0], ast.Constant):
        value = declarations[0].value
        if value in ("unit", "postgres", "kubernetes"):
            return value
    return "unknown"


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
