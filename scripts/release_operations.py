"""Read-only companion to the component plan. The execution leases are independent."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

from scripts import edge_placement
from scripts import select_dns_configuration as dns
from scripts import select_production_maintenance as maintenance

ROOT = maintenance.ROOT + '/'
WORKER = ROOT + 'node-worker-handoff/'
FRONT = (ROOT + 'front-executor-replacement/', ROOT + 'front-transport-transition/')


def worker_declaration(changes):
    files = [path for path in changes if path.startswith(WORKER)]
    if not files:
        return ''
    if len(files) != 1 or not re.fullmatch(re.escape(WORKER) + r'[a-z0-9][a-z0-9-]*\.json', files[0]):
        raise ValueError('one explicit node Worker declaration per push is required')
    path = Path(files[0])
    if changes[files[0]] not in ('A', 'M') or path.is_symlink() or not path.is_file():
        raise ValueError('the node Worker declaration must be a regular file')
    if any(name.startswith(FRONT) for name in changes):
        raise ValueError('a Front replacement or transport change cannot accompany a Worker handoff')
    from scripts.run_node_worker_handoff import validate_declaration
    validate_declaration(path)
    return files[0]


def plan(before, after, changes):
    worker = worker_declaration(changes)
    selected = maintenance.select_changes(before, after, changes)
    operations = [name for name, value in selected.items() if value]
    operations.extend('dns_' + name for name, active in dns.select(changes).items() if active)
    if worker:
        operations.append('node-worker-handoff')
    result = {
        'schema': 'fugue.release-operations/v1',
        'baseSha': before, 'headSha': after,
        'operations': sorted(operations),
        'workerDeclaration': worker,
        'productionInputs': sorted(path for path in changes if path.startswith(ROOT)),
        'maintenance': selected,
    }
    if selected.get('edge_placement'):
        path = str(edge_placement.INTENT)
        if changes.get(path) != 'M' or maintenance.git('rev-parse', after + '^').strip() != before:
            raise ValueError('placement requires a single generation on an existing declaration')
        result['placement'] = edge_placement.plan(maintenance.read(after, path), maintenance.read(before, path))
    return result


def placement_archive(ref, revision):
    """Hosted, read-only. Workflow reruns may observe but can never originate a write."""
    repo = os.environ["GITHUB_REPOSITORY"]
    run_id = ref["run"]
    run = json.loads(subprocess.check_output(["gh", "api", "repos/" + repo + "/actions/runs/" + run_id], timeout=30))
    if not (run["status"] == "completed" and run["head_sha"] == revision and run["event"] == "push"
            and run["head_branch"] == "main" and run["path"] == ".github/workflows/ci.yml"
            and run["run_attempt"] >= ref["attempt"] == 1):
        raise ValueError("original placement run missing, unsettled or inconsistent")
    with tempfile.TemporaryDirectory() as temp:
        name = "edge-placement-" + run_id + "-1"
        subprocess.run(["gh", "run", "download", run_id, "--repo", repo, "--name", name, "--dir", temp],
                       check=True, timeout=60, stdout=sys.stderr)
        return json.loads((Path(temp) / "placement.json").read_text())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('before')
    parser.add_argument('after')
    parser.add_argument('--github-output', type=Path)
    args = parser.parse_args()
    if maintenance.git('rev-parse', 'HEAD').strip() != args.after or os.getenv('GITHUB_SHA', args.after) != args.after:
        raise ValueError('operation selection requires the exact checkout')
    changes = maintenance.changed_paths(args.before, args.after)
    result = plan(args.before, args.after, changes)
    if args.github_output:
        if result.get("placement", {}).get("mode") == "resume":
            path = str(edge_placement.INTENT)
            result["placementRecovery"] = edge_placement.recovery(
                maintenance.read(args.after, path), maintenance.read(args.before, path), args.before, placement_archive)
        with args.github_output.open('a') as output:
            maintenance.write_outputs(result['maintenance'], output)
            print('worker=' + result['workerDeclaration'], file=output)
            if 'placement' in result:
                print('placement_mode=' + result['placement']['mode'], file=output)
                print('placement_digest=' + result['placement']['intentDigest'], file=output)
    print(json.dumps(result, sort_keys=True))
    print('Runtime operations selected:', ', '.join(result['operations']) or 'none', file=sys.stderr)
    for path in result['productionInputs']:
        print('  production input', json.dumps(path), file=sys.stderr)
    print('Live predecessor, identity, connection safety and consumer evidence require online verification.', file=sys.stderr)


if __name__ == '__main__':
    main()
