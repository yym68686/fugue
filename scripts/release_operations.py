"""Read-only companion to the component plan. The execution leases are independent."""
import argparse
import json
import os
from pathlib import Path
import re
import sys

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
    return {
        'schema': 'fugue.release-operations/v1',
        'baseSha': before, 'headSha': after,
        'operations': sorted(operations),
        'workerDeclaration': worker,
        'productionInputs': sorted(path for path in changes if path.startswith(ROOT)),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('before')
    parser.add_argument('after')
    parser.add_argument('--worker-output', type=Path)
    args = parser.parse_args()
    if maintenance.git('rev-parse', 'HEAD').strip() != args.after or os.getenv('GITHUB_SHA', args.after) != args.after:
        raise ValueError('operation selection requires the exact checkout')
    changes = maintenance.changed_paths(args.before, args.after)
    if args.worker_output:
        config = worker_declaration(changes)
        if config:
            with args.worker_output.open('a') as output:
                print('config=' + config, file=output)
        return
    result = plan(args.before, args.after, changes)
    print(json.dumps(result, sort_keys=True))
    print('Runtime operations selected:', ', '.join(result['operations']) or 'none', file=sys.stderr)
    for path in result['productionInputs']:
        print('  production input', json.dumps(path), file=sys.stderr)
    print('Live predecessor, identity, connection safety and consumer evidence require online verification.', file=sys.stderr)


if __name__ == '__main__':
    main()
