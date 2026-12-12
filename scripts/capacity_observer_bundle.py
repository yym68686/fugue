"""Build the observer runtime from a single Git revision without credentials."""
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[1]
UNITS = 'deploy/environments/production/capacity-observer'
FILES = {
    'scripts/observe_capacity_recovery.py': 'scripts/observe_capacity_recovery.py',
    'scripts/setup_capacity_namespace.py': 'scripts/setup_capacity_namespace.py',
    'fugue-capacity-netns.service': f'{UNITS}/fugue-capacity-netns.service',
    'fugue-capacity-observer.service': f'{UNITS}/fugue-capacity-observer.service',
}


def bundle(revision):
    if not re.fullmatch('[0-9a-f]{40}', revision):
        raise ValueError('expected a full commit ID')
    files = {}
    for name, source in FILES.items():
        data = subprocess.check_output(['git', 'show', f'{revision}:{source}'], cwd=ROOT, timeout=15)
        if not data or (ROOT / source).read_bytes() != data:
            raise ValueError(f'observer release differs from checkout: {source}')
        if name.endswith('.py'):
            compile(data, name, 'exec')
        files[name] = data.decode('utf-8')
    encoded = json.dumps(files, sort_keys=True, separators=(',', ':')).encode()
    return {'revision': revision, 'files': files, 'bundle_sha256': hashlib.sha256(encoded).hexdigest()}


if __name__ == '__main__':
    release = bundle(sys.argv[1])
    print(release['revision'], release['bundle_sha256'])
