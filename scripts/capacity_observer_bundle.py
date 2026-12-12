"""Build the observer runtime from a single Git revision without credentials."""
import hashlib
import fcntl
import json
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory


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


def stage_release(root, release):
    revision = release['revision']
    files = release['files']
    if not re.fullmatch('[0-9a-f]{40}', revision) or set(files) != set(FILES):
        raise ValueError('invalid observer release inventory')
    encoded = json.dumps(files, sort_keys=True, separators=(',', ':')).encode()
    if hashlib.sha256(encoded).hexdigest() != release['bundle_sha256']:
        raise ValueError('observer release digest mismatch')
    versions = root / 'releases'
    versions.mkdir(parents=True, exist_ok=True)
    destination = versions / revision
    if not destination.exists():
        with TemporaryDirectory(dir=versions) as temporary:
            staged = Path(temporary) / 'bundle'
            (staged / 'scripts').mkdir(parents=True)
            for name, text in files.items():
                path = staged / name
                path.write_bytes(text.encode('utf-8'))
                path.chmod(0o644)
            for directory in (staged, staged / 'scripts'):
                directory.chmod(0o755)
            staged.rename(destination)
    if destination.is_symlink() or (destination / 'scripts').is_symlink():
        raise ValueError('unexpected observer release symlink')
    inventory = {str(path.relative_to(destination)) for path in destination.rglob('*')}
    if inventory != set(files) | {'scripts'}:
        raise ValueError('unexpected observer release contents')
    for name, text in files.items():
        path = destination / name
        if path.is_symlink() or not path.is_file() or path.read_bytes() != text.encode('utf-8'):
            raise ValueError(f'observer release file differs: {name}')
    return destination


def activate_release(root, release, predecessor, restart_and_verify):
    root.mkdir(parents=True, exist_ok=True)
    current = root / 'current'
    with (root / '.install.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        previous = current.readlink() if current.is_symlink() else None
        if previous is None and current.exists():
            raise ValueError('observer current path is unmanaged')
        if previous is not None:
            if not re.fullmatch(r'releases/[0-9a-f]{40}', str(previous)):
                raise ValueError('unexpected observer release pointer')
            if not current.is_dir() or (root / previous).is_symlink():
                raise ValueError('observer predecessor unavailable')
        actual = previous.name if previous else None
        if actual not in (predecessor, release['revision']):
            raise ValueError('observer predecessor differs')
        target = stage_release(root, release).relative_to(root)
        if target == previous:
            restart_and_verify(actual, False)
            return

        with TemporaryDirectory(dir=root) as temporary:
            pointer = Path(temporary) / 'next'
            pointer.symlink_to(target)
            pointer.replace(current)
            try:
                restart_and_verify(target.name, True)
            except BaseException:
                if previous is None:
                    current.unlink()
                else:
                    pointer.symlink_to(previous)
                    pointer.replace(current)
                restart_and_verify(actual, True)
                raise


if __name__ == '__main__':
    release = bundle(sys.argv[1])
    print(release['revision'], release['bundle_sha256'])
