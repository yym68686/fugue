import hashlib
import json
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from scripts import capacity_observer_bundle as release


class CapacityBundleTest(unittest.TestCase):
    def test_commit_and_checkout_must_agree(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            for source in release.FILES.values():
                target = root / source
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(release.ROOT / source, target)

            def git(*args):
                return subprocess.check_output(['git', *args], cwd=root, text=True).strip()

            git('init', '-q')
            git('add', '.')
            git('-c', 'user.name=Test', '-c', 'user.email=test@example.org',
                'commit', '--no-gpg-sign', '-qm', 'Observer fixture')
            revision = git('rev-parse', 'HEAD')
            with patch.object(release, 'ROOT', root):
                result = release.bundle(revision)
                self.assertEqual(result['revision'], revision)
                self.assertEqual(set(result['files']), set(release.FILES))
                raw = json.dumps(result['files'], sort_keys=True, separators=(',', ':')).encode()
                self.assertEqual(result['bundle_sha256'], hashlib.sha256(raw).hexdigest())
                install = root / 'install'
                staged = release.stage_release(install, result)
                self.assertEqual(staged, release.stage_release(install, result))
                observed = []

                def verify(version, restart):
                    current = install / 'current'
                    self.assertEqual(current.resolve().name if current.exists() else None, version)
                    observed.append((version, restart))
                    if version == 'a' * 40:
                        raise RuntimeError('start failed')

                failed = dict(result, revision='a' * 40)
                with self.assertRaisesRegex(RuntimeError, 'start failed'):
                    release.activate_release(install, failed, None, verify)
                self.assertFalse((install / 'current').is_symlink())
                release.activate_release(install, result, None, verify)
                release.activate_release(install, result, None, verify)
                self.assertEqual(observed[-2:], [(revision, True), (revision, False)])
                with self.assertRaisesRegex(ValueError, 'predecessor differs'):
                    release.activate_release(install, failed, None, verify)
                with self.assertRaisesRegex(RuntimeError, 'start failed'):
                    release.activate_release(install, failed, revision, verify)
                self.assertEqual(observed[-1], (revision, True))
                with self.assertRaisesRegex(ValueError, 'digest mismatch'):
                    release.stage_release(install, dict(result, bundle_sha256='0' * 64))
                (staged / 'scripts/observe_capacity_recovery.py').write_text('changed')
                with self.assertRaisesRegex(ValueError, 'file differs'):
                    release.stage_release(install, result)
                with self.assertRaises(ValueError):
                    release.bundle('HEAD')
                target.write_text('changed')
                with self.assertRaisesRegex(ValueError, 'differs from checkout'):
                    release.bundle(revision)
