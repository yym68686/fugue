"""Exercise the POSIX installer without contacting a registry or replacing the user's CLI."""
import hashlib
import os
from pathlib import Path
import platform
import subprocess
import tarfile
import tempfile
import unittest


INSTALLER = Path(__file__).with_name("install_fugue_cli.sh").resolve()


@unittest.skipUnless(platform.system() in ("Darwin", "Linux"), "POSIX installer")
class InstallerTests(unittest.TestCase):
    def setUp(self):
        stage = tempfile.TemporaryDirectory()
        self.addCleanup(stage.cleanup)
        self.root = Path(stage.name)
        self.bin = self.root / "bin"
        self.bin.mkdir()
        (self.root / "metadata").write_text('{"tag_name":"v1.2.3"}')
        arch = {"arm64": "arm64", "aarch64": "arm64", "x86_64": "amd64"}[platform.machine()]
        self.name = f"fugue_{platform.system().lower()}_{arch}.tar.gz"
        binary = self.root / "fugue"
        binary.write_bytes(b"fixture")
        archive = self.root / self.name
        with tarfile.open(archive, "w:gz") as stream:
            stream.add(binary, "fugue")
        self.checksums = self.root / "fugue_checksums.txt"
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        self.checksums.write_text(f"{digest}  {self.name}\n")
        client = self.bin / "curl"
        client.write_text("""#!/bin/sh
set -eu
echo "$2" >>requests
case "$2" in
  */api/v1/*) cp metadata "$4" ;;
  *) cp "${2##*/}" "$4" ;;
esac
""")
        client.chmod(0o755)

    def install(self, **env):
        return subprocess.run(
            ["sh", str(INSTALLER)], cwd=self.root, capture_output=True, text=True,
            env={"HOME": str(self.root), "PATH": str(self.bin) + ":" + os.environ["PATH"],
                 "FUGUE_INSTALL_DIR": str(self.bin), **env},
        )

    def test_resolves_latest_to_immutable_tag_before_download(self):
        result = self.install()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual((self.bin / "fugue").read_bytes(), b"fixture")
        metadata, archive, checksums = (self.root / "requests").read_text().splitlines()
        self.assertTrue(metadata.endswith("/releases/latest"))
        self.assertTrue(archive.endswith("/releases/download/v1.2.3/" + self.name))
        self.assertEqual(checksums, archive.removesuffix(self.name) + "fugue_checksums.txt")

    def test_explicit_github_repo_does_not_query_forge(self):
        result = self.install(FUGUE_INSTALL_REPO="example/project", FUGUE_VERSION="2.1.0")
        self.assertEqual(result.returncode, 0, result.stderr)
        requests = (self.root / "requests").read_text().splitlines()
        self.assertEqual(len(requests), 2)
        self.assertTrue(all(line.startswith("https://github.com/example/project/releases/download/v2.1.0/") for line in requests))

    def test_rejects_wrong_tag_before_downloading(self):
        result = self.install(FUGUE_VERSION="v1.2.2")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("unexpected release tag", result.stderr)
        self.assertEqual(len((self.root / "requests").read_text().splitlines()), 1)

    def test_missing_invalid_or_ambiguous_checksum_preserves_installed_binary(self):
        target = self.bin / "fugue"
        target.write_bytes(b"previous")
        for content in [None, "", "0" * 64 + "  " + self.name, self.checksums.read_text() * 2]:
            with self.subTest(content=content):
                if content is None:
                    self.checksums.unlink()
                else:
                    self.checksums.write_text(content)
                result = self.install()
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(target.read_bytes(), b"previous")
