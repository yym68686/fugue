import base64
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from scripts import platform_acme_signer as signer
from scripts import renew_platform_wildcard as renewal


class SignerTests(unittest.TestCase):
    declaration = {"schema": "fugue.platform-acme-signer/v1", "generation": 1}

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.home = self.root / "private"

    def test_provision_is_idempotent_and_attests_public_only(self):
        receipt = signer.provision_and_attest(self.home, self.declaration)
        self.assertEqual(receipt, signer.provision_and_attest(self.home, self.declaration))
        self.assertEqual(set(receipt), {"schema", "generation", "public_key"})
        self.assertEqual(len(base64.b64decode(receipt["public_key"], validate=True)), 32)
        self.assertEqual(self.home.stat().st_mode & 0o777, 0o700)
        self.assertEqual(signer.key_path(self.home, 1).stat().st_mode & 0o777, 0o600)

    def test_signing_is_bound_to_key_scope_and_expiry(self):
        public = signer.provision(self.home, 1)
        args = (self.home, 1, public, "example.test", "release", "sha256:" + "d" * 64, 2)
        envelope = signer.sign(*args, ["A" * 43], now=10, expires=30)
        signer.check_signature(public, envelope)
        altered = json.loads(envelope)
        altered["payload"] = base64.b64encode(b"other").decode()
        with self.assertRaises(ValueError):
            signer.check_signature(public, json.dumps(altered))
        with self.assertRaisesRegex(ValueError, "declared public key"):
            signer.sign(*args[:2], "other", *args[3:], ["A" * 43], now=10, expires=30)
        with self.assertRaisesRegex(ValueError, "invalid platform ACME TXT lease"):
            signer.sign(*args, ["A" * 43], now=10, expires=1811)

    def test_existing_untrusted_key_is_not_replaced(self):
        signer.provision(self.home, 1)
        file = signer.key_path(self.home, 1)
        before = file.read_bytes()
        file.chmod(0o644)
        with self.assertRaisesRegex(ValueError, "not privately owned"):
            signer.provision(self.home, 1)
        self.assertEqual(file.read_bytes(), before)
        link = self.root / "linked"
        link.symlink_to(self.home)
        with self.assertRaisesRegex(ValueError, "not private"):
            signer.provision(link, 1)

    def test_initial_declared_generation_only(self):
        for generation in (True, 2, "1"):
            with self.assertRaises(ValueError):
                signer.provision_and_attest(self.home, {**self.declaration, "generation": generation})
        self.assertFalse(self.home.exists())


class SelectionTests(unittest.TestCase):
    def test_signer_only_accepts_isolated_add(self):
        before, after = "a" * 40, "b" * 40
        declaration = Path.cwd() / "renewal.json"
        self.assertFalse(renewal.bootstrap_signer(declaration, after, "", Path.cwd()))
        for change in (b"M\tsigner.json\n", b"D\tsigner.json\n", b"M\trenewal.json\nA\tsigner.json\n"):
            with patch.object(renewal, "capture", side_effect=[
                subprocess.CompletedProcess([], 0), subprocess.CompletedProcess([], 0, change),
            ]):
                with self.assertRaisesRegex(renewal.RenewalError, "isolated"):
                    renewal.bootstrap_signer(declaration, after, before, Path.cwd())
