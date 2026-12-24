import importlib.util
import json
import os
import pathlib
import tempfile
import unittest
from unittest import mock


spec = importlib.util.spec_from_file_location("retirement_host", pathlib.Path(__file__).with_name("host.py"))
host = importlib.util.module_from_spec(spec)
spec.loader.exec_module(host)


class RetirementHostTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = os.path.realpath(self.temporary.name) + "/storage"
        os.mkdir(self.root)
        self.path = self.root + "/volume-fixture"
        os.mkdir(self.path)
        pathlib.Path(self.path + "/data").write_bytes(b"retained data" * 4096)
        self.identity = {"hostname": "node-fixture", "machine_id": "machine-fixture", "boot_id": "boot-fixture"}
        self.addCleanup(mock.patch.stopall)
        mock.patch.object(host, "identity", return_value=self.identity).start()
        self.users = mock.patch.object(host, "active_users", return_value=[]).start()

    def plan(self):
        return {"path": self.path, "storage_root": self.root, "pv_uid": "pv-fixture-uid",
                "host": self.identity, "tree": host.scan_tree(self.path)}

    def request(self, plan=None):
        return {"plan": plan or self.plan(), "plan_sha256": "a" * 64}

    def test_inspect_is_read_only_and_counts_allocated_blocks(self):
        before = sorted(os.listdir(self.root))
        result = host.inspect({"path": self.path, "storage_root": self.root, **self.identity})
        self.assertEqual(before, sorted(os.listdir(self.root)))
        self.assertGreater(result["tree"]["allocated_bytes"], 0)
        self.assertEqual(result["tree"]["entry_count"], 2)
        self.assertEqual(result["tree"], host.scan_tree(self.path))

    def test_short_node_name_requires_both_ids_and_pins_the_full_name(self):
        expected = dict(self.identity, path=self.path, storage_root=self.root)
        actual = dict(self.identity, hostname="node-fixture.lab.example")
        with mock.patch.object(host, "identity", return_value=actual):
            result = host.inspect(expected)
            self.assertEqual(actual, result["host"])
            for bad in ({"hostname": "node-fixture.other.example"}, {"hostname": "node"},
                        {"machine_id": "other"}, {"boot_id": "other"}, {"boot_id": ""}):
                with self.subTest(bad=bad), self.assertRaises(ValueError):
                    host.inspect(dict(expected, **bad))
            plan = dict(self.plan(), host=result["host"], pv_uid="", retirement_id="orphan-test")
            with mock.patch.object(host, "identity", return_value=dict(actual, hostname="node-fixture.other.example")):
                with self.assertRaisesRegex(ValueError, "identity or boot"):
                    host.retire(self.request(plan))
            self.assertTrue(os.path.isdir(self.path))
            self.assertTrue(host.retire(self.request(plan))["verified_absent"])

    def test_hostname_match_rejects_malformed_domains_and_missing_identity(self):
        for name in ("node-fixture..example", "node-fixture.-example", "node-fixture.test/other",
                     "node-fixture2.example", "node-fixture."):
            with self.subTest(name=name):
                self.assertFalse(host.matches_node(dict(self.identity, hostname=name), self.identity))
        for key in ("machine_id", "boot_id"):
            identity = dict(self.identity, **{key: ""})
            self.assertFalse(host.matches_node(identity, identity))

    def test_real_deletion_is_scoped_verified_and_idempotent(self):
        other = self.root + "/other-volume"
        os.mkdir(other)
        pathlib.Path(other + "/keep").write_text("keep")
        request = self.request()
        receipt = host.retire(request)
        self.assertEqual(receipt["state"], "data_deleted")
        self.assertTrue(receipt["verified_absent"])
        self.assertFalse(os.path.exists(self.path))
        self.assertEqual(pathlib.Path(other + "/keep").read_text(), "keep")
        self.assertEqual(host.retire(request)["deleted_allocated_bytes"], request["plan"]["tree"]["allocated_bytes"])
        saved = json.loads(pathlib.Path(self.root + "/.fugue-volume-retire-pv-fixture-uid.json").read_text())
        self.assertEqual(saved["plan_sha256"], "a" * 64)

    def test_changed_data_stops_before_quarantine(self):
        request = self.request()
        pathlib.Path(self.path + "/data").write_text("changed")
        with self.assertRaisesRegex(ValueError, "changed"):
            host.retire(request)
        self.assertTrue(os.path.isdir(self.path))

    def test_orphan_directory_uses_separate_durable_identity(self):
        plan = self.plan()
        plan["pv_uid"] = ""
        plan["retirement_id"] = "orphan-fixture-identity"
        request = self.request(plan)
        receipt = host.retire(request)
        self.assertEqual(receipt["pv_uid"], "")
        self.assertEqual(receipt["retirement_id"], "orphan-fixture-identity")
        self.assertTrue(receipt["verified_absent"])
        self.assertTrue(os.path.isfile(self.root + "/.fugue-volume-retire-orphan-fixture-identity.json"))
        self.assertEqual(host.retire(request)["completed_at_unix"], receipt["completed_at_unix"])
        self.assertFalse(os.path.exists(self.path))

    def test_symlink_hardlink_and_special_files_fail_closed(self):
        for kind in ["symlink", "hardlink", "fifo"]:
            with self.subTest(kind=kind):
                target = self.path + "/bad"
                if kind == "symlink":
                    os.symlink(self.root, target)
                elif kind == "hardlink":
                    os.link(self.path + "/data", target)
                else:
                    os.mkfifo(target)
                try:
                    with self.assertRaisesRegex(ValueError, "linked, shared, special"):
                        host.scan_tree(self.path)
                finally:
                    os.unlink(target)

    def test_wrong_host_boot_or_broad_path_is_rejected(self):
        for key, value in [("path", self.root), ("storage_root", "/var"),
                           ("host", dict(self.identity, boot_id="changed"))]:
            with self.subTest(key=key):
                plan = self.plan()
                plan[key] = value
                with self.assertRaises(ValueError):
                    host.retire(self.request(plan))
                self.assertTrue(os.path.isdir(self.path))

    def test_open_files_or_mounts_block_retirement(self):
        self.users.return_value = ["open_file"]
        with self.assertRaisesRegex(ValueError, "active"):
            host.retire(self.request())
        self.assertTrue(os.path.isdir(self.path))

    def test_resumes_after_quarantine_and_partial_delete(self):
        request = self.request()
        real_remove = host.shutil.rmtree

        def interrupted(path):
            os.unlink(path + "/data")
            raise OSError("synthetic interruption")

        with mock.patch.object(host.shutil, "rmtree", side_effect=interrupted):
            with self.assertRaisesRegex(OSError, "synthetic interruption"):
                host.retire(request)
        self.assertFalse(os.path.exists(self.path))
        self.assertTrue(os.path.isdir(self.root + "/.fugue-volume-retired-pv-fixture-uid"))
        self.assertTrue(real_remove.avoids_symlink_attacks)
        self.assertTrue(host.retire(request)["verified_absent"])

    def test_recreated_original_path_is_never_deleted(self):
        request = self.request()
        host.retire(request)
        os.mkdir(self.path)
        pathlib.Path(self.path + "/new-data").write_text("new")
        with self.assertRaises(ValueError):
            host.retire(request)
        self.assertEqual(pathlib.Path(self.path + "/new-data").read_text(), "new")

    def test_managed_root_never_receives_generic_locks_or_receipts(self):
        with mock.patch.object(host, "PROJECT_ROOT", self.root):
            for request in (self.request(), self.request(dict(self.plan(), pv_uid="", retirement_id="orphan"))):
                with self.assertRaisesRegex(ValueError, "retained project"):
                    host.retire(request)
            self.assertEqual(os.listdir(self.root), ["volume-fixture"])

    def project_fixture(self):
        guard = host.RootProject.__new__(host.RootProject)
        guard.path = self.path
        guard.number = 12345
        guard.limit = 4321
        guard.ilimit = 321
        guard.filesystem = "fs"
        guard.grant = {"backend_id": f"fs:{guard.number}:{os.stat(self.path).st_ino}"}
        return guard

    def test_unlinked_file_external_project_usage_or_soft_limit_blocks(self):
        guard = self.project_fixture()
        tree = host.scan_tree(self.path)
        q = host.Quota(hard=guard.limit, ihard=guard.ilimit, space=tree["allocated_bytes"], inodes=tree["entry_count"])
        guard.quota = mock.Mock(return_value=q)
        guard.verify(tree)
        for field in ("hard", "ihard", "space", "inodes", "soft", "isoft"):
            with self.subTest(field=field):
                setattr(q, field, getattr(q, field) + 1)
                with self.assertRaises(ValueError):
                    guard.verify(tree)
                setattr(q, field, getattr(q, field) - 1)
        guard.quota.assert_called_with()

    def test_failed_empty_project_removal_restores_inode_and_limits_under_lock(self):
        os.unlink(self.path + "/data")
        guard = self.project_fixture()
        original = os.lstat(self.path)
        guard.check_entry = mock.Mock()
        q = host.Quota(hard=guard.limit, ihard=guard.ilimit, space=original.st_blocks * 512, inodes=1)
        private = self.temporary.name + "/private"
        def quota(limits=None):
            if limits is not None:
                self.assertTrue(os.path.isdir(private))
                self.assertFalse(os.path.lexists(self.path))
                q.hard, q.ihard = limits
            return q
        guard.quota = quota
        with mock.patch.object(host, "control_lock", return_value=host.contextlib.nullcontext()) as lock:
            with mock.patch.object(host.os, "rmdir", side_effect=OSError("injected")):
                with self.assertRaisesRegex(OSError, "injected"):
                    guard.finish_empty(private)
            lock.assert_called_once_with("grant.lock")
        self.assertTrue(os.path.samestat(original, os.lstat(self.path)))
        self.assertFalse(os.path.lexists(private))
        self.assertEqual((q.hard, q.ihard), (guard.limit, guard.ilimit))

    def test_absence_requires_cleared_block_inode_limits_and_usage(self):
        guard = self.project_fixture()
        q = host.Quota()
        guard.quota = mock.Mock(return_value=q)
        with self.assertRaises(ValueError):
            guard.verify_absent()
        guard.path += "-absent"
        guard.verify_absent()
        for field in ("hard", "ihard", "space", "inodes", "soft", "isoft"):
            with self.subTest(field=field):
                setattr(q, field, 1)
                with self.assertRaises(ValueError):
                    guard.verify_absent()
                setattr(q, field, 0)

    def test_mount_and_fd_aliases_from_other_namespaces(self):
        # Exercise the real /proc parser using a complete synthetic process.
        process = self.root + "/proc/123"
        os.makedirs(process + "/ns")
        os.mkdir(process + "/fd")
        os.mkdir(self.root + "/proc/self")
        pathlib.Path(self.root + "/proc/self/mountinfo").write_text("1 0 8:1 / " + self.root + " rw - ext4 /dev/test rw\n")
        pathlib.Path(process + "/ns/mnt").touch()
        pathlib.Path(process + "/mountinfo").write_text("1 0 8:1 " + self.path + " /app rw - ext4 /dev/test rw\n")
        os.symlink(self.path + "/data", process + "/fd/7")
        # The saved original function is independent of the mocked public name.
        original = self.real_active_users
        self.assertEqual(original([self.path], self.root + "/proc"), ["mounted_volume", "open_file"])
        pathlib.Path(process + "/mountinfo").write_text("1 0 8:1 /volume-fixture /app rw - ext4 /dev/test rw\n")
        self.assertEqual(original([self.path], self.root + "/proc"), ["mounted_volume", "open_file"])


RetirementHostTest.real_active_users = staticmethod(host.active_users)

if __name__ == "__main__":
    unittest.main()
