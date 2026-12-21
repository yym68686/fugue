"""Exercise post-retention handoffs with an isolated issuer and no production tasks."""
from copy import deepcopy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import edge_host_checkpoint as cp
from scripts import edge_host_enrollment as enrollment

TEST_ENVIRONMENT = "unit"


class Fixture(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.private = enrollment.invoke("openssl", "genpkey", "-algorithm", "ed25519")
        cls.public = enrollment.invoke("openssl", "pkey", "-pubout", "-outform", "DER", data=cls.private)

    def setUp(self):
        self.repo = "owner/example"
        self.machine = "edge-a"
        self.exit = "a" * 40
        self.head = "b" * 40
        self.origin = dict(machine=self.machine, action="detach", head=self.exit, task="fence")
        self.latest = dict(machine=self.machine, action="resume-host", head=self.head,
                           detachment=self.exit, selected={"state": "committed"})
        self.baseline = self.intent("1" * 40, 21)
        self.target = self.intent("2" * 40, 22)
        self.payload = b"isolated linux archive"
        self.history = self.open()
        with patch.object(enrollment, "download_receipt", return_value=self.origin):
            self.history.receipt(self.exit, "71")
        for release in (self.baseline, self.target):
            with tempfile.TemporaryDirectory() as tmp:
                self.fixture(release, Path(tmp))
                enrollment.package(Path(tmp), release["revision"])
                self.history.remember_package(release, Path(tmp))
        self.sealed = self.history.seal(self.latest, self.head, "72", self.private)

    def intent(self, revision, run):
        return dict(machine=self.machine, detachment=self.exit, action=self.latest["action"],
                    revision=revision, run=run, attempt=1)

    def fixture(self, release, work):
        raw = json.dumps(dict(arch="amd64", revision=release["revision"],
                              schema="fugue.edge-host-package/v1"), indent=2).encode()
        release.update(manifest=enrollment.digest(raw), archive=enrollment.digest(self.payload))
        (work / "revision").write_text(release["revision"] + "\n")
        (work / "manifest.json").write_bytes(raw)
        (work / "verified-manifest.sha256").write_text(release["manifest"] + "\n")
        (work / "edge-host-linux-amd64.tar.gz").write_bytes(self.payload)
        (work / "package.sha256").write_text(
            release["manifest"] + "  manifest.json\n" +
            release["archive"] + "  edge-host-linux-amd64.tar.gz\n")

    def open(self, saved=None):
        return cp.History(self.repo, self.machine, self.exit, saved, self.public)


class Checkpoint(Fixture):
    def test_original_and_live_receipts_survive_expiry_but_still_require_successful_runs(self):
        history = self.open(self.sealed)
        with patch.object(enrollment, "download_receipt", side_effect=AssertionError("expired")), \
                patch.object(enrollment, "publication", return_value="71") as publication, \
                patch.object(enrollment, "last_edit", return_value=self.head):
            self.assertEqual(enrollment.previous_receipt(self.repo, self.exit, history), self.origin)
            publication.return_value = "72"
            self.assertEqual(enrollment.published_receipt(self.repo, self.head, enrollment.HOSTS, history),
                             (self.head, self.latest))
            publication.return_value = "73"
            with self.assertRaisesRegex(ValueError, "source run"):
                enrollment.previous_receipt(self.repo, self.exit, history)
            publication.return_value = None
            with self.assertRaisesRegex(ValueError, "missing successful"):
                enrollment.previous_receipt(self.repo, self.exit, history)
        with patch.object(enrollment, "download_receipt", return_value=self.latest) as fetch:
            self.assertEqual(self.open().receipt(self.head, "72"), self.latest)
            fetch.assert_called_once_with(self.repo, self.head, "72")

    def test_checkpoint_is_bound_to_issuer_repository_machine_exit_and_contents(self):
        bad = deepcopy(self.sealed)
        bad["record"]["receipts"][self.head]["receipt"]["selected"]["state"] = "restored"
        other_private = enrollment.invoke("openssl", "genpkey", "-algorithm", "ed25519")
        other = enrollment.invoke("openssl", "pkey", "-pubout", "-outform", "DER", data=other_private)
        for repo, machine, anchor, data, key in (
            ("different/repo", self.machine, self.exit, self.sealed, self.public),
            (self.repo, "edge-b", self.exit, self.sealed, self.public),
            (self.repo, self.machine, self.head, self.sealed, self.public),
            (self.repo, self.machine, self.exit, bad, self.public),
            (self.repo, self.machine, self.exit, self.sealed, other),
        ):
            with self.subTest(repo=repo, machine=machine, anchor=anchor), self.assertRaises(ValueError):
                cp.History(repo, machine, anchor, data, key)

    def test_current_registration_cannot_replace_exit_or_grow_a_chain(self):
        history = self.open(self.sealed)
        with tempfile.TemporaryDirectory() as tmp:
            self.fixture(self.target, Path(tmp))
            history.remember_package(self.target, Path(tmp))
        later = dict(self.latest, head="c" * 40)
        with self.assertRaisesRegex(ValueError, "exit receipt"):
            history.seal(later, later["head"], "73", self.private)
        history.receipt(self.exit, "71")
        signed = history.seal(later, later["head"], "73", self.private)
        self.assertEqual(set(signed["record"]["receipts"]), {self.exit, later["head"]})
        self.assertEqual(set(signed["record"]["packages"]), {self.target["revision"]})
        with self.assertRaisesRegex(ValueError, "operation"):
            history.seal(self.latest, later["head"], "73", self.private)

    def test_retained_proof_still_checks_source_attempt_and_release_bytes(self):
        saved = self.open(self.sealed)
        real = enrollment.invoke
        payload = self.payload

        def downloaded(*args, **kwargs):
            if args[0] == "git":
                self.assertEqual(args[1:3], ("merge-base", "--is-ancestor"))
                return b""
            if args[0] != "gh":
                return real(*args, **kwargs)
            self.assertEqual(args[1:3], ("release", "download"))
            self.assertEqual(args[3], "edge-host-" + source["head_sha"])
            self.assertEqual(args[4:6], ("--repo", self.repo))
            self.assertEqual(args[6:9], ("--pattern", "edge-host-linux-amd64.tar.gz", "--dir"))
            (Path(args[9]) / args[7]).write_bytes(payload)
            return b""

        source = dict(event="push", head_branch="main", path=".github/workflows/ci.yml",
                      conclusion="success", head_repository={"full_name": self.repo})

        def load(d):
            with tempfile.TemporaryDirectory() as name, patch.object(enrollment, "gh", return_value=source), \
                    patch.object(enrollment, "invoke", side_effect=downloaded):
                return enrollment.qualified(d, Path(name), self.repo, saved)[0]

        for d in (self.baseline, self.target):
            source["head_sha"] = d["revision"]
            self.assertEqual(load(d)["revision"], d["revision"])
        self.assertEqual(saved.packages, self.sealed["record"]["packages"])
        for delta in (dict(attempt=2), dict(run=73), dict(manifest="0"*64), dict(archive="1"*64)):
            with self.subTest(delta=delta), self.assertRaises(ValueError):
                load(dict(self.target, **delta))
        payload = b"changed"
        with self.assertRaisesRegex(ValueError, "checksum"):
            load(self.target)
        source["conclusion"] = "failure"
        with self.assertRaisesRegex(ValueError, "source run"):
            load(self.target)

    def test_new_revision_requires_original_qualification(self):
        release = self.intent("3" * 40, 23)
        history = self.open(self.sealed)
        with tempfile.TemporaryDirectory() as name:
            self.assertFalse(history.restore_package(release, Path(name)))
            self.assertEqual(list(Path(name).iterdir()), [])

    def test_first_exit_uses_its_own_registration_and_no_stale_record(self):
        history = self.open()
        with tempfile.TemporaryDirectory() as tmp:
            self.fixture(self.baseline, Path(tmp))
            history.remember_package(self.baseline, Path(tmp))
        sealed = history.seal(self.origin, self.exit, "71", self.private)
        self.assertEqual(set(sealed["record"]["receipts"]), {self.exit})
        self.assertEqual(self.open(sealed).receipt(self.exit, "71"), self.origin)

    def test_multicommit_checkout_uses_the_receipt_of_the_pushed_head(self):
        history = self.open(self.sealed)
        with patch.object(enrollment, "last_edit", return_value=self.exit), \
                patch.object(enrollment, "invoke", return_value=(self.head+"\n").encode()), \
                patch.object(enrollment, "publication", side_effect=[None, "72"]), \
                patch.object(enrollment, "download_receipt", side_effect=AssertionError("expired")):
            self.assertEqual(enrollment.published_receipt(self.repo, self.head, enrollment.HOSTS, history),
                             (self.head, self.latest))


class HostInventory(Fixture):
    def setUp(self):
        super().setUp()
        self.enterContext(patch.object(cp, "issuer", return_value=self.public))
        self.row = dict(state="held", runtime="unknown", machine=self.machine, nodeUID="uid-a",
                        node="member", group="group", bootID="cluster-boot", next="observe_after_recovery")
        self.origin.update(boot="cluster-boot", original=dict(edge_id="member", edge_group_id="group"))
        current = dict(engine="haproxy", revision=self.target["revision"], generation=3,
                       manifest=self.target["manifest"], configuration="3" * 64)
        live = dict(role="edge", machine=self.machine, boot="host-boot", invocation="new-instance", current=current)
        self.latest.update(boot="host-boot", public={"at": 12345}, selected=dict(state="committed", live=live))
        self.enterContext(patch.object(cp, "exit_declaration", return_value=dict(
            machine=self.machine, nodeUID="uid-a", bootHash=enrollment.digest(b"cluster-boot"), action="detach")))

    def stored(self):
        saved = self.history.seal(self.latest, self.head, "72", self.private)
        return dict(kind="ConfigMap", metadata=cp.metadata("ns", self.machine),
                    data={"checkpoint.json": json.dumps(saved)})

    def test_inventory_reports_only_signed_history_and_keeps_cluster_fenced(self):
        proof = self.stored()
        other = dict(self.row, machine="other")
        active = dict(self.row, state="mixed", runtime="cluster")
        snapshot = {"nodes": [self.row, other, active]}
        original = self.row.copy()
        with patch.object(cp.transport, "kubectl") as kubectl:
            cp.report_history(snapshot, "ns", self.repo, lambda *args: [proof])
            kubectl.assert_not_called()
        summary = self.row.pop("lastHostObservation")
        self.assertEqual(summary, dict(head=self.head, run="72", action="resume-host", observedAtUnix=12345,
                                      bootID="host-boot", invocation="new-instance", engine="haproxy",
                                      revision=self.target["revision"], generation=3))
        self.assertEqual(self.row, original, "historical evidence changed current ownership or scheduling")
        self.assertNotIn("lastHostObservation", other)
        self.assertNotIn("lastHostObservation", active)
        self.assertNotIn("checkpoint", snapshot, "an ordinary report must not carry a handoff receipt")

    def test_withdrawn_verification_reports_counts_for_the_same_process_only(self):
        selected = self.latest["selected"]
        activity = dict(invocation="new-instance", draining=True, tcp=1, quic=0, requests=2)
        inspection = dict(head=self.head, action="inspect-fence", result=dict(
            state="isolated", observed=selected, activity=activity))
        self.latest.update(action="verify-host", public=dict(at=12345, announcement=""),
                           leases=dict(selection_gone=12345, advertisement_expires=12406, dns_expires=15946),
                           receipts=[inspection])
        for count in (1, 0):
            activity.update(tcp=count, requests=2*count)
            row = self.row.copy()
            cp.report_history({"nodes": [row]}, "ns", self.repo, lambda *args: [self.stored()])
            self.assertEqual(row["lastHostObservation"]["withdrawal"], dict(
                idle=count == 0, tcp=count, quic=0, requests=2*count, discoveryExpiresAtUnix=15946))
            self.assertEqual(row["state"], "held")
        activity["invocation"] = "previous-listener"
        cp.report_history({"nodes": [self.row]}, "ns", self.repo, lambda *args: [self.stored()])
        self.assertNotIn("lastHostObservation", self.row)
        self.assertEqual(self.row["hostEvidence"], "unverified")

    def test_tampering_identity_change_and_missing_evidence_cannot_assert_a_runtime(self):
        saved = self.stored()
        forged = deepcopy(saved)
        forged["data"]["checkpoint.json"] = forged["data"]["checkpoint.json"].replace("haproxy", "worker")
        self.latest.update(action="return-cluster")
        for name, changes, proof in [
                ("different issuer contents", {}, forged),
                ("different Node", {"nodeUID": "new"}, saved),
                ("rebooted cluster", {"bootID": "rejoined"}, saved),
                ("changed group", {"group": "new"}, saved),
                ("return requested", {}, self.stored())]:
            with self.subTest(name):
                row = dict(self.row, **changes)
                cp.report_history({"nodes": [row]}, "ns", self.repo, lambda *args: [proof])
                self.assertNotIn("lastHostObservation", row)
                self.assertEqual((row["state"], row["runtime"]), ("held", "unknown"))

        def denied(*args):
            raise ValueError("unavailable")

        cp.report_history({"nodes": [self.row]}, "ns", self.repo, denied)
        self.assertEqual(self.row["hostEvidence"], "unavailable")
        self.assertNotIn("lastHostObservation", self.row)


class ClusterCopy(Fixture):
    def setUp(self):
        super().setUp()
        self.cluster = None
        self.writes = []
        self.main = self.head
        self.enterContext(patch.object(cp, "issuer", return_value=self.public))
        self.enterContext(patch.object(cp.transport, "kubectl", self.kubectl))
        real = enrollment.invoke

        def git(*args, **kwargs):
            if args[:2] == ("git", "ls-remote"):
                return (self.main + "\trefs/heads/main\n").encode()
            if args[:2] == ("git", "merge-base"):
                self.assertEqual(args[2], "--is-ancestor")
                return b""
            return real(*args, **kwargs)
        self.enterContext(patch.object(enrollment, "invoke", side_effect=git))

    def kubectl(self, *args, body=None):
        if args[0] == "get":
            self.assertEqual(args[1], "configmap")
            return deepcopy(self.cluster)
        self.assertIn(args[0], ("create", "replace"))
        obj = json.loads(body)
        self.assertEqual(obj["metadata"]["namespace"], "ns")
        if self.cluster:
            self.assertEqual(obj["metadata"]["resourceVersion"], self.cluster["metadata"]["resourceVersion"])
            self.assertEqual(obj["metadata"]["uid"], self.cluster["metadata"]["uid"])
        obj["metadata"].update(uid="existing", resourceVersion=str(len(self.writes) + 1))
        self.cluster = obj
        self.writes.append(args[0])
        return deepcopy(obj)

    def keep(self):
        cp.persist("ns", self.target, self.repo, self.head, "72", self.sealed, self.latest)

    def test_readback_and_compare_and_swap_on_one_object_per_machine(self):
        self.assertIsNone(cp.retained("ns", self.target, self.repo))
        self.keep()
        self.keep()
        self.assertEqual(self.writes, ["create"])
        self.assertEqual(cp.retained("ns", self.target, self.repo), self.sealed)
        self.assertIsNone(cp.retained("ns", dict(self.target, detachment="d"*40), self.repo))
        self.main = "c"*40
        latest = dict(self.latest, head=self.main)
        signed = self.history.seal(latest, self.main, "73", self.private)
        cp.persist("ns", self.target, self.repo, self.main, "73", signed, latest)
        self.assertEqual(self.writes, ["create", "replace"])
        self.assertEqual(cp.retained("ns", self.target, self.repo), signed)

    def test_foreign_or_superseded_record_is_never_overwritten(self):
        self.main = "d" * 40
        with self.assertRaisesRegex(ValueError, "superseded"):
            self.keep()
        self.assertEqual(self.writes, [])
        self.main = self.head
        self.keep()
        self.cluster["metadata"]["labels"] = {"other": "controller"}
        with self.assertRaisesRegex(ValueError, "foreign"):
            self.keep()
        self.assertEqual(self.writes, ["create"])

    def test_readback_is_required_and_wrong_receipts_never_write(self):
        changed = dict(self.latest, selected={"state": "other"})
        with self.assertRaisesRegex(ValueError, "operation"):
            cp.persist("ns", self.target, self.repo, self.head, "72", self.sealed, changed)
        self.assertEqual(self.writes, [])
        with patch.object(cp, "current", return_value=(None, None)), self.assertRaisesRegex(ValueError, "readback"):
            self.keep()
        self.assertEqual(self.writes, ["create"])
        self.keep()
        self.assertEqual(self.writes, ["create"])
