import copy
import json
import unittest
from unittest.mock import Mock
from uuid import UUID

from scripts import passive_asn_trial_journal as journal
from scripts.provision_observation_worker_database import ProvisionError


def uid(value):
    return str(UUID(int=value))


class JournalTest(unittest.TestCase):
    def setUp(self):
        self.inventory = Mock()
        self.inventory.namespace = "trial-system"
        self.inventory.enrollment = {"clusterUID": uid(1), "namespaceUID": uid(2)}
        self.inventory.provision.binding = "1" * 64
        self.inventory.objects = [{"kind": "Role", "metadata": {"name": "test"}}]
        self.inventory.provision.get.side_effect = lambda *_args, **_kwargs: copy.deepcopy(self.live)
        self.inventory.provision.kube.side_effect = self.kube
        self.journal = journal.TrialJournal(self.inventory, "1234567/1")
        self.live = None
        self.lose_create = False
        self.lose_close = False

    def kube(self, *args, body=None):
        data = json.loads(args[5] if args[0] == "patch" else body)
        if args == ("create", "-f", "-", "-o", "json"):
            if self.live is not None:
                raise ProvisionError("journal already exists")
            self.live = data
            self.live["metadata"].update(uid=uid(3), resourceVersion="9")
            if self.lose_create:
                raise ProvisionError("lost readback")
            return json.dumps(self.live)
        if args[0] == "patch":
            self.assertEqual(args[:5], ("patch", "configmap", journal.NAME, "--type=json", "-p"))
            self.assertEqual(args[6:], ("-o", "json"))
            self.assertEqual(data, [
                {"op": "test", "path": "/metadata/uid", "value": uid(3)},
                {"op": "test", "path": "/metadata/resourceVersion", "value": "9"},
                {"op": "test", "path": journal.STATE_PATH, "value": "open"},
                {"op": "replace", "path": journal.STATE_PATH, "value": "closed"},
            ])
            self.live["metadata"]["annotations"][journal.STATE] = "closed"
            self.live["metadata"]["resourceVersion"] = "10"
            if self.lose_close:
                raise ProvisionError("lost CAS response")
            return json.dumps(self.live)
        self.assertEqual(args, ("delete", "--raw",
                                "/api/v1/namespaces/trial-system/configmaps/" + journal.NAME, "-f", "-"))
        self.assertEqual(data, {"apiVersion": "v1", "kind": "DeleteOptions",
                                "preconditions": {"uid": uid(3), "resourceVersion": "10"}})
        self.live = None

    def test_singleton_create_and_exact_cas_clear(self):
        self.assertIsNone(self.journal.current())
        expected = self.journal.arm(uid(4))
        self.assertEqual(self.journal.current(), expected)
        self.assertEqual(expected[0]["secretUID"], uid(4))
        contender = journal.TrialJournal(self.inventory, "1234567/2")
        with self.assertRaisesRegex(ProvisionError, "already exists"):
            contender.arm(uid(4))
        with self.assertRaisesRegex(ProvisionError, "recovery identity"):
            contender.current()
        with self.assertRaisesRegex(ProvisionError, "closed before release"):
            self.journal.clear(expected)
        closed = self.journal.close(expected)
        with self.assertRaisesRegex(ProvisionError, "journal changed"):
            self.journal.require_open(expected)
        self.assertEqual(self.journal.close(closed), closed)
        self.journal.clear(closed)
        self.assertIsNone(self.journal.current())

    def test_lost_create_reply_is_recoverable_only_by_the_exact_attempt(self):
        self.lose_create = True
        with self.assertRaisesRegex(ProvisionError, "lost readback"):
            self.journal.arm(uid(4))
        expected = journal.TrialJournal(self.inventory, "1234567/1").current()
        self.assertEqual(expected[0]["runAttempt"], "1234567/1")
        self.assertEqual(expected[0]["secretUID"], uid(4))
        self.inventory.objects[0]["metadata"]["name"] = "changed"
        with self.assertRaisesRegex(ProvisionError, "recovery identity"):
            journal.TrialJournal(self.inventory, "1234567/1").current()

    def test_drift_never_issues_delete(self):
        expected = self.journal.arm(uid(4))
        self.live["metadata"]["resourceVersion"] = "10"
        with self.assertRaisesRegex(ProvisionError, "journal changed"):
            self.journal.clear(expected)
        self.assertEqual(self.inventory.provision.kube.call_count, 1)

    def test_lost_close_reply_leaves_a_recoverable_closed_journal(self):
        expected = self.journal.arm(uid(4))
        self.lose_close = True
        with self.assertRaisesRegex(ProvisionError, "lost CAS response"):
            self.journal.close(expected)
        recovered = journal.TrialJournal(self.inventory, "1234567/1")
        closed = recovered.current()
        self.assertEqual(recovered.close(closed), closed)
        self.assertEqual(closed[1]["phase"], "closed")
        recovered.clear(closed)

    def test_refuses_invalid_run_secret_and_mutable_object(self):
        for attempt in ("12", "0/1", "12/01", "12/1\n"):
            with self.subTest(attempt=attempt), self.assertRaises(ProvisionError):
                journal.TrialJournal(self.inventory, attempt)
        with self.assertRaisesRegex(ProvisionError, "credential incarnation"):
            self.journal.arm("not-a-uid")
        self.inventory.provision.kube.assert_not_called()
        self.journal.arm(uid(4))
        self.live["immutable"] = False
        with self.assertRaisesRegex(ProvisionError, "recovery identity"):
            self.journal.current()
