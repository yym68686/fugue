import copy
import unittest
from unittest.mock import Mock, patch

from scripts.verify_observation_identity_standby import (
    COMPONENT, LABELS, ProvisionError, WORKLOAD, exact_component, probe, verify_isolation, verify_template,
)


class ObservationIdentityStandbyTest(unittest.TestCase):
    def setUp(self):
        self.items = {
            "Deployment": {"spec": {"template": {"metadata": {"labels": dict(LABELS)}, "spec": {
                "serviceAccountName": WORKLOAD, "automountServiceAccountToken": False,
                "containers": [{"args": ["issuer", "--deny-all", "--listen=:8443"],
                                "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True}}],
            }}}},
            "NetworkPolicy": {"spec": {"podSelector": {"matchLabels": dict(LABELS)}, "policyTypes": ["Ingress", "Egress"]}},
            "ServiceAccount": {"automountServiceAccountToken": False},
        }

    def test_template_contains_no_service_rbac_or_credentials(self):
        template = self.items["Deployment"]["spec"]["template"]
        verify_template(template, None)
        for field in ("volumes", "initContainers", "ephemeralContainers", "hostNetwork"):
            drift = copy.deepcopy(template)
            drift["spec"][field] = ["unexpected"]
            with self.assertRaises(ProvisionError):
                verify_template(drift, None)
        for field in ("command", "env", "envFrom", "volumeMounts"):
            drift = copy.deepcopy(template)
            drift["spec"]["containers"][0][field] = ["unexpected"]
            with self.assertRaises(ProvisionError):
                verify_template(drift, None)
        drift = copy.deepcopy(template)
        drift["spec"]["containers"][0]["args"].remove("--deny-all")
        with self.assertRaises(ProvisionError):
            verify_template(drift, None)

    def test_isolation_policy_must_deny_in_both_directions(self):
        policy = self.items["NetworkPolicy"]["spec"]
        # Kubernetes does not serialize empty rule arrays; desired and live
        # policy must agree without relaxing either direction.
        self.assertEqual(policy.keys(), {"podSelector", "policyTypes"})
        cluster = Mock()
        cluster.get.side_effect = lambda kind, _: self.items[
            {"networkpolicy": "NetworkPolicy", "serviceaccount": "ServiceAccount"}[kind]]
        verify_isolation(cluster)
        policy["egress"] = [{}]
        with self.assertRaises(ProvisionError):
            verify_isolation(cluster)

    def test_release_receipt_binds_all_revisions_and_registry(self):
        rev, digest = "a" * 40, "sha256:" + "b" * 64
        receipt = {"apiVersion": "release.fugue.dev/v2", "kind": "ImmutableComponentArtifactReceipt",
                   "component": COMPONENT, "sourceSha": rev, "configSha": rev, "ociRevision": rev,
                   "immutableRef": "ghcr.io/yym68686/" + WORKLOAD + "@" + digest, "topDigest": digest}
        self.assertEqual(exact_component(receipt, rev)["image"], receipt["immutableRef"])
        for key in ("sourceSha", "configSha", "ociRevision", "topDigest", "component"):
            with self.assertRaises(ProvisionError):
                exact_component({**receipt, key: "unexpected"}, rev)

    @patch("scripts.verify_observation_identity_standby.http.client.HTTPSConnection")
    def test_readiness_alone_proves_nothing_about_enrollment(self, connection):
        first, second = Mock(status=200), Mock(status=403)
        first.read.return_value = b"deny-all\n"
        second.read.return_value = b"credential request denied\n"
        first.getheader.return_value = second.getheader.return_value = "no-store"
        connection.return_value.getresponse.side_effect = (first, second)
        probe(8443, b"example request")
        second.status = 200
        connection.return_value.getresponse.side_effect = (first, second)
        with self.assertRaises(ProvisionError):
            probe(8443, b"example request")


if __name__ == "__main__":
    unittest.main()
