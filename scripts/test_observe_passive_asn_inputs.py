import copy
import json
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, call, patch

from scripts import observe_passive_asn_inputs as observation
from scripts.provision_observation_worker_database import ProvisionError


RELEASE = {"schema": observation.SCHEMA, "revision": "a" * 40, "imageDigest": "sha256:" + "b" * 64, "request": 2}


class FakeCluster:
    def __init__(self):
        self.workload = observation.load_release(RELEASE)
        self.projection = {"owner": "api", "inventory": 100, "mapping": 101,
                           "routeAuthority": "active-epoch", "routeGeneration": 5, "mappingAuthorityPresent": True,
                           "inventoryFresh": True, "mappingFresh": True}
        self.primary = ("primary-0", "primary-uid")
        self.renewal = datetime.now(timezone.utc) - timedelta(seconds=2)
        self.lease = {"metadata": {"uid": "lease-uid"},
                      "spec": {"holderIdentity": "controller-0", "leaseTransitions": 3,
                               "leaseDurationSeconds": 15, "renewTime": self.renewal.isoformat()}}
        self.live = ("deployment-uid", 17, [("controller-0", "pod-0"), ("controller-1", "pod-1")])
        self.pods = {
            name: {"metadata": {"uid": uid},
                   "status": {"containerStatuses": [{"name": "controller", "ready": True,
                                                    "imageID": "containerd://" + self.workload["image"]}]}}
            for name, uid in self.live[2]
        }
        self.provision = Mock()
        self.provision.get.side_effect = lambda kind, name: self.lease if kind == "lease" else self.pods[name]
        self.provision.find_primary.side_effect = lambda: self.primary
        self.provision.identity_sql.return_value = "SELECT 1;"
        self.provision.sql.side_effect = self.sql
        self.provision.kube.return_value = json.dumps({"kind": "APIGroupList", "groups": []})

    def sql(self, primary, query):
        if primary != "primary-0" or "REPEATABLE READ READ ONLY" not in query:
            raise AssertionError("wrong primary or write-capable transaction")
        if "SELECT 1;" not in query or "statement_timeout" not in query:
            raise AssertionError("query must verify the primary and set a deadline")
        return "1\n" + json.dumps(self.projection)

    def advance(self, seconds):
        if seconds != 24:
            raise AssertionError("incorrect sampling interval")
        self.projection.update(inventory=115, mapping=116)
        self.lease["spec"]["renewTime"] = (self.renewal + timedelta(seconds=1)).isoformat()

    def verify(self, wait):
        with patch.object(observation, "verify_workload", side_effect=lambda *_a, **_kw: self.live):
            return observation.verify(self.provision, self.workload, wait=wait)


class InputObservationTest(unittest.TestCase):
    def test_pins_only_the_controller_repository(self):
        self.assertEqual(observation.load_release(RELEASE)["image"],
                         observation.REPOSITORY + "@" + RELEASE["imageDigest"])
        for bad in (None, {**RELEASE, "image": "other.invalid/example"},
                    {**RELEASE, "revision": "main"}, {**RELEASE, "imageDigest": "latest"},
                    {**RELEASE, "request": True}, {**RELEASE, "request": 0}):
            with self.subTest(bad=bad), self.assertRaises(ProvisionError):
                observation.load_release(bad)

    def test_requires_publisher_and_leader_election(self):
        cluster = FakeCluster()
        names = ("FUGUE_CONTROLLER_LEADER_ELECTION_ENABLED", "FUGUE_CONTROLLER_PASSIVE_ASN_INPUT_PUBLISHER")
        template = {"spec": {"containers": [{"name": "controller",
                                            "env": [{"name": n, "value": "true"} for n in names]}]}}
        observation.check_enabled(template, cluster.workload)
        for index in range(2):
            disabled = copy.deepcopy(template)
            disabled["spec"]["containers"][0]["env"][index]["value"] = "false"
            with self.assertRaises(ProvisionError):
                observation.check_enabled(disabled, cluster.workload)

    def test_success_returns_metadata_not_live_identities_or_data(self):
        for mode in ("active-epoch", "legacy"):
            with self.subTest(mode=mode):
                cluster = FakeCluster()
                cluster.projection["routeAuthority"] = mode
                self.assertEqual(cluster.verify(cluster.advance),
                                 {"schema": observation.SCHEMA, "controller": cluster.workload,
                                  "generation": 17, "readyPods": 2, "owner": "api",
                                  "routeAuthority": mode, "routeGeneration": 5,
                                  "inventoryObservedAtUnix": 115, "mappingObservedAtUnix": 116,
                                  "podCertificateRequestDiscovery": "not-advertised"})
                self.assertEqual(cluster.provision.sql.call_count, 2)

    def test_certificate_discovery_is_read_only_and_distinguishes_absence_from_failure(self):
        group = observation.CERTIFICATE_API
        groups = {"kind": "APIGroupList", "groups": [
            {"name": "certificates.k8s.io", "versions": [{"groupVersion": group}]},
        ]}
        resource = {"name": "podcertificaterequests", "kind": "PodCertificateRequest",
                    "namespaced": True, "verbs": ["get", "create"]}
        for resources, expected in (([], "not-advertised"), ([resource], "advertised"),
                                    ([{**resource, "verbs": ["get"]}], "unknown"),
                                    ([resource, resource], "unknown")):
            with self.subTest(resources=resources):
                kube = Mock()
                kube.kube.side_effect = [json.dumps(groups), json.dumps({
                    "kind": "APIResourceList", "groupVersion": group, "resources": resources,
                })]
                self.assertEqual(observation.certificate_api_discovery(kube), expected)
                self.assertEqual(kube.kube.call_args_list,
                                 [call("get", "--raw", "/apis"), call("get", "--raw", "/apis/" + group)])
        for failure in (ProvisionError("discovery refused"), "{}"):
            with self.subTest(failure=failure):
                kube = Mock()
                kube.kube.side_effect = [json.dumps(groups), failure]
                self.assertEqual(observation.certificate_api_discovery(kube), "unknown")

    def test_wrong_image_or_lease_refused_before_reading_database(self):
        for failure in ("image", "expired", "foreign"):
            with self.subTest(failure=failure):
                cluster = FakeCluster()
                if failure == "image":
                    cluster.pods["controller-1"]["status"]["containerStatuses"][0]["imageID"] = "sha256:" + "c" * 64
                elif failure == "expired":
                    cluster.lease["spec"]["renewTime"] = (cluster.renewal - timedelta(minutes=1)).isoformat()
                else:
                    cluster.lease["spec"]["holderIdentity"] = "foreign"
                with self.assertRaises(ProvisionError):
                    cluster.verify(cluster.advance)
                cluster.provision.sql.assert_not_called()

    def test_requires_both_fresh_projections_with_api_still_owning(self):
        for key, value in (("owner", "worker"), ("inventory", None), ("mapping", None),
                           ("inventoryFresh", False), ("mappingFresh", False)):
            with self.subTest(key=key):
                cluster = FakeCluster()
                cluster.projection[key] = value
                with self.assertRaises(ProvisionError):
                    cluster.verify(cluster.advance)
                self.assertEqual(cluster.provision.sql.call_count, 1)

    def test_reports_fixed_failure_categories_without_source_data(self):
        cluster = FakeCluster()
        cluster.projection.update(owner="unexpected-private-owner", mapping=None,
                                  routeAuthority="unexpected-private-authority", inventoryFresh=False)
        with self.assertRaises(ProvisionError) as err:
            cluster.verify(cluster.advance)
        self.assertEqual(str(err.exception), "ownership is not API; inventory source authority absent; "
                         "inventory projection stale or authority binding invalid; mapping projection absent")

    def test_refuses_route_authority_or_generation_changes(self):
        for key, value in (("routeAuthority", "legacy"), ("routeGeneration", 6)):
            with self.subTest(key=key):
                cluster = FakeCluster()

                def wait(seconds):
                    cluster.advance(seconds)
                    cluster.projection[key] = value

                with self.assertRaisesRegex(ProvisionError, "route authority or generation changed"):
                    cluster.verify(wait)

    def test_refuses_replacement_stalled_lease_or_stalled_projection(self):
        for failure in ("primary", "lease", "lease-stalled", "pod", "inventory", "mapping"):
            with self.subTest(failure=failure):
                cluster = FakeCluster()

                def wait(seconds):
                    cluster.advance(seconds)
                    if failure == "primary":
                        cluster.primary = ("primary-0", "other-uid")
                    elif failure == "lease":
                        cluster.lease["metadata"]["uid"] = "new-lease-uid"
                    elif failure == "lease-stalled":
                        cluster.lease["spec"]["renewTime"] = cluster.renewal.isoformat()
                    elif failure == "pod":
                        cluster.pods["controller-1"]["metadata"]["uid"] = "replacement-pod"
                    else:
                        cluster.projection[failure] = 100

                with self.assertRaises(ProvisionError):
                    cluster.verify(wait)


if __name__ == "__main__":
    unittest.main()
