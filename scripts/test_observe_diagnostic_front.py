from copy import deepcopy
import unittest
from unittest.mock import patch

from scripts import observe_diagnostic_front as diagnostic
from scripts.test_observe_front_candidate import fixture


class DiagnosticObservationTests(unittest.TestCase):
    def test_exact_front_runtime_and_route_are_checked_on_every_sample(self):
        config = fixture()
        image = "sha256:" + "a" * 64
        old = {"metadata": {"uid": "old"}, "spec": {}, "status": {"podIP": "10.0.0.1"}}
        candidate = {"metadata": {"uid": "new"}, "spec": {}, "status": {"podIP": "10.0.0.2", "containerStatuses": [{"name": "diagnostic-renewer", "imageID": "helper"}, {"name": "edge-front", "imageID": "example.test/front@" + image, "containerID": "containerd://one", "restartCount": 0, "state": {"running": {"startedAt": "2026-01-01T00:00:00Z"}}}]}}
        receipt = {"edge": config["node"], "group": config["group"]}
        for fault in (None, "restarted", "changed_route", "changed_activation"):
            changed = deepcopy(candidate)
            changed["status"]["containerStatuses"][1]["containerID"] = "containerd://two"
            with (patch.object(diagnostic.front, "pod", return_value=old),
                  patch.object(diagnostic, "pod", side_effect=[candidate, changed] if fault == "restarted" else [candidate] * 6),
                  patch.object(diagnostic.front, "state", side_effect=lambda _, p: {"generation": 2 if fault == "changed_activation" and p is candidate else 1}),
                  patch.object(diagnostic.front, "proof", side_effect=lambda address, *_: {**receipt, "route": address if fault == "changed_route" else "same"}),
                  patch.object(diagnostic.time, "sleep")):
                if fault:
                    with self.subTest(fault=fault), self.assertRaises(ValueError):
                        diagnostic.observe(config, {}, image)
                else:
                    result = diagnostic.observe(config, {}, image)
                    self.assertFalse(result["authorizes_traffic"])
                    self.assertEqual(len(result["observations"]), config["samples"])
                    self.assertEqual({o["candidate_image"] for o in result["observations"]}, {"example.test/front@" + image})

    def test_cross_pod_comparison_discards_only_a_witnessed_publication_change(self):
        profile = fixture()
        target = profile["probes"][0]
        profile["probes"] = [target]
        old = {"status": {"podIP": "10.0.0.1"}}
        candidate = {"status": {"podIP": "10.0.0.2"}}
        first = {"edge": profile["node"], "group": profile["group"], "version": "one", "digest": "a"}
        next_version = dict(first, version="two", digest="b")
        with patch.object(diagnostic.front, "proof", side_effect=[first, next_version, next_version] + [next_version] * 3) as read:
            observed = diagnostic.front.observe_route_proofs(profile, old, candidate)
            self.assertEqual([call.args[0] for call in read.call_args_list], ["10.0.0.1", "10.0.0.2", "10.0.0.1"] * 2)
        with patch.object(diagnostic.front, "proof", return_value=next_version):
            self.assertEqual(observed, diagnostic.front.observe_route_proofs(profile, old, candidate))
        for name, values in {
                "persistent skew": [first, next_version, first],
                "unrelated version": [first, dict(first, version="third"), next_version],
                "same version changed content": [first, dict(first, digest="other"), dict(first, digest="other")],
                "identity change": [first, next_version, dict(next_version, edge="other-node")],
                "continual change": [first, next_version, next_version] * 3,
        }.items():
            with self.subTest(name=name), patch.object(diagnostic.front, "proof", side_effect=values), self.assertRaises(ValueError):
                diagnostic.front.observe_route_proofs(profile, old, candidate)
