import unittest

from scripts.measure_public_ingress_recovery import SiteMeasurement, targets


class MeasurementTests(unittest.TestCase):
    def samples(self, start, outcomes):
        return [{"started_ns": (start + i) * 1_000_000, "finished_ns": (start + i + duration) * 1_000_000,
                 "status": status, "fingerprint": pin} for i, (duration, status, pin) in enumerate(outcomes)]

    def test_single_site_bound_includes_probe_gap_and_last_path(self):
        site = SiteMeasurement({"old", "new"}, mode="recovery")
        healthy = [(5, 200, "old")] * 4
        self.assertIsNone(site.observe(self.samples(1000, healthy)))
        self.assertIsNone(site.observe(self.samples(2000, [*healthy[:3], (900, None, None)])))
        self.assertIsNone(site.observe(self.samples(3000, [*healthy[:3], (20, 200, "unapproved")])))
        elapsed = site.observe(self.samples(4500, [(5, 200, "new")] * 3 + [(25, 200, "new")]))
        self.assertEqual(elapsed, 3528)
        self.assertTrue(site.finish(4.55, True, elapsed)["within_10_seconds"])

    def test_missing_fault_or_unhealthy_start_is_not_success(self):
        for status, result in ((200, "fault_not_observed"), (503, "invalid_baseline")):
            site = SiteMeasurement({"cert"}, mode="recovery")
            site.observe(self.samples(100, [(5, status, "cert")] * 4))
            self.assertEqual(site.finish(20, True)["result"], result)

    def test_rotation_requires_successor_and_never_forgets_an_interruption(self):
        site = SiteMeasurement({"old", "new"}, mode="rotation", successor="new")
        site.observe(self.samples(1000, [(5, 200, "old")] * 4))
        self.assertEqual(site.finish(20, False)["result"], "successor_not_observed_on_all_paths")
        self.assertEqual(site.finish(20, True)["result"], "no_interruption_observed")
        site.observe(self.samples(2000, [(5, 200, "new")] * 3 + [(11, 503, "new")]))
        site.observe(self.samples(3000, [(5, 200, "new")] * 4))
        self.assertEqual(site.finish(20, True)["result"], "interruption_observed")

    def test_rotation_started_after_any_endpoint_rotated_is_invalid(self):
        site = SiteMeasurement({"old", "new"}, mode="rotation", successor="new")
        site.observe(self.samples(1000, [(5, 200, "old")] * 3 + [(5, 200, "new")]))
        self.assertEqual(site.finish(20, True)["result"], "invalid_baseline")

    def test_all_hosts_are_measured_at_all_addresses(self):
        self.assertEqual(len(targets({"probe_host": "api.fixture.test", "probe_path": "/healthz",
                                      "additional_probes": [{"host": "console.fixture.test", "path": "/"}],
                                      "edge_addresses": ["192.0.2.5", "192.0.2.6"]})), 4)

    def test_baseline_is_neither_rotation_evidence_nor_a_recovery_trial(self):
        site = SiteMeasurement({"cert"}, mode="baseline")
        site.observe(self.samples(1000, [(5, 200, "cert")] * 4))
        self.assertEqual(site.finish(5, False)["result"], "baseline_healthy")
        self.assertIsNone(site.finish(5, False)["within_10_seconds"])
        site.observe(self.samples(2000, [(5, 200, "other")] * 4))
        self.assertEqual(site.finish(5, False)["result"], "interruption_observed")


if __name__ == "__main__":
    unittest.main()
