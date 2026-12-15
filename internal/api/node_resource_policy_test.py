import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import node_resource_policy as policy


class ResourcePolicyTests(unittest.TestCase):
    def setUp(self):
        self.intent = json.loads(Path("../../deploy/environments/production/node-resource-policy/policy.json").read_text())
        self.current = {"max_user_instances": 128, "max_user_watches": 8192}
        self.facts = {"by_uid_upper_bounds": {"0": {"instances_upper_bound": 132, "watches_upper_bound": 3000}}, "unreadable": 0}

    def test_count_live_pod_tasks_once_without_launching_cri(self):
        with tempfile.TemporaryDirectory() as directory, patch("subprocess.run") as run:
            proc = Path(directory)
            for pid, task in enumerate(["a", "b", "a", "c"], 1):
                path = proc / str(pid)
                path.mkdir()
                group = "/kubepods.slice/kubepods-pod1.slice/cri-containerd-" + task*64 + ".scope"
                (path / "cgroup").write_text("0::" + group + "\n2:cpu:" + group + "/child\n")
            (proc / "5").mkdir()  # exited
            (proc / "6").mkdir()
            (proc / "6/cgroup").write_text("0::/system.slice/runtime.service\n")
            self.assertEqual(policy.container_density(proc), 3)
            run.assert_not_called()
            # Never silently use a partial inventory with a mixed runtime.
            (proc / "6/cgroup").write_text("0::/kubepods.slice/unknown.scope\n")
            run.return_value.stdout = "a\nb\nc\nd\n"
            self.assertEqual(policy.container_density(proc), 4)
            run.assert_called_once()

    def test_missing_local_evidence_preserves_cri_errors(self):
        with tempfile.TemporaryDirectory() as directory, patch("subprocess.run") as run:
            run.side_effect = policy.subprocess.TimeoutExpired("crictl", 8)
            with self.assertRaises(policy.subprocess.TimeoutExpired):
                policy.container_density(Path(directory))

    def test_density_headroom_caps_and_no_lowering(self):
        low, unmet = policy.planned_limits(self.intent, 100, self.facts, self.current)
        high, _ = policy.planned_limits(self.intent, 200, self.facts, self.current)
        self.assertGreater(high["max_user_instances"], low["max_user_instances"])
        self.assertGreaterEqual(low["max_user_instances"], (256 + 4 * 100) * 2)
        self.assertFalse(unmet)
        limits, unmet = policy.planned_limits(self.intent, 100000, self.facts, self.current)
        self.assertEqual(limits["max_user_instances"], self.intent["max_instances"])
        self.assertTrue(unmet)
        existing = {"max_user_instances": 65536, "max_user_watches": 8000000}
        self.assertEqual(policy.planned_limits(self.intent, 0, self.facts, existing)[0], existing)

    def test_validates_policy_before_any_writes(self):
        for key, value in (("warning_percent", 100), ("enabled", "true"), ("max_instances", 127), ("min_watches", -1), ("unknown", 1)):
            intent = dict(self.intent, **{key: value})
            with patch.object(policy, "atomic_write") as write:
                with self.assertRaises(ValueError):
                    policy.reconcile(intent, persist=True)
                write.assert_not_called()

    def test_dry_run_preserves_policy_and_kernel_and_disabled_preserves_limits(self):
        with patch.object(policy, "inventory", return_value=self.facts), patch.object(policy, "container_density", return_value=150), patch.object(policy, "limits", return_value=self.current), patch.object(policy, "atomic_write") as write, patch.object(policy, "allocation_probe") as probe:
            result = policy.reconcile(self.intent, dry_run=True, persist=True)
            self.assertEqual(result["state"], "dry_run")
            write.assert_not_called()
            probe.assert_not_called()
            result = policy.reconcile(dict(self.intent, enabled=False))
            self.assertTrue(result["limits_preserved"])
            write.assert_not_called()

    def test_apply_persists_intent_without_restarts_and_retains_last_capacity(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sysctl = root / "proc/sys/fs/inotify"
            sysctl.mkdir(parents=True)
            for key, value in self.current.items():
                (sysctl / key).write_text(str(value))
            with patch.object(policy, "PROC", root / "proc"), patch.object(policy, "POLICY_PATH", root / "intent.json"), patch.object(policy, "SYSCTL_PATH", root / "sysctl.conf"), patch.object(policy, "inventory", return_value=self.facts), patch.object(policy, "container_density", return_value=100), patch.object(policy, "limits", side_effect=lambda: {k: int((sysctl / k).read_text()) for k in self.current}), patch.object(policy, "allocation_probe", return_value={"status": "pass"}):
                first = policy.reconcile(self.intent, persist=True)
                self.assertEqual(first["effective"], first["desired"])
                self.assertEqual(json.loads((root / "intent.json").read_text()), self.intent)
                lowered = copy.deepcopy(self.intent)
                lowered.update(min_instances=128, base_instances=64, instances_per_container=1, headroom_percent=25)
                second = policy.reconcile(lowered, persist=True)
                self.assertEqual(second["effective"], first["effective"])

    def test_emfile_is_failure_even_with_missing_policy(self):
        with patch.object(policy, "allocation_probe", return_value={"status": "fail", "errno": 24}), patch.object(policy, "inventory", return_value=self.facts), patch.object(policy, "limits", return_value=self.current), patch.object(policy, "POLICY_PATH", Path("/nonexistent-fugue-test-policy")):
            self.assertEqual(policy.observation()["status"], "fail")

    def test_periodic_tick_shares_exactly_one_sample_and_checks_post_apply_health(self):
        wanted, _ = policy.planned_limits(self.intent, 100, self.facts, self.current)
        for scenario in ("applied", "write_failed", "readback_mismatch", "allocation_failed", "disabled"):
            with self.subTest(scenario=scenario), tempfile.TemporaryDirectory() as directory:
                intent = dict(self.intent, enabled=scenario != "disabled")
                path = Path(directory) / "policy.json"
                path.write_text(json.dumps(intent))
                actions = []
                def apply(current, target):
                    actions.append("apply")
                    self.assertEqual((current, target), (self.current, wanted))
                    if scenario == "write_failed":
                        raise PermissionError("denied")
                    return self.current if scenario == "readback_mismatch" else wanted
                def probe():
                    actions.append("probe")
                    return {"status": "fail" if scenario == "allocation_failed" else "pass"}
                with patch.object(policy, "POLICY_PATH", path), \
                        patch.object(policy, "inventory", return_value=copy.deepcopy(self.facts)) as inventory, \
                        patch.object(policy, "container_density", return_value=100) as density, \
                        patch.object(policy, "limits", return_value=self.current), \
                        patch.object(policy, "apply_limits", side_effect=apply), \
                        patch.object(policy, "allocation_probe", side_effect=probe):
                    result = policy.main("reconcile-observe")
                inventory.assert_called_once_with()
                density.assert_called_once_with()
                self.assertEqual(actions, ["probe"] if scenario == "disabled" else ["apply", "probe"])
                self.assertEqual(result["status"], {"applied": "pass", "allocation_failed": "fail"}.get(scenario, "warning"))
                if scenario == "write_failed":
                    self.assertEqual(result["observation_state"], "partial")


if __name__ == "__main__":
    unittest.main()
