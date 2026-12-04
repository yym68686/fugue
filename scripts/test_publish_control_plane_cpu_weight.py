import subprocess
import unittest
from unittest.mock import patch

from scripts import publish_control_plane_cpu_weight as cpu


POLICY = {"schema": "fugue.control-plane-cpu-weight/v1", "previousWeight": 100, "weight": 150}
BEFORE = {"systemWeight": 100, "podWeight": 157, "k3sPID": 42, "k3sRestarts": 3}
AFTER = {**BEFORE, "systemWeight": 150}


class CPUWeightTests(unittest.TestCase):
    def test_schema_bounds_and_no_extra_settings(self):
        compile(cpu.host_program(), "host-executor", "exec")
        self.assertEqual(cpu.validate(POLICY), (100, 150))
        for bad in ({}, {**POLICY, "weight": True}, {**POLICY, "weight": 151},
                    {**POLICY, "weight": 100}, {**POLICY, "weight": 99}, {**POLICY, "quota": 0}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                cpu.validate(bad)

    @patch.object(cpu, "check_ready")
    @patch.object(cpu, "observe", return_value=BEFORE)
    @patch.object(cpu, "run", return_value="[not set]")
    def test_dry_run_and_fenced_write(self, run, observe, ready):
        self.assertEqual(cpu.reconcile(POLICY, False)["status"], "ready")
        observe.return_value = {**BEFORE, "systemWeight": 125}
        with self.assertRaisesRegex(RuntimeError, "expected 100, observed 125"):
            cpu.reconcile(POLICY, True)
        self.assertTrue(all(call.args[1] == "show" for call in run.call_args_list))

    @patch.object(cpu, "check_ready")
    @patch.object(cpu, "observe", side_effect=[BEFORE, BEFORE, AFTER])
    @patch.object(cpu, "run", side_effect=["[not set]", ""])
    def test_weight_changes_without_k3s_or_pod_change(self, run, observe, ready):
        self.assertEqual(cpu.reconcile(POLICY, True)["observed"], AFTER)
        run.assert_called_with("systemctl", "set-property", "system.slice", "CPUWeight=150")
        self.assertEqual(ready.call_count, 2)

    @patch.object(cpu.Path, "read_text", side_effect=["150", "100"])
    @patch.object(cpu, "check_ready", side_effect=[None, subprocess.TimeoutExpired("readyz", 5)])
    @patch.object(cpu, "observe", side_effect=[BEFORE, BEFORE, AFTER])
    @patch.object(cpu, "run", side_effect=["[not set]", "", ""])
    def test_rollback_after_failed_health_check(self, run, observe, ready, read):
        with self.assertRaises(subprocess.TimeoutExpired):
            cpu.reconcile(POLICY, True)
        run.assert_called_with("systemctl", "set-property", "system.slice", "CPUWeight=100")

    @patch.object(cpu, "check_ready")
    @patch.object(cpu, "observe", return_value=AFTER)
    @patch.object(cpu, "run", return_value="150")
    def test_same_intent_reports_live_weight_without_rewriting(self, run, observe, ready):
        self.assertEqual(cpu.reconcile(POLICY, True)["status"], "already_applied")
        run.assert_called_once_with("systemctl", "show", "system.slice", "-p", "CPUWeight", "--value")
