import subprocess
import unittest
from unittest.mock import patch

from scripts import publish_control_plane_cpu_weight as cpu


POLICY = {"schema": "fugue.control-plane-cpu-weight/v1", "previousWeight": 100, "weight": 150}
BEFORE = {"systemWeight": 100, "podWeight": 157, "k3sPID": 42, "k3sRestarts": 3}
AFTER = {**BEFORE, "systemWeight": 150}
RUNNER = "actions.runner.fixture-org.fixture-control.service"
RUNNER_POLICY = {"schema": cpu.RUNNER_SCHEMA, "unit": RUNNER, "previousWeight": 100, "weight": 50}
RUNNER_BEFORE = {**BEFORE, "runnerPID": 120, "runnerWeight": 100}
RUNNER_AFTER = {**RUNNER_BEFORE, "runnerWeight": 50}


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

    def test_runner_policy_does_not_accept_a_different_kind_of_unit(self):
        self.assertEqual(cpu.validate(RUNNER_POLICY), (100, 50))
        for fields in ({"unit": "k3s.service"}, {"unit": "actions.runner.fixture/escape.service"},
                       {"weight": 10}, {"memoryMax": 1}):
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                cpu.validate({**RUNNER_POLICY, **fields})

    @patch.object(cpu, "check_ready")
    @patch.object(cpu, "observe_runner", side_effect=[RUNNER_BEFORE, RUNNER_BEFORE, RUNNER_AFTER])
    @patch.object(cpu, "run", side_effect=["[not set]", ""])
    def test_runner_weight_leaves_k3s_and_pod_weights_unchanged(self, run, observe, ready):
        self.assertEqual(cpu.reconcile(RUNNER_POLICY, True)["observed"], RUNNER_AFTER)
        run.assert_called_with("systemctl", "set-property", RUNNER, "CPUWeight=50")
        self.assertEqual(ready.call_count, 2)

    @patch.object(cpu.Path, "read_text", side_effect=["50", "100"])
    @patch.object(cpu, "check_ready", side_effect=[None, subprocess.TimeoutExpired("readyz", 5)])
    @patch.object(cpu, "observe_runner", side_effect=[RUNNER_BEFORE, RUNNER_BEFORE, RUNNER_AFTER])
    @patch.object(cpu, "run", side_effect=["[not set]", "", ""])
    def test_failed_runner_readiness_compensates_only_runner(self, run, observe, ready, read):
        with self.assertRaises(subprocess.TimeoutExpired):
            cpu.reconcile(RUNNER_POLICY, True)
        run.assert_called_with("systemctl", "set-property", RUNNER, "CPUWeight=100")

    @patch.object(cpu, "check_ready")
    @patch.object(cpu, "observe_runner", side_effect=[RUNNER_BEFORE, {**RUNNER_BEFORE, "runnerPID": 121}])
    @patch.object(cpu, "run", return_value="100")
    def test_changed_runner_process_fences_write(self, run, observe, ready):
        with self.assertRaisesRegex(RuntimeError, "process changed"):
            cpu.reconcile(RUNNER_POLICY, True)
        run.assert_called_once_with("systemctl", "show", RUNNER, "-p", "CPUWeight", "--value")
