import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import agent_memory as budget


class AgentBudget(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.policy = dict(schema="fugue.k3s-agent-memory/v1", node="edge-one", previous="absent",
                           boot_id="00000000-1111-2222-3333-444444444444", invocation_id="a"*32, memory_mib=160, gogc=40)
        for key, value in dict(PROC=root, BOOT=root/"boot", MEMINFO=root/"meminfo", DROPIN=root/"unit.d"/"memory.conf").items():
            self.start(patch.object(budget, key, value))
        budget.BOOT.write_text(self.policy["boot_id"])
        budget.MEMINFO.write_text("MemAvailable: 200000 kB\n")
        self.status = dict(InvocationID="a"*32, MainPID="20", KillMode="process", Type="notify",
                           ActiveState="active", SubState="running", NeedDaemonReload="no")
        self.proc = root/"20"
        self.proc.mkdir()
        (self.proc/"comm").write_text("k3s-agent\n")
        (self.proc/"status").write_text("VmRSS:\t102400 kB\n")
        self.env = self.proc/"environ"
        self.env.write_bytes(b"OTHER=1\0")
        self.writes = []
        self.restart = 0
        self.start(patch.object(budget, "systemctl", side_effect=self.systemctl))
        self.start(patch.object(budget.time, "sleep"))
        self.health = self.start(patch.object(budget, "healthy", return_value=True))
        server = self.start(patch.object(budget.subprocess, "run", return_value=type("Result", (), {"returncode": 3})()))
        self.server = server

    def start(self, mock):
        self.addCleanup(mock.stop)
        return mock.start()

    def systemctl(self, *args):
        if args == ("show", budget.UNIT, "-p", "InvocationID", "--value"):
            return self.status["InvocationID"]
        if args[0] == "show":
            return "\n".join(k+"="+v for k, v in self.status.items())
        self.writes.append(args)
        if args == ("--no-block", "restart", budget.UNIT):
            self.restart += 1
            self.status["InvocationID"] = ("%032x" % self.restart)
            values = budget.current()[1]
            self.env.write_bytes(b"".join((k+"="+v).encode()+b"\0" for k, v in values.items()))
        else:
            self.assertEqual(args, ("daemon-reload",))
        return ""

    def apply(self, **overrides):
        return budget.reconcile(dict(self.policy, **overrides), "edge-one", "false", "true")

    def test_preview_apply_replay_and_restore(self):
        preview = budget.reconcile(self.policy, "edge-one", "true", "false")
        self.assertEqual(preview["state"], "preview")
        self.assertFalse(budget.DROPIN.exists())
        self.assertEqual(self.writes, [])
        observed = self.apply()
        self.assertEqual(observed["target"], preview["target"])
        self.assertTrue(observed["restarted"])
        self.assertEqual(budget.DROPIN.read_text(), "[Service]\nEnvironment=GOMEMLIMIT=160MiB\nEnvironment=GOGC=40\n")
        self.policy.update(invocation_id=observed["invocation_id"])
        with self.assertRaisesRegex(ValueError, "predecessor"):
            self.apply()
        self.policy.update(previous=observed["target"], invocation_id=observed["invocation_id"])
        self.assertEqual(self.apply()["state"], "unchanged")
        self.assertEqual(self.restart, 1)
        self.policy.pop("memory_mib")
        self.policy.pop("gogc")
        self.apply(restore=True)
        self.assertFalse(budget.DROPIN.exists())
        self.assertEqual(self.restart, 2)

    def test_observation_returns_live_predecessor_without_writing(self):
        policy = dict(self.policy, observe=True)
        for key in ("boot_id", "invocation_id", "previous"):
            policy.pop(key)
        result = budget.reconcile(policy, "edge-one", "true", "false")
        self.assertEqual(result["state"], "preview")
        self.assertEqual(result["boot_id"], self.policy["boot_id"])
        self.assertEqual(result["before"], self.status["InvocationID"])
        self.assertEqual(result["available_mib"], 195)
        self.assertEqual(result["process_rss_mib"], 100)
        self.assertTrue(result["runtime_matches"])
        self.assertEqual(self.writes, [])

    def test_written_budget_with_old_process_environment_recovers(self):
        budget.replace(budget.render(budget.settings(self.policy)))
        observation = dict(schema=self.policy["schema"], node=self.policy["node"], observe=True,
                           memory_mib=self.policy["memory_mib"], gogc=self.policy["gogc"])
        preview = budget.reconcile(observation, "edge-one", "true", "false")
        self.assertEqual(preview["previous"], preview["target"])
        self.assertFalse(preview["runtime_matches"])
        with self.assertRaisesRegex(ValueError, "predecessor"):
            self.apply()
        self.assertEqual(self.writes, [])

        apply = dict(self.policy, boot_id=preview["boot_id"], invocation_id=preview["before"],
                     previous=preview["previous"])
        result = budget.reconcile(apply, "edge-one", "false", "true")
        self.assertEqual(result["state"], "applied")
        self.assertTrue(result["runtime_matches"])
        self.assertNotEqual(result["invocation_id"], preview["before"])
        self.assertEqual(self.restart, 1)

    def test_unauthorized_drift_and_foreign_ownership_stop_before_mutation(self):
        for key, value in dict(node="edge-two", boot_id="different", invocation_id="b"*32,
                               previous="sha256:"+"7"*64, memory_mib=1, gogc=True, restore=True).items():
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.apply(**{key: value})
        with self.assertRaises(ValueError):
            budget.reconcile(self.policy, "edge-one", "false", "false")
        with patch.dict(self.status, KillMode="control-group"), self.assertRaises(ValueError):
            self.apply()
        self.health.return_value = False
        with self.assertRaises(ValueError):
            self.apply()
        self.health.return_value = True
        self.env.write_bytes(b"GOGC=60\0")
        with self.assertRaises(ValueError):
            self.apply()
        self.env.write_bytes(b"")
        budget.DROPIN.parent.mkdir()
        budget.DROPIN.write_text("[Service]\nEnvironment=OTHER=1\n")
        with self.assertRaises(ValueError):
            self.apply()
        self.assertEqual(self.writes, [])

    def test_running_server_is_not_restarted(self):
        self.server.return_value.returncode = 0
        with self.assertRaisesRegex(ValueError, "not a server"):
            self.apply()
        self.assertEqual(self.writes, [])

    def test_failed_activation_reinstates_prior_state_and_still_fails(self):
        values = self.apply()
        previous = budget.DROPIN.read_bytes()
        self.policy.update(previous=values["target"], invocation_id=values["invocation_id"])
        self.health.side_effect = [True, False, True]
        with patch.object(budget.time, "monotonic", side_effect=[0, 1, 181, 182, 183]):
            with self.assertRaisesRegex(RuntimeError, "health restored"):
                self.apply(memory_mib=192)
        self.assertEqual(budget.DROPIN.read_bytes(), previous)
        self.assertEqual(self.restart, 3)
        self.assertEqual(budget.agent()[1], budget.settings(self.policy))

    def test_unverified_recovery_does_not_report_success_or_loop(self):
        with patch.object(budget, "activate", side_effect=RuntimeError) as run:
            with self.assertRaisesRegex(RuntimeError, "recovery unverified"):
                self.apply()
            self.assertEqual(run.call_count, 2)
        self.assertFalse(budget.DROPIN.exists())


if __name__ == "__main__":
    unittest.main()
