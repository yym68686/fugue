import datetime
import json
import unittest
from unittest.mock import patch

from scripts.publish_k3s_agent_memory import CAPABILITY, SCHEMA, publish, target_digest


class AgentMemoryPublisherTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime.datetime.now(datetime.timezone.utc).isoformat()
        self.intent = {"node": "edge-one", "memory_mib": 160, "gogc": 100}
        self.previous = "absent"
        self.boot = "00000000-1111-2222-3333-444444444444"
        self.before = "a" * 32
        self.after = "b" * 32

    def publisher(self, *, available=55, previous=None, preview=None, applied=None):
        previous = self.previous if previous is None else previous
        target = target_digest(self.intent["memory_mib"], self.intent["gogc"])
        applied = applied or {"state": "applied", "node": "edge-one", "boot_id": self.boot,
                              "before": self.before, "invocation_id": self.after,
                              "previous": previous, "target": target, "available_mib": available,
                              "process_rss_mib": 100, "runtime_matches": True, "restarted": True}
        preview_result = preview or {"state": "preview", "node": "edge-one", "boot_id": self.boot,
                                     "before": self.before, "previous": previous, "target": target,
                                     "available_mib": available, "process_rss_mib": 100,
                                     "runtime_matches": True, "restarted": False}
        writes, tasks = [], {}

        def api(method, path, body=None):
            if path == "/v1/node-updaters":
                return {"node_updaters": [{"id": "up-1", "cluster_node_name": "edge-one", "status": "active",
                                            "last_heartbeat_at": self.now, "updater_version": "v55",
                                            "capabilities": [CAPABILITY]}]}
            if method == "POST":
                writes.append(body)
                task_id = "task-%d" % len(writes)
                if body["payload"]["dry_run"] == "true":
                    result = preview_result
                else:
                    result = applied
                tasks[task_id] = {"id": task_id, "status": "completed", "completed_at": self.now,
                                  "result_message": json.dumps(result)}
                return {"task": {"id": task_id}}
            return {"tasks": [tasks[path.split("task_id=", 1)[1].split("&", 1)[0]]]}

        return api, writes

    def test_apply_is_bound_to_live_preview_and_restart_identity(self):
        api, writes = self.publisher()
        result = publish(api, self.intent, wait_seconds=10, poll_seconds=0)
        self.assertEqual(result["state"], "applied")
        self.assertEqual([w["type"] for w in writes], ["reconcile-k3s-agent-memory"] * 2)
        preview = json.loads(writes[0]["payload"]["policy_json"])
        apply = json.loads(writes[1]["payload"]["policy_json"])
        self.assertEqual(preview, {"gogc": 100, "memory_mib": 160, "node": "edge-one", "observe": True, "schema": SCHEMA})
        self.assertEqual((apply["boot_id"], apply["invocation_id"], apply["previous"]),
                         (self.boot, self.before, "absent"))
        self.assertEqual(writes[0]["payload"]["allow_restart"], "false")
        self.assertEqual(writes[1]["payload"]["allow_restart"], "true")

    def test_existing_target_does_not_restart(self):
        target = target_digest(160, 100)
        api, writes = self.publisher(previous=target)
        result = publish(api, self.intent, wait_seconds=10, poll_seconds=0)
        self.assertEqual(result["state"], "unchanged")
        self.assertEqual(len(writes), 1)

    def test_existing_target_with_old_process_environment_restarts(self):
        target = target_digest(160, 100)
        api, writes = self.publisher(previous=target,
                                     preview={"state": "preview", "node": "edge-one", "boot_id": self.boot,
                                              "before": self.before, "previous": target, "target": target,
                                              "available_mib": 55, "process_rss_mib": 100,
                                              "runtime_matches": False, "restarted": False})
        result = publish(api, self.intent, wait_seconds=10, poll_seconds=0)
        self.assertEqual(result["state"], "applied")
        self.assertEqual(len(writes), 2)
        self.assertEqual(json.loads(writes[1]["payload"]["policy_json"])["previous"], target)

    def test_restore_only_removes_the_named_live_budget(self):
        self.intent["restore"] = True
        digest = target_digest(160, 100)
        applied = {"state": "applied", "node": "edge-one", "boot_id": self.boot,
                   "before": self.before, "invocation_id": self.after, "previous": digest,
                   "target": "absent", "runtime_matches": True, "available_mib": 55,
                   "process_rss_mib": 100, "restarted": True}
        api, writes = self.publisher(previous=digest, applied=applied)
        result = publish(api, self.intent)
        self.assertEqual(result["target"], "absent")
        self.assertNotIn("restore", json.loads(writes[0]["payload"]["policy_json"]))
        self.assertEqual(json.loads(writes[1]["payload"]["policy_json"]), {
            "schema": SCHEMA, "node": "edge-one", "boot_id": self.boot, "invocation_id": self.before,
            "previous": digest, "restore": True})
        api, writes = self.publisher(previous="absent")
        self.assertEqual(publish(api, self.intent)["state"], "unchanged")
        self.assertEqual(len(writes), 1)
        api, writes = self.publisher(previous=target_digest(192, 100))
        with self.assertRaisesRegex(RuntimeError, "rollback"):
            publish(api, self.intent)
        self.assertEqual(len(writes), 1)

    def test_unverified_preview_stops_before_apply(self):
        invalid = {"state": "preview", "node": "another-node", "boot_id": self.boot,
                   "before": self.before, "previous": "absent", "target": target_digest(160, 100),
                   "available_mib": 55, "process_rss_mib": 100, "runtime_matches": True,
                   "restarted": False}
        api, writes = self.publisher(preview=invalid)
        with self.assertRaisesRegex(RuntimeError, "preview"):
            publish(api, self.intent, wait_seconds=10, poll_seconds=0)
        self.assertEqual(len(writes), 1)

    def test_failed_apply_result_is_never_reported_as_success(self):
        invalid = {"state": "applied", "node": "edge-one", "boot_id": self.boot,
                   "before": self.before, "invocation_id": self.before,
                   "previous": "absent", "target": target_digest(160, 100), "available_mib": 55,
                   "process_rss_mib": 100, "runtime_matches": False, "restarted": True}
        api, _ = self.publisher(applied=invalid)
        with self.assertRaisesRegex(RuntimeError, "new verified process"):
            publish(api, self.intent, wait_seconds=10, poll_seconds=0)

    @patch("scripts.publish_k3s_agent_memory.time.sleep")
    def test_missing_capability_and_stale_updater_are_refused(self, sleep):
        for updater in (
            {"id": "up", "cluster_node_name": "edge-one", "status": "active", "last_heartbeat_at": self.now,
             "updater_version": "v54", "capabilities": [CAPABILITY]},
            {"id": "up", "cluster_node_name": "edge-one", "status": "active", "last_heartbeat_at": "2000-01-01T00:00:00Z",
             "updater_version": "v55", "capabilities": [CAPABILITY]},
        ):
            with self.subTest(updater=updater):
                api = lambda method, path, body=None: {"node_updaters": [updater]}
                with self.assertRaises(RuntimeError):
                    publish(api, self.intent, wait_seconds=1, poll_seconds=0)
        sleep.assert_not_called()


if __name__ == "__main__":
    unittest.main()
