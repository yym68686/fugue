import base64
import io
import socket
import struct
from datetime import datetime, timedelta, timezone
import json
import os
import time
import unittest
from unittest.mock import patch

from scripts import edge_host_handoff as handoff
from scripts import edge_host_enrollment as enrollment

TEST_ENVIRONMENT = "unit"


class ActiveOwner(unittest.TestCase):
    def test_activity_is_bracketed_by_non_nested_manager_reads(self):
        from internal.api.internal.nodeinstaller import edge_host_fence as fence
        import fcntl
        import tempfile
        from pathlib import Path

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "ownership.lock"
            path.touch()
            proof = {"activity": {"requests": 0}}
            events = []

            def read(*args, **kwargs):
                with path.open("rb") as manager:
                    fcntl.flock(manager, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    events.append("manager")
                    return json.dumps({"digest": next(digests)})

            def activity(operation, observed):
                with fence.exclusive_owner():
                    events.append("activity")
                    return proof

            with patch.multiple(fence, STATE=path.parent, trusted=lambda *a: True, os=os,
                                require=enrollment.require, json=json, controller=read,
                                guarded_transition=activity, create=True):
                digests = iter(("a", "a"))
                self.assertEqual(fence.cluster_transition({}, {}), proof)
                self.assertEqual(events, ["manager", "activity", "manager"])
                digests = iter(("a", "b"))
                with self.assertRaisesRegex(ValueError, "changed"):
                    fence.cluster_transition({}, {})

    def test_traffic_counts_require_the_selected_pid_account_and_invocation(self):
        from internal.api.internal.nodeinstaller import edge_host_fence as fence

        class Peer:
            def getsockopt(self, level, key, length):
                return struct.pack("3i", 123, 456, 456)

            def makefile(self, mode):
                return io.BytesIO(json.dumps(data).encode()+b"\n")

        def check(pid=123, uid=456, invocation="expected"):
            return fence.read_listener_activity(Peer(), pid, uid, invocation)

        data = dict(tcp=1, quic=0, requests=2, draining=True, invocation="expected")
        with patch.object(socket, "SO_PEERCRED", 17, create=True), \
                patch.object(fence, "require", enrollment.require, create=True), \
                patch.object(fence, "json", json, create=True):
            self.assertEqual(check(), data)
            for change in (dict(pid=999), dict(uid=123), dict(invocation="different")):
                with self.subTest(change), self.assertRaises(ValueError):
                    check(**change)
            for value in (-1, False, None, "0"):
                data["quic"] = value
                with self.subTest(value), self.assertRaises(ValueError):
                    check()


class BootIdentity(unittest.TestCase):
    def setUp(self):
        self.original = dict(machine="machine-a", node="node-a", group="group-a",
                             bootID="11111111-1111-1111-1111-111111111111")
        self.boot = "22222222-2222-2222-2222-222222222222"
        self.fence = "a"*64
        self.since = int(time.time()) - 10
        self.reg = dict(machine_id="machine-a", cluster_node_name="node-a", id="updater-a",
                        capabilities=["heartbeat", "standalone-host", "operate-edge-host"],
                        last_heartbeat_at=datetime.now(timezone.utc).isoformat(), status="active",
                        labels={"fugue.io/host-boot-id":self.boot, "fugue.io/host-fence":self.fence})

    def identify(self, *items, restart=True):
        def api(method, path):
            self.assertEqual((method,path), ("GET", "/v1/node-updaters"))
            return {"node_updaters":items}
        return handoff.independent_boot(api,self.original,"updater-a",self.fence,
                                        since=self.since,require_restart=restart)

    def test_only_a_new_boot_with_the_same_owner_and_fence_is_independent(self):
        current = self.identify(self.reg)
        self.assertEqual((current["runtime"], current["bootID"]), ("host", self.boot))
        self.assertNotEqual(current["bootID"], self.original["bootID"])
        for change in (dict(id="another"), dict(machine_id="other"), dict(cluster_node_name="other"),
                       dict(capabilities=self.reg["capabilities"]+["restart-k3s-agent"]),
                       dict(last_heartbeat_at=(datetime.now(timezone.utc)-timedelta(seconds=35)).isoformat()),
                       dict(labels={**self.reg["labels"], "fugue.io/host-fence":"b"*64}),
                       dict(labels={**self.reg["labels"], "fugue.io/host-boot-id":self.original["bootID"]})):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.identify(dict(self.reg,**change))

    def test_doubly_registered_node_or_machine_is_ambiguous(self):
        for change in (dict(machine_id="other"),dict(cluster_node_name="other")):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.identify(self.reg,dict(self.reg,id="other",**change))

    def test_cold_receipt_must_bind_the_acknowledged_reboot_and_head(self):
        current=self.identify(self.reg)
        proof=dict(head="a"*40,result=dict(fence=self.fence,report="b"*64))
        status=dict(state="unassigned",digest="c"*64,live=dict(boot=self.boot,machine="machine-a",role="edge"))
        isolation=dict(state="isolated",previous_boot=self.original["bootID"],observed=status,
                       head=proof["head"],**proof["result"])
        check=handoff.check_isolation
        self.assertEqual(check(dict(result=isolation),self.original,current,proof),status)
        for difference in (dict(state="restart_unconfirmed"),dict(previous_boot=self.boot),
                           dict(head="b"*40),dict(fence="c"*64),dict(report="d"*64)):
            with self.subTest(difference=difference),self.assertRaises(ValueError):
                check(dict(result=dict(isolation,**difference)),self.original,current,proof)


class InterruptedInspection(unittest.TestCase):
    def test_interrupted_declarations_trace_back_only_through_identical_intents(self):
        intent = dict(action="detach", machine="machine-a")
        anchor = dict(intent, action="isolate")
        previous = dict(generation=6, transition=intent)
        for changed, expected in ((intent, ["d"*40,"c"*40]), (dict(intent,machine="machine-b"),["d"*40])):
            other = dict(generation=5, transition=changed)
            first = dict(generation=4, transition=anchor)
            with self.subTest(changed), patch.object(handoff, "transition", side_effect=lambda d:d["transition"]), \
                    patch.object(handoff, "last_edit", side_effect=["d"*40, "c"*40]), \
                    patch.object(handoff, "invoke", side_effect=[json.dumps(other), json.dumps(first)]):
                base, old, heads = handoff.isolation_history("base", previous, intent)
                self.assertEqual(heads,expected)
                self.assertEqual(old,first if changed == intent else other)
                self.assertEqual(base,expected[-1]+"^")

    def test_detach_reentry_needs_the_entire_readonly_history_since_isolation(self):
        row = dict(bootID="boot", node="node", machine="host")
        intent = dict(action="detach", manager="a"*64, role="edge")
        anchor = dict(task="initial", head="a"*40)
        stopped = "b"*40
        inputs = dict(generation=3)
        def operation(identifier, action, head):
            control = handoff.fields(dict(intent, action=action), row, "updater", head)
            if action == "inspect-exit":
                control.update(inputs=inputs)
            raw = handoff.canonical(dict(control, issued=10, expires=60))
            response = {k: control[k] for k in ("machine", "boot", "head", "action")}
            response.update(statement=handoff.digest(raw), result={})
            return dict(id=identifier, status="completed", node_updater_id="updater", type=enrollment.OPERATION,
                        machine_id="host", cluster_node_name="node", result_message=json.dumps(response),
                        payload=dict(statement=base64.b64encode(raw).decode()))

        initial = operation("initial", "inspect-exit", anchor["head"])
        anchor["inspection"] = dict(json.loads(initial["result_message"]), task="initial")
        maintain = operation("window", "maintain", stopped)
        read = operation("read", "inspect-exit", stopped)
        report = dict(maintain, id="report", type="report-lvm-localpv-inventory")
        def check(tasks, history=(stopped,)):
            def api(method, path):
                self.assertEqual(method, "GET")
                if "task_id=" in path:
                    return dict(tasks=[r for r in tasks if "task_id="+r["id"]+"&" in path])
                return dict(tasks=tasks)
            handoff.inspected_only(api, "updater", intent, row, anchor, history, inputs)
        newest = "c"*40
        latest = operation("second", "maintain", newest)
        inspection = operation("inspection", "inspect-exit", newest)
        history = [newest, stopped]
        check([initial], [])
        check([inspection, latest, report, maintain, initial], history)
        check([latest, read, maintain, initial], history)
        for invalid in ([latest, initial], [inspection, maintain, initial],
                        [latest, read, read, maintain, initial],
                        [maintain, latest, initial], [latest, maintain, maintain, initial]):
            with self.subTest(order=[x["id"] for x in invalid]), self.assertRaises(ValueError):
                check(invalid, history)
        check([report, maintain, initial])
        check([read, report, maintain, initial])
        check([dict(report, status="pending"), maintain, initial])
        for tasks in ([read, initial], [maintain], [dict(maintain,status="pending"),initial],
                      [operation("window","maintain","c"*40),initial],
                      [operation("fence","fence-cluster",stopped),read,maintain,initial],
                      [dict(report,type="unknown"),maintain,initial],
                      [dict(maintain,status="running"),initial], [maintain,maintain,initial]):
            with self.subTest(ids=[t["id"] for t in tasks]), self.assertRaises(ValueError):
                check(tasks)

    def test_aborted_withdrawal_needs_a_new_read_bound_to_the_successful_preflight(self):
        previous, baseline = "b"*40, "a"*40
        intent = dict(action="preflight", machine="host")
        prior = dict(intent, action="withdraw")
        receipt = dict(intent, head=baseline)
        with patch.object(handoff, "transition", side_effect=lambda v:v), \
                patch.object(handoff, "last_edit", return_value=previous), \
                patch.object(handoff, "invoke", return_value=json.dumps(intent).encode()), \
                patch.object(handoff, "published_receipt", return_value=(baseline,receipt)) as read:
            self.assertEqual(handoff.predecessor("repo", previous, prior, intent, "stage"), receipt)
            read.assert_called_once_with("repo", previous+"^", handoff.HOSTS)

    def test_reads_target_the_original_stage_and_cannot_skip_a_write(self):
        stage, previous = "a"*40, "b"*40
        intent = dict(action="preflight", machine="host")
        receipt = dict(intent, head=stage, action="stage")
        for earlier in ("stage", "withdraw"):
            entry = json.dumps(dict(intent, action=earlier)).encode()
            with self.subTest(earlier), patch.object(handoff, "transition", side_effect=lambda v: v), \
                    patch.object(handoff, "last_edit", return_value=previous), \
                    patch.object(handoff, "invoke", return_value=entry), \
                    patch.object(handoff, "published_receipt", return_value=(stage,receipt)) as check:
                if earlier == "withdraw":
                    with self.assertRaisesRegex(ValueError, "predecessor"):
                        handoff.predecessor("repo", previous, intent, intent, "stage")
                    check.assert_not_called()
                else:
                    result = handoff.predecessor("repo", previous, intent, intent, "stage")
                    check.assert_called_once_with("repo", previous+"^", handoff.HOSTS)
                    self.assertEqual(result, receipt)

    def test_repeated_withdrawal_read_still_requires_the_exact_withdraw_write(self):
        base, commit = "b"*40, "a"*40
        intent = dict(action="verify-withdrawal", machine="host", manifest="c"*64)
        write = dict(intent, action="withdraw")
        receipt = dict(write, head=commit)
        with patch.object(handoff, "transition", side_effect=lambda d:d), \
                patch.object(handoff, "last_edit", return_value=base), \
                patch.object(handoff, "invoke", return_value=json.dumps(write).encode()) as load, \
                patch.object(handoff, "published_receipt", return_value=(commit, receipt)) as read:
            self.assertEqual(handoff.predecessor("repo",base,intent,intent,"withdraw"), receipt)
            read.assert_called_once_with("repo", base+"^", handoff.HOSTS)
            for change in (dict(action="isolate"),dict(manifest="d"*64),dict(machine="new")):
                load.return_value = json.dumps(dict(write, **change)).encode()
                with self.subTest(change), self.assertRaisesRegex(ValueError, "predecessor"):
                    handoff.predecessor("repo",base,intent,intent,"withdraw")
            self.assertEqual(read.call_count, 1)
