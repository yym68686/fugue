import copy
import json
import os
from pathlib import Path
import tempfile
import unittest
from contextlib import ExitStack
from unittest.mock import Mock, call, patch

from scripts import apply_edge_placement as placement, edge_placement

TEST_ENVIRONMENT = "unit"


def target():
    return dict(node="node-1", nodeUID="unit-1", updater="agent-1", machine="machine_01", group="edge-group-country-xx",
                app=True, builds=False, dns=True, lightweight=True, fromLightweight=False)


def snapshot(light):
    policy = dict(dedicated_mode="edge" if light else "none", lightweight_edge=light,
                  effective_lightweight_edge=light, allow_edge=True, allow_dns=True,
                  effective_dedicated_mode="edge" if light else "none", allow_app_runtime=not light,
                  allow_builds=False, allow_shared_pool=False)
    for key in list(policy):
        if key.startswith("allow_"):
            policy["effective_" + key[6:]] = policy[key]
    return dict(node_name="node-1", machine_id="machine_01", ready=True, node_schedulable=True,
                reconciled=True, block_rollout=False, policy=policy)


class DriverRetirementTests(unittest.TestCase):
    def setUp(self):
        self.target = dict(target(), fromLightweight=True)
        self.policy = dict(namespace="platform")
        self.node = dict(metadata=dict(labels={"fugue.io/lightweight-edge": "true"}),
                         spec=dict(taints=[dict(key=placement.DEDICATED, value="edge", effect="NoSchedule")]))
        self.ds = dict(metadata=dict(name="driver", namespace="platform", generation=3, uid="controller"),
                       status=dict(observedGeneration=3, numberAvailable=2, desiredNumberScheduled=2,
                                   numberMisscheduled=1), spec=dict(template=dict(spec=dict(tolerations=[]))))
        driver = dict(kind="DaemonSet", name="driver", uid="controller", controller=True)
        storage = dict(name="node-1", ownerReferences=[dict(kind="Node", name="node-1", uid="unit-1")])
        self.pod = dict(metadata=dict(name="driver-1", namespace="platform", ownerReferences=[driver],
                                      uid="pod", resourceVersion="42"),
                        spec=dict(nodeName="node-1", containers=[dict(name=c) for c in placement.DRIVER_CONTAINERS]),
                        status=dict(phase="Running", containerStatuses=[
                            dict(name=c, ready=True, containerID="running-"+c, imageID="image-"+c)
                            for c in placement.DRIVER_CONTAINERS]))
        self.target["retireIdleDriver"] = placement.driver_pin(self.ds, self.pod)
        self.csi = dict(metadata=copy.deepcopy(storage), spec=dict(drivers=[
            dict(name=placement.LVM_DRIVER, nodeID="node-1")]))
        self.lvm = dict(metadata=copy.deepcopy(storage), volumeGroups=[])
        self.inventory = {"pods": dict(items=[self.pod]), "daemonset": self.ds, "csinode": self.csi,
                          "lvmnodes.local.openebs.io": self.lvm, "volumeattachments.storage.k8s.io": dict(items=[]),
                          "lvmvolumes.local.openebs.io": dict(items=[]), "pv": dict(items=[]), "pvc": dict(items=[])}
        saved = snapshot(True)
        saved["policy"]["policy_revision"] = placement.digest("unchanged")
        self.api = Mock(return_value=dict(node_policy=saved))
        self.intent = dict(mode="retire", dnsZone="example.test")
        self.witnesses = ("address", "selection", placement.digest("front"))
        ctx = ExitStack()
        self.addCleanup(ctx.close)
        ctx.enter_context(patch.object(placement, "kubectl", side_effect=self.read))
        ctx.enter_context(patch.object(placement, "ready_identity", return_value=(self.node, "address", "selection")))
        ctx.enter_context(patch.object(placement, "updater_ready"))
        ctx.enter_context(patch.object(placement, "assert_current"))
        ctx.enter_context(patch.object(placement.time, "sleep"))
        self.observation = ctx.enter_context(patch.object(placement, "observe", return_value=self.witnesses))
        self.submit = ctx.enter_context(patch.object(placement.retirement, "submit"))

    def read(self, verb, resource, *args):
        self.assertEqual(verb, "get")
        return self.inventory[resource]

    def reconcile(self):
        with patch.dict(os.environ, GITHUB_RUN_ATTEMPT="1"):
            placement.reconcile(self.api, self.intent, self.policy, "probe", self.target, {}, "op", None, Mock())
        self.assertTrue(all(c.args[0] == "GET" for c in self.api.call_args_list))

    def test_only_exact_idle_driver_may_be_evicted(self):
        request = placement.retirement.eviction(self.pod)

        def evict(payload, *, preview):
            if not preview:
                self.inventory["pods"]["items"].clear()
                self.csi["spec"]["drivers"] = None

        self.submit.side_effect = evict
        self.reconcile()
        self.assertEqual(self.submit.call_args_list, [call(request, preview=True), call(request, preview=False)])
        self.assertEqual(self.observation.call_count, 2)
        self.assertEqual(request["deleteOptions"]["preconditions"], {"uid": "pod", "resourceVersion": "42"})

    def test_ambiguity_or_storage_demand_blocks_eviction_even_before_preview(self):
        claim = dict(metadata=dict(annotations={"volume.kubernetes.io/selected-node": "node-1"}),
                     status=dict(phase="Pending"))
        for obj, changes in [
                (self.lvm, dict(volumeGroups=[{"name": "local"}])),
                (self.csi["metadata"], dict(ownerReferences=[])),
                (self.csi["spec"], dict(drivers=None)),
                (self.ds["spec"]["template"]["spec"], dict(tolerations=[dict(operator="Exists")])),
                (self.ds["metadata"], dict(uid="replacement")),
                (self.ds["status"], dict(numberAvailable=1)),
                (self.node["spec"], dict(taints=[])),
                (self.pod["metadata"], dict(uid="replacement")),
                (self.pod["status"]["containerStatuses"][0], dict(containerID="restart")),
                (self.inventory["pods"], dict(items=[self.pod, self.pod])),
                (self.inventory["pv"], dict(items=[dict(spec=dict(csi=dict(driver=placement.LVM_DRIVER)))])),
                (self.inventory["pvc"], dict(items=[claim])),
                (self.inventory["lvmvolumes.local.openebs.io"], dict(metadata={"continue": "next"}))]:
            with self.subTest(changes=changes), patch.dict(obj, changes), self.assertRaises(ValueError):
                self.reconcile()
        self.submit.assert_not_called()

    def test_recheck_ownership_after_preview(self):
        def change(payload, *, preview):
            self.pod["metadata"]["resourceVersion"] = "43"

        self.submit.side_effect = change
        with self.assertRaisesRegex(ValueError, "changed after preflight"):
            self.reconcile()
        self.assertEqual(self.submit.call_count, 1)
        self.assertTrue(self.submit.call_args.kwargs["preview"])

    def test_no_replay_after_uncertain_eviction_or_delayed_deregistration(self):
        for response, error in [(TimeoutError(), TimeoutError), (None, ValueError)]:
            self.submit.reset_mock()
            self.submit.side_effect = [None, response]
            with self.subTest(error=error), self.assertRaises(error):
                self.reconcile()
            self.assertEqual([c.kwargs["preview"] for c in self.submit.call_args_list], [True, False])

    def test_replacement_and_changed_serving_evidence_stop_the_next_node(self):
        for replacement in (True, False):
            self.submit.reset_mock()
            self.observation.side_effect = [self.witnesses, ("address", "new selection", placement.digest("changed"))]
            state = (dict(metadata=dict(uid="new")), True) if replacement else (None, False)
            with patch.object(placement, "driver_state", side_effect=[(self.pod, True), (self.pod, True), state]):
                with self.assertRaises(ValueError):
                    self.reconcile()
            self.assertEqual([c.kwargs["preview"] for c in self.submit.call_args_list], [True, False])

    def test_retirement_requires_converged_placement_and_pin(self):
        intent = dict(schema="fugue.edge-placement/v1", generation=2, dnsZone="example.test", nodes=[self.target])
        placement.validate(intent)
        for change in [dict(lightweight=False), dict(fromLightweight=False), dict(retireIdleDriver="unbound")]:
            with patch.dict(self.target, change), self.assertRaises(ValueError):
                placement.validate(intent)


class PlacementTests(unittest.TestCase):
    @patch.object(placement.time, "sleep")
    def test_wait_only_for_confirmed_write_with_exact_previous_effective_roles(self, sleep):
        for desired in (True, False):
            item = dict(target(), fromLightweight=not desired, lightweight=desired)
            old = snapshot(not desired)["policy"]
            stale = dict(snapshot(desired), reconciled=False, block_rollout=True)
            stale["policy"].update({k: v for k, v in old.items() if k.startswith("effective_")})
            api = Mock(side_effect=[{"node_policy": stale}, {"node_policy": snapshot(desired)}])
            self.assertEqual(placement.read_placement(api, item, desired), (desired, "edge" if desired else "none"))
            self.assertEqual(api.call_count, 2)
            self.assertTrue(all(c.args[0] == "GET" for c in api.call_args_list))
            for bad in [dict(stale, machine_id="other"), dict(stale, disk_pressure=True),
                        dict(stale, policy=dict(stale["policy"], effective_dns=False)),
                        dict(stale, policy=dict(stale["policy"], allow_dns=False)), snapshot(not desired)]:
                api = Mock(return_value={"node_policy": bad})
                with self.assertRaises(ValueError):
                    placement.read_placement(api, item, desired)
                self.assertEqual(api.call_count, 1)
            api = Mock(return_value={"node_policy": stale})
            with self.assertRaises(ValueError):
                placement.read_placement(api, item, desired)
            self.assertEqual(api.call_count, 4)
            with self.assertRaises(ValueError):
                placement.read_placement(Mock(return_value={"node_policy": snapshot(desired)}), item, None)

    def test_requires_unambiguous_targets(self):
        item = target()
        intent = dict(schema="fugue.edge-placement/v1", generation=1, nodes=[item], dnsZone="example.test")
        placement.validate(intent)
        for extra in [dict(item, node="node-2"), dict(item, nodeUID="unit-2"), dict(item, dns="yes"),
                      dict(item, node="../"), dict(item, allow_edge=False)]:
            with self.assertRaises(ValueError):
                placement.validate(dict(intent, nodes=[item, extra]))

    def test_checks_identity_and_independent_effective_permissions(self):
        for light in (True, False):
            s = snapshot(light)
            placement.check_policy(target(), s, light)
            with self.assertRaises(ValueError):
                placement.check_policy(dict(target(), runtime="pinned"), dict(s, runtime_id="other"), light)
            placement.check_policy(dict(target(), runtime="pinned"), dict(s, runtime_id="pinned"), light)
            for field in ("allow_dns", "effective_dns", "allow_app_runtime", "effective_builds",
                          "effective_shared_pool", "effective_lightweight_edge", "allow_edge"):
                broken = copy.deepcopy(s)
                broken["policy"][field] = not broken["policy"][field]
                with self.subTest(field=field), self.assertRaises(ValueError):
                    placement.check_policy(target(), broken, light)
            for changes in [dict(machine_id="other"), dict(block_rollout=True), dict(reconciled=False)]:
                with self.assertRaises(ValueError):
                    placement.check_policy(target(), dict(s, **changes), light)

    def test_recovery_only_writes_the_explicit_unstarted_predecessor(self):
        first = dict(target(), expectedRevision=placement.digest("one"))
        second = dict(first, node="node-2", machine="machine_02", nodeUID="uid-2", updater="agent-2",
                      expectedRevision=placement.digest("two"))
        intent = dict(schema="fugue.edge-placement/v2", generation=2, mode="apply", dnsZone="example.test", nodes=[first, second])
        operation = placement.digest(intent)
        attempt = dict(run="101", attempt=1, operation=operation)
        resume = dict(intent, generation=3, mode="resume", previous=attempt)
        for change in (dict(first, nodeUID="replacement"), dict(first, expectedRevision=placement.digest("changed"))):
            with self.assertRaises(ValueError):
                placement.plan(dict(resume, nodes=[change]), intent)
        self.assertEqual(placement.plan(dict(resume, nodes=[second]), intent)["targets"], [second])
        live = {item["node"]: dict(node_name=item["node"], machine_id=item["machine"],
                                   policy=dict(policy_revision=item["expectedRevision"])) for item in intent["nodes"]}
        writes = []

        def api(method, path, data=None):
            if method == "GET":
                return {"node_policy": live[path.split("/")[-1]]}
            self.assertEqual(method, "PATCH")
            name = path.split("/")[-2]
            policy = live[name]["policy"]
            self.assertEqual(data, dict(expected_machine_id=live[name]["machine_id"], lightweight_edge=True,
                                        expected_policy_revision=policy["policy_revision"], placement_operation=operation))
            policy.update(lightweight_edge=True, placement_operation=operation, policy_revision=placement.digest(name))
            writes.append(name)
            if name == "node-1":
                raise TimeoutError("write committed, reply lost")
            return {"cluster_node": {"policy": policy}}

        sample = ("address", "selection", placement.digest("witness"))
        with (tempfile.TemporaryDirectory() as temp, patch.object(placement, "observe", return_value=sample),
              patch.object(placement, "ready_identity", return_value=({}, "address", "selection")),
              patch.object(placement, "updater_ready"), patch.object(placement, "assert_current"),
              patch.dict(os.environ, GITHUB_RUN_ATTEMPT="1", GITHUB_RUN_ID="101", GITHUB_SHA="a"*40)):
            file = Path(temp) / "result.json"
            manifest = placement.manifest(intent, {"generation": 1})
            with self.assertRaises(TimeoutError):
                placement.execute(api, intent, {}, "probe", manifest, file, {})
            archive = json.loads(file.read_text())
            self.assertEqual([row["status"] for row in archive["nodes"]], ["unknown", "not_started"])
            for key in ("commit", "attempt", "run", "operation", "generation", "intentDigest"):
                with self.subTest(key=key), self.assertRaises(ValueError):
                    edge_placement.recovery_rows(resume, intent, dict(archive, **{key: "wrong"}), "a"*40)
            with patch("scripts.select_production_maintenance.git", return_value="a"*40):
                prior = edge_placement.recovery(resume, intent, "base", lambda ref, rev: archive)
            self.assertTrue(prior["uid-2"]["untouched"])
            self.assertFalse(prior["unit-1"]["untouched"])
            self.assertEqual(prior["unit-1"]["run"], "101")
            with self.assertRaises(ValueError):
                placement.plan(dict(resume, previous=dict(attempt, attempt=2)), intent)
            os.environ.update(GITHUB_RUN_ID="102", GITHUB_SHA="b"*40)
            interrupted = placement.manifest(resume, intent)
            again = dict(resume, generation=4, previous=dict(attempt, run="102"))
            with (patch("scripts.select_production_maintenance.git", side_effect=["b"*40, "a"*40]),
                  patch("scripts.select_production_maintenance.read", return_value=intent)):
                restored = edge_placement.recovery(again, resume, "base", Mock(side_effect=[interrupted, archive]))
            self.assertEqual(restored, prior, "a second interruption cannot erase the first write or create a permit")
            result = placement.manifest(resume, intent)
            placement.execute(api, resume, {}, "probe", result, file, prior)
            self.assertEqual(writes, ["node-1", "node-2"])
            self.assertEqual([r["write"] for r in result["nodes"]], ["observed", "confirmed"])
            self.assertTrue(all(r["status"] == "verified" for r in result["nodes"]))
            live["node-1"]["policy"] = dict(policy_revision=placement.digest("later"))
            with self.assertRaisesRegex(ValueError, "changed policy"):
                placement.execute(api, resume, {}, "probe", placement.manifest(resume, intent), file, prior)
            live["node-1"]["policy"] = dict(policy_revision=first["expectedRevision"])
            with self.assertRaisesRegex(ValueError, "unstarted"):
                placement.execute(api, resume, {}, "probe", placement.manifest(resume, intent), file, prior)
            self.assertEqual(len(writes), 2)

    def test_holds_and_verify_cannot_write_or_infer_continuity(self):
        item = dict(target(), fromLightweight=True)
        intent = dict(schema="fugue.edge-placement/v2", generation=1, mode="verify", dnsZone="example.test", nodes=[item])
        api = Mock(return_value={"node_policy": dict(snapshot(True), policy={"policy_revision": placement.digest("policy")})})
        with (tempfile.TemporaryDirectory() as temp, patch.object(placement, "observe", return_value=("", "", placement.digest("w"))),
              patch.object(placement, "updater_ready"), patch.dict(os.environ, GITHUB_RUN_ATTEMPT="1",
              GITHUB_RUN_ID="1", GITHUB_SHA="a"*40)):
            for status in ("held", "offline", "verified"):
                result = placement.manifest(intent, {})
                with patch.object(placement, "ready_identity", side_effect=None if status=="verified" else placement.Unavailable(status)):
                    placement.execute(api, intent, {}, "probe", result, Path(temp)/"status.json", {})
                self.assertEqual(result["nodes"][0]["status"], status)
                self.assertEqual(result["nodes"][0]["write"], "none")
                self.assertNotIn("baseline", result["nodes"][0])
        api.assert_called_once_with("GET", "/v1/cluster/node-policies/node-1")

    def test_requires_compatible_updater_for_exact_machine(self):
        good = dict(id="agent-1", cluster_node_name="node-1", machine_id="machine_01", status="active", updater_version="v57",
                    last_heartbeat_at=placement.fleet.front.now().isoformat())
        placement.updater_ready(Mock(return_value={"node_updaters": [good]}), target())
        for states in [[], [good, good], [dict(good, updater_version="v56")], [dict(good, machine_id="other")], [dict(good, id="old")]]:
            with self.assertRaises(ValueError):
                placement.updater_ready(Mock(return_value={"node_updaters": states}), target())

    def test_requires_live_workloads_and_exact_dedicated_toleration(self):
        pod = dict(metadata=dict(namespace="platform", uid="uid", name="web"),
                   spec=dict(containers=[dict(name="web")], tolerations=[]),
                   status=dict(phase="Running", containerStatuses=[dict(name="web", ready=True, containerID="process",
                                                                       imageID="image")]))
        for rule in [dict(key="other", value="edge"), dict(key=placement.DEDICATED, value="dns"),
                     dict(key=placement.DEDICATED, operator="Exists", effect="NoExecute")]:
            pod["spec"]["tolerations"] = [rule]
            with self.assertRaises(ValueError):
                placement.processes([pod], "platform")
        pod["spec"]["tolerations"] = [dict(key=placement.DEDICATED, value="edge", effect="NoSchedule")]
        self.assertEqual(placement.processes([pod], "platform"), {"uid": [("web", "process", "image")]})
        with self.assertRaises(ValueError):
            placement.processes([pod], "other")

    def test_no_local_tenant_storage_even_if_detached(self):
        spec = dict(storageClassName="local-path", claimRef=dict(namespace="workload"),
                    nodeAffinity={"required": {"nodeSelectorTerms": [{"matchExpressions": [{"values": ["node-1"]}]}]}})
        empty = {"items": []}
        for objects in [[{"items": [{"spec": {"nodeName": "node-1"}}]}],
                        [empty, {"items": [{"spec": {"ownerNodeID": "node-1"}}]}],
                        [empty, empty, {"items": [{"spec": spec, "status": {"phase": "Bound"}}]}]]:
            with patch.object(placement, "kubectl", side_effect=objects), self.assertRaises(ValueError):
                placement.check_storage("node-1", "platform")

    def test_authority_requires_tcp_and_udp_but_serial_may_advance(self):
        def answer(name, serial):
            return (0, (("example.test", 6, (name, "contact", serial)),), ())
        good = answer("ns", 1)
        for data in [(good, (2, (), ())), (good, answer("other", 1))]:
            with patch.object(placement.wire, "query", side_effect=data), self.assertRaises(ValueError):
                placement.dns_authority("192.0.2.1", "example.test")
        with patch.object(placement.wire, "query", side_effect=(good, answer("ns", 3))):
            self.assertEqual(placement.dns_authority("192.0.2.1", "example.test"), ("ns", "contact"))
