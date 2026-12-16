import copy
import unittest
from unittest.mock import Mock, patch

from scripts import apply_edge_placement as placement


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

    def test_never_writes_for_hold_or_converged_target(self):
        api = Mock()
        with patch.object(placement, "observe", side_effect=[None, (True, ("ip", "selected", {}))]):
            for _ in range(2):
                placement.reconcile(api, dict(dnsZone="example.test"), {}, "probe", target())
        api.assert_not_called()

    @patch.object(placement, "assert_current")
    @patch.object(placement, "updater_ready")
    @patch.object(placement, "ready_identity", return_value=({}, "address", "selected"))
    def test_exactly_one_scoped_write_and_no_replay_on_uncertain_outcome(self, identity, updater, current):
        item = target()
        for after in ("selected", "other", "lost-reply", "rollback"):
            desired = after != "rollback"
            before = not desired, ("address", "selected", {"process": "one"})
            result = desired, ("address", "selected" if after == "rollback" else after, {"process": "one"})
            api = Mock(return_value={"cluster_node": snapshot(desired)})
            if after == "lost-reply":
                api.side_effect = TimeoutError()
            with self.subTest(after=after), patch.object(placement, "observe", side_effect=[before, result]):
                args = (api, dict(dnsZone="example.test"), {}, "probe", dict(item, lightweight=desired))
                if after in ("selected", "rollback"):
                    placement.reconcile(*args)
                else:
                    with self.assertRaises(TimeoutError if after == "lost-reply" else ValueError):
                        placement.reconcile(*args)
                api.assert_called_once_with("PATCH", "/v1/cluster/nodes/node-1/policy",
                                            {"expected_machine_id": item["machine"], "lightweight_edge": desired})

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
