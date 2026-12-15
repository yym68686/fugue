from copy import deepcopy
import json
import subprocess
import unittest
from unittest.mock import Mock, patch

from scripts import check_unselected_front_roll as guard
from scripts.check_unselected_front_roll import check_sessions


HEADER = "sl local_address rem_address st"
LISTENERS = "0: 00000000:0050 00000000:0000 0A\n1: 00000000:01BB 00000000:0000 0A"
SOCKET = "2: 0100007F:01BB 0100007F:AC01 01"


class RolloutSessionTests(unittest.TestCase):
    def test_only_live_listener_side_sessions_count(self):
        tcp = f"{HEADER}\n{LISTENERS}\n{SOCKET}\n{HEADER}\n"
        outbound = "3: 0100007F:ABCD 0100007F:6F1B 01"
        time_wait = "4: 0100007F:01BB 0100007F:AC01 06"
        self.assertEqual(check_sessions(f"{tcp}{outbound}\n{time_wait}\n", 1), 1)
        with self.assertRaisesRegex(ValueError, "exceeding authorized limit"):
            check_sessions(f"{tcp}{SOCKET}\n", 1)

    def test_retired_slot_requires_exact_empty_controller(self):
        config = dict(retired=True, daemonSetUID="controller", daemonSetGeneration=6)
        status = dict(observedGeneration=6, desiredNumberScheduled=0, numberReady=0,
                      currentNumberScheduled=0, numberMisscheduled=0)
        template = {"nodeSelector": {"fugue.io/retired-slot": "true"}, "containers": []}
        workload = {"metadata": {"uid": "controller", "generation": 6}, "status": status,
                    "spec": {"template": {"spec": template},
                             "updateStrategy": {"type": "RollingUpdate", "rollingUpdate": {"maxSurge": 0}}}}
        self.assertIsNone(guard.check_workload(config, workload, []))
        with self.assertRaisesRegex(ValueError, "retired Front still has Pods"):
            guard.check_workload(config, workload, [{}])
        with self.assertRaisesRegex(ValueError, "Front controller"):
            guard.check_workload(dict(config, daemonSetGeneration=5), workload, [])
        template["nodeSelector"] = {"kubernetes.io/hostname": "active"}
        with self.assertRaisesRegex(ValueError, "Front controller"):
            guard.check_workload(config, workload, [])

    def test_incomplete_inventory_never_means_zero(self):
        for tcp in (f"{HEADER}\n{LISTENERS}", f"{HEADER}\n{HEADER}"):
            with self.assertRaisesRegex(ValueError, "complete TCP inventories"):
                check_sessions(tcp, 1)


class ExecTransportTests(unittest.TestCase):
    def setUp(self):
        self.config = {"namespace": "test", "oldUID": "standby", "maxSessions": 0}
        self.old, self.serving = (self.pod(name) for name in ("standby", "serving"))
        self.tcp = f"{HEADER}\n{LISTENERS}\n{HEADER}\n"
        self.timeout = subprocess.TimeoutExpired(["kubectl"], 16)

    def pod(self, name, restart=0):
        return {"metadata": {"uid": name, "name": name}, "status": {"podIP": "192.0.2.1", "containerStatuses": [{"name": "edge-front", "containerID": name, "imageID": "example/front@sha256:test", "restartCount": restart, "state": {"running": {"startedAt": "2026-01-01T00:00:00Z"}}}]}}

    def test_retries_transport_and_rechecks_snapshot(self):
        with patch.object(guard, "snapshot", return_value=(self.old, self.serving)) as snapshot, \
                patch.object(guard.subprocess, "run", side_effect=[self.timeout, Mock(returncode=0, stdout=self.tcp)]) as run:
            self.assertEqual(guard.observe(self.config, object()), {"oldUID": "standby", "servingUID": "serving", "sessions": 0})
        self.assertEqual(snapshot.call_count, 3)
        self.assertEqual(run.call_args_list[0].kwargs["env"]["KUBECTL_REMOTE_COMMAND_WEBSOCKETS"], "false")
        self.assertNotIn("env", run.call_args_list[1].kwargs)

    def test_rejects_process_changes_before_retry_or_after_success(self):
        for effect, calls in ((self.timeout, 1), (Mock(returncode=0, stdout=self.tcp), 1)):
            with self.subTest(result=effect), patch.object(guard, "snapshot", side_effect=[(self.old, self.serving), (self.pod("standby", 1), self.serving)]), \
                    patch.object(guard.subprocess, "run", side_effect=[effect]) as run:
                with self.assertRaisesRegex(ValueError, "Front process"):
                    guard.observe(self.config, object())
                self.assertEqual(run.call_count, calls)

    def test_successful_but_incomplete_or_nonzero_inventory_is_never_retried(self):
        for raw in (self.tcp + SOCKET, HEADER):
            with self.subTest(raw=raw), patch.object(guard, "snapshot", return_value=(self.old, self.serving)), \
                    patch.object(guard.subprocess, "run", return_value=Mock(returncode=0, stdout=raw)) as run:
                with self.assertRaises(ValueError):
                    guard.observe(self.config, object())
                run.assert_called_once()

    def test_all_transport_errors_fail_closed(self):
        with patch.object(guard, "snapshot", return_value=(self.old, self.serving)), \
                patch.object(guard.subprocess, "run", side_effect=[self.timeout, Mock(returncode=1), self.timeout]):
            with self.assertRaisesRegex(ValueError, "timeout, exit 1, timeout"):
                guard.observe(self.config, object())


class PinnedTransportTests(unittest.TestCase):
    def test_verified_drain_is_bound_to_the_other_front_before_and_after_inventory(self):
        digest = "sha256:" + "1" * 64
        cfg = dict(self.config, address="8.8.8.8")
        cfg.update(unready=True, verifyImagesBeforeRoll=True, probeFollowsServing=True,
                   retainedDrain={"journalDigest": digest, "guardian": {
                       "deployment": "test-guardian", "source": "2" * 40, "imageDigest": "sha256:" + "3" * 64}})
        guard.validate(cfg)
        with self.assertRaises(ValueError):
            guard.validate({k: v for k, v in cfg.items() if k != "unready"})
        fixed = {k: v for k, v in cfg.items() if k != "unready"}
        fixed["workerListeners"] = {s: {"caddyImage": "proxy@sha256:" + s * 64, "isolated": True} for s in "ab"}
        guard.validate(fixed)
        with self.assertRaises(ValueError):
            guard.validate(dict(fixed, maxSessions=1))
        recipient = dict(group=cfg["group"], node=cfg["node"], pod_uid=cfg["frontUID"], incarnation="current")
        activation = {"generation": 9}
        journal = dict(digest=digest, fixed_transport=True, recipient=recipient,
                       service_uid=cfg["serving"]["uid"], probe_service_uid=cfg["probe"]["uid"])
        status = dict(phase="claimed", journal_digest=digest, journal=journal,
                      plan=dict(journal_digest=digest, scope="node_local_keep_predecessor", probe_protocol="independent_canary_v1"),
                      result=dict(journal_digest=digest, outcome="verified", activation=activation, drain_start="2026-01-01T12:30:00Z"))
        guard.verify_retained_drain(cfg, status, recipient, activation)
        for key, bad in [
            ("phase", "archived"), ("result", None), ("front_drain", {"forced_connections": 1}),
            ("journal_digest", "another"), ("plan", dict(status["plan"], retirement={"pending": True})),
            ("plan", dict(status["plan"], scope="other")), ("plan", dict(status["plan"], probe_protocol="other")),
            ("result", dict(status["result"], outcome="reverted")), ("result", dict(status["result"], drain_start=None)),
            ("result", dict(status["result"], activation={"generation": 8})),
            ("journal", dict(journal, fixed_transport=False)), ("journal", dict(journal, probe_service_uid="other")),
            ("journal", dict(journal, recipient=dict(recipient, pod_uid=cfg["oldUID"]))),
        ]:
            with self.subTest(field=key, value=bad), self.assertRaises(ValueError):
                guard.verify_retained_drain(cfg, {**status, key: bad}, recipient, activation)

        cluster = Mock()
        current = {"spec": {"containers": [{"name": "edge-front"}]}}
        prepared = {"metadata": {}, "data": {"journal.json": json.dumps(journal)}}
        with patch.object(guard.handoff, "ActiveCluster") as actors, patch.object(guard.handoff, "require_drain_mode"), \
                patch.object(guard.transport.front, "node_worker_recipient", return_value=recipient), \
                patch.object(guard.transport.front, "state", return_value=activation):
            actors.return_value.exec_guardian.return_value = json.dumps(status)
            cluster.get.side_effect = [prepared, None]
            guard.check_authority(cfg, cluster, current)
            cluster.get.side_effect = [None, prepared, None]
            guard.check_authority(cfg, cluster, current)
            cluster.get.side_effect = [prepared, {"metadata": {}}]
            with self.assertRaisesRegex(ValueError, "shared authority changed"):
                guard.check_authority(cfg, cluster, current)
            cluster.get.side_effect = [{"metadata": {}, "data": {"journal.json": "{}"}}]
            with self.assertRaisesRegex(ValueError, "shared authority changed"):
                guard.check_authority(cfg, cluster, current)
            actors.return_value.exec_guardian.return_value = json.dumps({"phase": "archived"})
            guard.check_authority(cfg, cluster, current)
            cluster.no_worker_transaction.assert_called_once_with()

    def setUp(self):
        def uid(value):
            return "80000000-1000-1000-1000-" + f"{value:012d}"

        # Public IP syntax is separately checked; this fixture tests only the
        # transport selection/digest and authorization boundaries.
        self.config = {"schema": guard.PINNED_TRANSPORT, "namespace": "test", "group": "test-group", "node": "test-node", "address": "192.0.2.1", "daemonSet": "standby", "daemonSetUID": uid(1), "daemonSetGeneration": 5, "oldUID": uid(2), "frontUID": uid(3), "maxSessions": 0, "probeFollowsServing": False}
        self.services = {}
        kube = guard.transport.kube
        stage = guard.transport.stage
        for i, key in enumerate(("serving", "probe"), 4):
            probe = key == "probe"
            spec = {"selector": {"slot": "active"}, "externalIPs": [self.config["address"]], "ports": [{"name": key, "protocol": "TCP", "port": 15443 if probe else 443, "targetPort": 443}], "type": "ClusterIP", "externalTrafficPolicy": "Local"}
            digest = kube.digest(kube.service_projection(spec, probe=probe))
            self.config[key] = {"name": key, "uid": uid(i), "generation": 1, "digest": digest}
            self.services[key] = {"metadata": {"namespace": "test", "name": key, "uid": uid(i), "labels": {"app.kubernetes.io/managed-by": kube.MANAGER if probe else stage.MANAGER}, "annotations": {kube.GENERATION: "1", kube.DIGEST: digest}}, "spec": spec}
        self.services["serving"]["metadata"]["annotations"]["transport.fugue.dev/phase"] = "serving"
        self.active = {"metadata": {"uid": self.config["frontUID"]}}
        self.old = {"metadata": {"labels": {"slot": "standby"}}, "status": {"podIP": "192.0.2.2"}}

    def test_replacement_requires_the_node_on_the_pod_without_changing_the_owner_selector(self):
        labels = {"slot": "standby"}
        template = {"metadata": {"labels": labels},
                    "spec": {"nodeSelector": {"kubernetes.io/hostname": self.config["node"]}}}
        manifest = {"items": [{"kind": "DaemonSet", "metadata": {"name": "standby"},
                               "spec": {"selector": {"matchLabels": dict(labels)}, "template": template}}]}
        with self.assertRaisesRegex(ValueError, "serving node"):
            guard.replacement_labels(self.config, manifest)
        labels["fugue.io/edge-node"] = self.config["node"]
        self.assertEqual(guard.replacement_labels(self.config, manifest), labels)
        labels["fugue.io/edge-node"] = "another"
        with self.assertRaisesRegex(ValueError, "serving node"):
            guard.replacement_labels(self.config, manifest)

    def test_pins_legacy_probe_without_relaxing_selector_or_endpoint_rules(self):
        c = guard.transport.Cluster(self.config)
        c.get = Mock(side_effect=lambda _, name: self.services[name])
        c.list = Mock(side_effect=lambda resource, *_: {"pods": [self.active], "services": list(self.services.values()), "endpointslices": []}[resource])
        with patch.object(guard.transport.stage, "selected_endpoint_witness") as endpoints:
            self.assertEqual(guard.pinned_ingress(c, {"slot": "standby"}, self.old), self.active)
            self.assertEqual(endpoints.call_count, 2)
            with self.assertRaisesRegex(ValueError, "selector could admit"):
                guard.pinned_ingress(c, {"slot": "active"}, self.old)
            with self.assertRaisesRegex(ValueError, "selector could admit"):
                guard.pinned_ingress(c, {"slot": "standby"}, self.old, {"slot": "active"})
            with self.assertRaisesRegex(ValueError, "immutable binding"):
                c.ingress({"slot": "standby"}, self.old)
            probe = self.services["probe"]["metadata"]["annotations"]
            probe[guard.transport.kube.FOLLOWS_SERVING] = self.config["serving"]["uid"]
            with self.assertRaisesRegex(ValueError, "probe Service selected"):
                guard.pinned_ingress(c, {"slot": "standby"}, self.old)
            self.config["probeFollowsServing"] = True
            self.assertEqual(guard.pinned_ingress(c, {"slot": "standby"}, self.old), self.active)
            self.config["probe"]["digest"] = "sha256:" + "a" * 64
            with self.assertRaisesRegex(ValueError, "immutable binding"):
                guard.pinned_ingress(c, {"slot": "standby"}, self.old)

    def test_unready_is_a_running_standby_with_no_traffic(self):
        config = dict(self.config, address="8.8.8.8", unready=True, verifyImagesBeforeRoll=True, probeFollowsServing=True)
        guard.validate(config)
        for change in (dict(maxSessions=1), dict(retired=True), dict(verifyImagesBeforeRoll=False),
                       dict(probeFollowsServing=False), dict(unready=False)):
            with self.assertRaises(ValueError):
                guard.validate(dict(config, **change))
        spec = {"nodeSelector": {"kubernetes.io/hostname": config["node"]}, "containers": []}
        workload = {"metadata": {"uid": config["daemonSetUID"], "generation": 5},
                    "status": dict(observedGeneration=5, desiredNumberScheduled=1, currentNumberScheduled=1,
                                   numberReady=0, numberMisscheduled=0, updatedNumberScheduled=1, numberUnavailable=1),
                    "spec": {"template": {"spec": spec}, "updateStrategy": {"type": "RollingUpdate",
                              "rollingUpdate": {"maxSurge": 0}}}}
        owner = dict(controller=True, name=config["daemonSet"], uid=config["daemonSetUID"], kind="DaemonSet")
        front = dict(name="edge-front", ready=False, state={"running": {}})
        helper = dict(name="diagnostic-renewer", ready=True, state={"running": {}})
        old = {"metadata": {"uid": config["oldUID"], "ownerReferences": [owner]},
               "spec": {"nodeName": config["node"], "containers": []},
               "status": {"phase": "Running", "containerStatuses": [front, helper]}}
        self.assertEqual(guard.check_workload(config, workload, [old]), old)
        with self.assertRaises(ValueError):
            guard.check_workload(self.config, workload, [old])
        for change in (dict(numberReady=1), dict(numberMisscheduled=1), dict(updatedNumberScheduled=0)):
            with self.assertRaises(ValueError):
                guard.check_workload(config, dict(workload, status=dict(workload["status"], **change)), [old])
        for changes in ([front, dict(helper, ready=False)], [dict(front, state={}), helper], [helper]):
            with self.assertRaises(ValueError):
                guard.check_workload(config, workload, [dict(old, status=dict(old["status"], containerStatuses=changes))])

    def test_v2_declaration_requires_digests_and_explicit_coupling(self):
        reviewed = {**self.config, "address": "8.8.8.8"}
        self.assertEqual(guard.validate(reviewed), reviewed)
        opted_in = {**reviewed, "verifyImagesBeforeRoll": True}
        self.assertEqual(guard.validate(opted_in), opted_in)
        for invalid in (False, 1, "true", None):
            with self.subTest(image_check=invalid), self.assertRaisesRegex(ValueError, "explicitly enabled"):
                guard.validate({**reviewed, "verifyImagesBeforeRoll": invalid})
        without_digest = deepcopy(reviewed)
        del without_digest["probe"]["digest"]
        with self.assertRaisesRegex(ValueError, "exact ingress"):
            guard.validate(without_digest)
        with self.assertRaisesRegex(ValueError, "exact unselected"):
            guard.validate({**reviewed, "probeFollowsServing": "false"})


class WorkerIngressTests(unittest.TestCase):
    def setUp(self):
        import json
        self.config = {"node": "node", "group": "group", "daemonSet": "front", "namespace": "system"}
        common = {"app.kubernetes.io/name": "test", "app.kubernetes.io/instance": "fixture",
                  "fugue.io/edge-node": "node", "fugue.io/edge-group-id": "group"}
        self.front = {**common, "app.kubernetes.io/component": "edge-client-front-test"}
        self.pods, self.policies, pins, env = [], [], [], []
        for slot, start in (("a", 18080), ("b", 38080)):
            ports = [start, start + 363]
            pin = {"slot": slot, "source": slot * 40, "image": "sha256:" + slot * 64}
            pins.append(pin)
            for kind, port in zip(("HTTP", "HTTPS"), ports):
                env.append({"name": "FUGUE_EDGE_FRONT_SLOT_" + slot.upper() + "_" + kind + "_PORT", "value": str(port)})
            target = {**common, "app.kubernetes.io/component": "edge-worker-" + slot, "fugue.io/edge-slot": slot}
            self.policies.append({"metadata": {"name": "worker-" + slot},
                                  "spec": {"podSelector": {"matchLabels": target}, "policyTypes": ["Ingress"]}})
            image = "test@" + pin["image"]
            caddy = {"name": "caddy", "image": image, "ports": [
                {"hostPort": p, "containerPort": p, "protocol": "TCP"} for p in ports]}
            self.pods.append({"metadata": {"labels": target, "annotations": {"fugue.pro/source-commit": pin["source"]}},
                              "spec": {"nodeName": "node", "containers": [caddy]},
                              "status": {"phase": "Running", "containerStatuses": [{"name": "caddy", "ready": True, "imageID": image}]}})
        binding = {"schema": "fugue.worker-transport-fixed/v1", "node": "node", "group": "group", "retained": pins}
        env.append({"name": "FUGUE_EDGE_FRONT_WORKER_TRANSPORT", "value": json.dumps(binding)})
        template = {"metadata": {"labels": self.front}, "spec": {"nodeSelector": {"kubernetes.io/hostname": "node"},
                    "containers": [{"name": "edge-front", "env": env}]}}
        self.manifest = {"items": [{"kind": "DaemonSet", "metadata": {"name": "front"}, "spec": {"template": template}}]}
        self.cluster = Mock()
        self.cluster.list.side_effect = lambda kind, *_: self.pods if kind == "pods" else self.policies

    def test_both_exact_worker_paths_are_required_before_rollout(self):
        check = guard.check_worker_ingress
        with self.assertRaisesRegex(ValueError, "both pinned"):
            check(self.config, self.manifest, self.cluster)
        self.manifest["items"].extend(guard.worker_ingress(self.config, self.manifest, self.pods, self.policies))
        check(self.config, self.manifest, self.cluster)
        for policy in self.manifest["items"][1:]:
            rule, = policy["spec"]["ingress"]
            self.assertEqual(rule["from"], [{"podSelector": {"matchLabels": self.front}}])
            self.assertNotIn(7832, [p["port"] for p in rule["ports"]])
        invalid = deepcopy(self.manifest)
        invalid["items"][1]["spec"]["ingress"][0]["from"] = [{}]
        with self.assertRaisesRegex(ValueError, "both pinned"):
            check(self.config, invalid, self.cluster)
        self.policies.pop()
        with self.assertRaisesRegex(ValueError, "ingress boundary"):
            check(self.config, self.manifest, self.cluster)

    def test_never_infer_access_from_a_recycled_port(self):
        self.pods[0]["spec"]["containers"][0]["ports"][0]["hostPort"] = 12345
        with self.assertRaisesRegex(ValueError, "listener identity"):
            guard.check_worker_ingress(self.config, self.manifest, self.cluster)
        self.pods[0]["metadata"]["annotations"]["fugue.pro/source-commit"] = "c" * 40
        with self.assertRaisesRegex(ValueError, "pin does not select"):
            guard.check_worker_ingress(self.config, self.manifest, self.cluster)

    def configure_fixed_rotation(self):
        import json

        env = self.manifest["items"][0]["spec"]["template"]["spec"]["containers"][0]["env"]
        binding = json.loads(env[-1]["value"])
        binding["schema"] = "fugue.worker-transport-fixed/v2"
        env[-1]["value"] = json.dumps(binding)
        self.config["workerListeners"] = {}
        for pin, pod in zip(binding["retained"], self.pods):
            slot = pin["slot"]
            image = "proxy@sha256:" + "f" * 64
            self.config["workerListeners"][slot] = {"caddyImage": image, "isolated": slot == "b"}
            caddy = pod["spec"]["containers"][0]
            worker_image = caddy["image"]
            pod["spec"]["containers"].append({"name": "edge", "image": worker_image})
            statuses = pod["status"]["containerStatuses"]
            statuses.append({"name": "edge", "ready": True, "imageID": worker_image})
            caddy["image"] = statuses[0]["imageID"] = image
            if slot == "b":
                for item, port in zip(env[2:4], (28080, 28443)):
                    item["value"] = str(port)
                for item, port in zip(caddy["ports"], (28080, 28443)):
                    item.update(hostPort=port, containerPort=port)
        self.policies.pop(0)
        self.manifest["items"].extend(guard.worker_ingress(self.config, self.manifest, self.pods, self.policies))

    def test_rotation_adds_only_missing_source_to_existing_boundary(self):
        self.configure_fixed_rotation()
        guard.check_worker_ingress(self.config, self.manifest, self.cluster)
        _, policy = self.manifest["items"]
        self.assertEqual(policy["spec"]["podSelector"], self.policies[0]["spec"]["podSelector"])
        rule, = policy["spec"]["ingress"]
        self.assertEqual(rule["from"], [{"podSelector": {"matchLabels": self.front}}])
        self.assertEqual(rule["ports"], [{"protocol": "TCP", "port": 28080}, {"protocol": "TCP", "port": 28443}])
        self.policies.append({"spec": {"podSelector": {}, "policyTypes": ["Egress"]}})
        guard.check_worker_ingress(self.config, self.manifest, self.cluster)
        self.policies.append({"spec": {"podSelector": {}, "policyTypes": ["Ingress"]}})
        with self.assertRaisesRegex(ValueError, "unisolated"):
            guard.check_worker_ingress(self.config, self.manifest, self.cluster)

    def test_rotation_requires_separate_listener_and_worker_identities(self):
        self.configure_fixed_rotation()
        for index in (0, 1):
            with self.subTest(container=index):
                status = self.pods[1]["status"]["containerStatuses"][index]
                old = status["imageID"]
                status["imageID"] = "other@sha256:" + "e" * 64
                with self.assertRaisesRegex(ValueError, "identity|process"):
                    guard.check_worker_ingress(self.config, self.manifest, self.cluster)
                status["imageID"] = old
        self.policies.clear()
        with self.assertRaisesRegex(ValueError, "ingress boundary"):
            guard.check_worker_ingress(self.config, self.manifest, self.cluster)
