"""Exercise declaration gates and fenced pause without using a real kubeconfig."""

import copy
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest
from unittest import mock

from scripts import worker_relay_placement as placement


ROOT = Path(__file__).resolve().parent.parent
RELEASE = "fugue-worker-metrics-fixture"
MANAGER = f"{RELEASE}-enrollment"
PREFIX = f"{RELEASE}-direct-observation"
ROLE = f"clusterrole/{PREFIX}-kubelet"
RELAY = f"deployment/{PREFIX}-relay"
SCRAPER = f"deployment/{PREFIX}-scraper"
FIXTURE = {
    "schema": "fugue-worker-observation/v1",
    "state": "paused",
    "release": RELEASE,
    "relayRevision": "f" * 40,
    "values": {
        "enabled": True,
        "relay": {"node": "fixture-worker", "kubeletNodeUID": "12345678-0000-0000-0000-0123456789ab", "address": "10.42.9.1", "port": 19443, "image": "fixture/relay@sha256:" + "a" * 64, "secret": f"{RELEASE}-relay", "serverName": f"relay.{RELEASE}.internal", "kubeletOnly": True, "kubeletMetrics": True},
        "scraper": {"node": "fixture-scraper", "nodeUID": "12345678-0000-0000-0000-0123456789ac", "image": "fixture/prometheus@sha256:" + "b" * 64, "receiverAddress": "10.43.0.3", "secret": f"{RELEASE}-scraper", "clientName": f"scraper.{RELEASE}.internal"},
    },
}

KUBECTL = r'''#!/usr/bin/env python3
import json
import os
import sys
from pathlib import Path

state = Path(os.environ["WORKER_OBSERVATION_FIXTURE"])
current = json.loads(state.read_text())
args = sys.argv[1:]
def after(key):
    return args[args.index(key) + 1]
if "can-i" in args:
    assert after("can-i") == "get" and args[-1] == "--subresource=metrics", args
    role = current.get("clusterrole/" + os.environ["WORKER_TEST_PREFIX"] + "-kubelet", {})
    print("yes" if role.get("rules") else "no")
    sys.exit(0 if role.get("rules") else 1)
if "get" in args:
    obj = current.get(after("get"))
    if obj is not None and obj.get("spec", {}).get("replicas") == 0:
        status = obj["status"]
        if status.get("terminatingReplicas") == 1:
            result = json.dumps(obj)
            status.update(replicas=0, terminatingReplicas=0)
            state.write_text(json.dumps(current))
            print(result)
            sys.exit(0)
    if obj is not None:
        print(json.dumps(obj))
    sys.exit(0)
if "patch" in args:
    obj = current[after("patch")]
    expected = obj["metadata"]
    ops = json.loads(after("-p"))
    assert ops[:2] == [
        {"op": "test", "path": "/metadata/uid", "value": expected["uid"]},
        {"op": "test", "path": "/metadata/resourceVersion", "value": expected["resourceVersion"]},
    ], ops
    assert len(ops) == 3 and ops[2]["op"] == "replace", ops
    if ops[2]["path"] == "/rules":
        assert ops[2]["value"] == []
        obj["rules"] = []
    else:
        assert ops[2] == {"op": "replace", "path": "/spec/replicas", "value": 0}
        obj["spec"]["replicas"] = 0
        obj["metadata"]["generation"] += 1
        obj["status"] = {"observedGeneration": obj["metadata"]["generation"], "terminatingReplicas": 1}
    expected["resourceVersion"] = str(int(expected["resourceVersion"]) + 1)
    state.write_text(json.dumps(current))
    sys.exit(0)
raise AssertionError(args)
'''


def resource(kind, owned=True):
    obj = {"metadata": {"annotations": {"fugue.pro/worker-observation-release": RELEASE if owned else "unrelated"}, "generation": 1, "uid": f"{kind}-uid", "resourceVersion": "812", "managedFields": [{"manager": MANAGER, "operation": "Apply"}]}}
    if kind == "role":
        obj["rules"] = [{"resources": ["nodes/metrics"], "verbs": ["get"]}]
    else:
        obj.update(spec={"replicas": 1}, status={"observedGeneration": 1, "replicas": 1})
    return obj


class WorkerObservationTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        folder = Path(tmp.name)
        kubectl = folder / "kubectl"
        kubectl.write_text(KUBECTL)
        kubectl.chmod(0o700)
        self.config = folder / "worker-direct-observation-fixture.json"
        self.state = folder / "state.json"
        self.env = os.environ | {"PATH": str(folder) + os.pathsep + os.environ["PATH"], "WORKER_OBSERVATION_FIXTURE": str(self.state), "WORKER_TEST_PREFIX": PREFIX}

    def run_stage(self, config):
        self.config.write_text(json.dumps(config))
        return subprocess.run(["bash", "scripts/stage_worker_direct_observation.sh", str(self.config)], cwd=ROOT, env=self.env, capture_output=True, text=True, timeout=25)

    def enrolled_pair(self):
        config = dict(copy.deepcopy(FIXTURE), state="serving", edge={"tenant": "tenant_fixture"})
        relay = config["values"]["relay"]
        pod = {
            "nodeSelector": {"kubernetes.io/hostname": relay["node"], "fugue.io/tenant-id": "tenant_fixture"},
            "serviceAccountName": PREFIX + "-kubelet", "automountServiceAccountToken": False,
            "containers": [{"name": "relay", "image": relay["image"], "args": ["--kubelet-only"]}],
            "tolerations": [dict(key="fugue.io/tenant", operator="Equal", value="tenant_fixture", effect="NoSchedule")],
        }
        live = {
            "metadata": {"name": PREFIX + "-relay", "uid": "abc", "resourceVersion": "42", "generation": 1,
                         "annotations": {"fugue.pro/worker-observation-release": RELEASE},
                         "managedFields": [{"manager": MANAGER, "operation": "Apply"}]},
            "spec": {"strategy": {"type": "Recreate"}, "replicas": 1, "template": {"spec": pod}},
            "status": dict(observedGeneration=1, readyReplicas=1, availableReplicas=1, updatedReplicas=1),
        }
        return config, live

    def test_promoted_pair_only_changes_exact_placement(self):
        config, live = self.enrolled_pair()
        pod = live["spec"]["template"]["spec"]
        desired = placement.candidate(config, live)
        after = dict(live, spec=desired)
        self.assertIsNone(placement.candidate(config, after))
        with mock.patch.object(placement.scrape, "run", return_value=json.dumps(after)) as run:
            placement.patch(live, desired, dry=True)
            args = run.call_args.args[0]
            self.assertIn("--dry-run=server", args)
            ops = json.loads(args[args.index("-p") + 1])
            self.assertEqual([(op["op"], op["path"]) for op in ops],
                             [("test", "/metadata/uid"), ("test", "/metadata/resourceVersion"),
                              ("replace", "/spec/template/spec/tolerations")])
            self.assertEqual([op["value"] for op in ops[:2]], ["abc", "42"])
        self.assertEqual(len(pod["tolerations"]), 1)
        for change in ({"serviceAccountName": "wrong"}, {"nodeSelector": {}}, {"tolerations": []},
                       {"containers": [dict(pod["containers"][0], image="other")]}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                spec = dict(live["spec"], template={"spec": pod | change})
                placement.candidate(config, dict(live, spec=spec))

    def upgrade(self, edge):
        before, live = self.enrolled_pair()
        pod = live["spec"]["template"]["spec"]
        if edge:
            pod["tolerations"].append(placement.DEDICATED)
        else:
            del before["edge"], pod["nodeSelector"]["fugue.io/tenant-id"], pod["tolerations"]
            before["state"] = "compare"
            before["comparisonAttempt"] = 1
        after = copy.deepcopy(before)
        after.pop("comparisonAttempt", None)
        after["state"] = "serving"
        after["relayRevision"] = "b" * 40
        after["values"]["relay"]["image"] = "fixture/relay@sha256:" + "b" * 64
        return before, after, live

    def test_serving_image_change_is_fenced_and_reversible_on_both_placements(self):
        for edge in (False, True):
            with self.subTest(edge=edge):
                before, after, live = self.upgrade(edge)
                previous = placement.previous_image(after, before)
                desired = placement.candidate(after, live, previous)
                applied = dict(live, spec=desired)
                self.assertIsNone(placement.candidate(after, applied, previous))
                for source, target in ((live, applied), (applied, live)):
                    with mock.patch.object(placement.scrape, "run", return_value=json.dumps(target)) as run:
                        placement.patch(source, target["spec"], dry=True)
                        args = run.call_args.args[0]
                        ops = json.loads(args[args.index("-p") + 1])
                        self.assertEqual([op["path"] for op in ops], ["/metadata/uid", "/metadata/resourceVersion",
                                                                    "/spec/template/spec/containers/0/image"])
                        self.assertEqual(ops[2]["value"], target["spec"]["template"]["spec"]["containers"][0]["image"])
                with self.assertRaises(ValueError):
                    placement.candidate(after, live, "unknown")
                with self.assertRaises(ValueError):
                    placement.previous_image(after, dict(before, state="paused"))
                after["values"]["scraper"]["node"] = "other"
                with self.assertRaises(ValueError):
                    placement.previous_image(after, before)

    def test_image_verification_failure_only_rolls_back_own_generation(self):
        before, after, live = self.upgrade(False)
        self.config.write_text(json.dumps(after))
        (self.config.parent / "scrape-policy.json").write_text("{}")
        desired = placement.candidate(after, live, before["values"]["relay"]["image"])
        for generation in (2, 3):
            applied = dict(live, spec=desired, metadata=dict(live["metadata"], generation=2))
            current = dict(applied, metadata=dict(applied["metadata"], generation=generation))
            with mock.patch.object(placement, "check_direct"), mock.patch.object(placement, "wait_for_scrape_gap"), \
                 mock.patch.object(placement.scrape, "run", side_effect=[json.dumps(live), json.dumps(current)]), \
                 mock.patch.object(placement, "patch", return_value=applied) as patch, \
                 mock.patch.object(subprocess, "run", side_effect=[None, RuntimeError("missing samples"), None]):
                with self.assertRaisesRegex(RuntimeError, "missing samples"):
                    placement.reconcile(self.config, False, before)
                expected = [mock.call(live, desired, dry=True), mock.call(live, desired)]
                if generation == 2:
                    expected.append(mock.call(current, live["spec"]))
                self.assertEqual(patch.call_args_list, expected)

    def test_wait_for_both_jobs_before_replacing_one_listener(self):
        def ages(kubelet, cadvisor):
            return [{"metric": {"job": job}, "value": [1, str(age)]} for job, age in (
                (placement.scrape.KUBELET_DIRECT_JOB, kubelet), (placement.scrape.CADVISOR_DIRECT_JOB, cadvisor))]
        with mock.patch.object(placement.scrape, "query_prometheus", side_effect=[ages(53, 20), ages(5, 32), []]), \
             mock.patch.object(placement.time, "sleep") as sleep:
            placement.wait_for_scrape_gap("fixture")
            sleep.assert_called_once_with(11)
            with self.assertRaises(RuntimeError):
                placement.wait_for_scrape_gap("fixture")

    def test_serving_requires_both_promotions_of_current_incarnation(self):
        config = dict(FIXTURE, state="serving", edge={"tenant": "tenant_fixture"})
        nodes = {"fixture-worker": FIXTURE["values"]["relay"]["kubeletNodeUID"]}
        for kube, cad in [(nodes, {}), ({"fixture-worker": "replaced"}, nodes)]:
            with mock.patch.object(placement.scrape, "kubelet_direct_nodes", return_value=(kube, {})), \
                 mock.patch.object(placement.scrape, "cadvisor_direct_nodes", return_value=cad), \
                 mock.patch.object(placement.scrape, "run", side_effect=AssertionError), self.assertRaises(ValueError):
                placement.check_direct(config, {})

    def test_pause_is_fenced_and_idempotent(self):
        self.state.write_text(json.dumps({ROLE: resource("role"), RELAY: resource("relay"), SCRAPER: resource("scraper")}))
        result = self.run_stage(FIXTURE)
        self.assertEqual(result.returncode, 0, result.stderr)
        after = json.loads(self.state.read_text())
        self.assertEqual(after[ROLE]["rules"], [])
        self.assertEqual(after[RELAY]["spec"]["replicas"], 0)
        self.assertEqual(after[SCRAPER]["spec"]["replicas"], 0)
        self.assertEqual(after[RELAY]["status"]["terminatingReplicas"], 0)
        self.assertEqual(after[SCRAPER]["status"]["terminatingReplicas"], 0)
        result = self.run_stage(FIXTURE)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(self.state.read_text()), after)

    def test_foreign_resource_is_never_patched(self):
        foreign = resource("relay", owned=False)
        self.state.write_text(json.dumps({ROLE: resource("role"), RELAY: foreign, SCRAPER: resource("scraper")}))
        result = self.run_stage(FIXTURE)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("not managed by this enrollment", result.stderr)
        after = json.loads(self.state.read_text())
        self.assertEqual(after[RELAY], foreign)
        self.assertEqual(after[ROLE]["rules"], [])
        self.assertEqual(after[SCRAPER]["spec"]["replicas"], 0)

    def test_unknown_declaration_field_and_wrong_name_are_rejected_before_access(self):
        for config in (FIXTURE | {"allowEviction": True}, FIXTURE | {"release": "fugue-worker-metrics-other"}):
            result = self.run_stage(config)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout, "")
            self.assertEqual(result.stderr, "")

    def test_comparison_attempt_does_not_authorize_a_pause_or_invalid_attempt(self):
        for config in (FIXTURE | {"comparisonAttempt": 1}, FIXTURE | {"state": "compare", "comparisonAttempt": 0}, FIXTURE | {"state": "compare", "comparisonAttempt": "1"}, FIXTURE | {"state": "compare", "comparisonAttempt": 1.5}):
            with self.subTest(config=config):
                result = self.run_stage(config)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(result.stdout, "")
                self.assertEqual(result.stderr, "")

    def test_valid_comparison_attempt_still_checks_existing_privilege(self):
        self.state.write_text(json.dumps({ROLE: resource("role")}))
        result = self.run_stage(FIXTURE | {"state": "compare", "comparisonAttempt": 2})
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("A broader grant already applies", result.stderr)

    def test_cadvisor_sample_limit_is_scoped_and_bounded(self):
        self.state.write_text(json.dumps({ROLE: resource("role")}))
        for limit in (0, 35999, 48001, 40000.5, "42000", None, 42000):
            with self.subTest(limit=limit):
                values = FIXTURE["values"]
                config = FIXTURE | {"state": "compare", "values": values | {"scraper": values["scraper"] | {"cadvisorSampleLimit": limit}}}
                result = self.run_stage(config)
                self.assertNotEqual(result.returncode, 0)
                if limit == 42000:
                    self.assertIn("A broader grant already applies", result.stderr)
                else:
                    self.assertEqual(result.stdout + result.stderr, "")

    def test_full_worker_kubelet_comparison_does_not_remove_cadvisor_limits(self):
        if not shutil.which("helm"):
            self.skipTest("Helm is required for chart rendering")
        values = FIXTURE["values"]

        def render(worker_only, full):
            self.config.write_text(json.dumps(values | {"relay": values["relay"] | {"kubeletOnly": worker_only}, "scraper": values["scraper"] | {"fullWorkerKubeletMetrics": full}}))
            return subprocess.run(["helm", "template", RELEASE, "deploy/helm/fugue-direct-observation", "-f", str(self.config)], cwd=ROOT, capture_output=True, text=True, timeout=20)

        def job(output, name):
            # The embedded Prometheus YAML orders these job keys
            # alphabetically. Ignore the YAML document around it.
            match = re.search(rf"(?m)^( +)job_name: fugue-kubernetes-{name}-direct-canary\n", output)
            self.assertIsNotNone(match)
            indent = len(match[1])
            return re.split(rf"(?m)^ {{0,{indent - 1}}}[^ \n]", output[match.end():], maxsplit=1)[0]

        default, full = render(True, False), render(True, True)
        self.assertEqual(default.returncode, 0, default.stderr)
        self.assertEqual(full.returncode, 0, full.stderr)
        self.assertIn("metric_relabel_configs:", job(default.stdout, "nodes"))
        self.assertNotIn("metric_relabel_configs:", job(full.stdout, "nodes"))
        self.assertIn("sample_limit: 20000", job(full.stdout, "nodes"))
        self.assertEqual(job(full.stdout, "cadvisor"), job(default.stdout, "cadvisor"))
        self.assertNotEqual(render(False, True).returncode, 0)
        self.assertNotEqual(render(True, "true").returncode, 0)

    def test_edge_declaration_is_exact_even_on_the_pause_path(self):
        self.state.write_text("{}")
        declared = {"group": "edge-group-fixture", "tenant": "tenant_fixture", "workload": "static"}
        for edge in (None, {}, {"group": "edge-group-fixture", "workload": "static"}, declared | {"group": "any"}, declared | {"tenant": "*"}, declared | {"workload": "*"}, declared | {"allow": True}):
            with self.subTest(edge=edge):
                result = self.run_stage(FIXTURE | {"edge": edge})
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(result.stdout + result.stderr, "")
        result = self.run_stage(FIXTURE | {"edge": declared})
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_node_binding_keeps_edge_and_internal_admission_distinct(self):
        fixture = FIXTURE["values"]
        relay, scraper = fixture["relay"], fixture["scraper"]
        internal = {"fugue.io/shared-pool": "internal"}
        declared = {"group": "edge-group-fixture", "tenant": "tenant_fixture", "workload": "static"}
        taint = {"key": "fugue.io/tenant", "value": declared["tenant"], "effect": "NoSchedule"}
        dedicated = {"key": "fugue.io/dedicated", "value": "edge", "effect": "NoSchedule"}
        edge_labels = {"fugue.io/role.edge": "true", "fugue.io/node-health": "ready", "fugue.io/edge-location-status": "ready", "fugue.io/edge-group-id": declared["group"], "fugue.io/edge-workload": declared["workload"], "fugue.io/tenant-id": declared["tenant"]}

        def node(name, uid, labels):
            return {"metadata": {"name": name, "uid": uid, "labels": {"kubernetes.io/hostname": name, "fugue.io/node-mode": "managed-owned"} | labels}, "status": {"conditions": [{"type": "Ready", "status": "True"}, {"type": "DiskPressure", "status": "False"}]}}

        uid = relay["kubeletNodeUID"]
        for labels, edge, expected, changes, taints in (
            (internal, {}, True, {}, []),
            (internal, {}, False, {}, [taint]),
            (edge_labels, declared, True, {}, [taint]),
            (edge_labels, declared, True, {}, [taint, dedicated]),
            (edge_labels, declared, True, {}, [dedicated, taint]),
            (edge_labels, declared, False, {}, [dedicated]),
            (edge_labels, declared, False, {}, [taint, dedicated | {"value": "internal"}]),
            (edge_labels, declared, False, {}, [taint, dedicated | {"effect":"NoExecute"}]),
            (edge_labels, declared, False, {}, []),
            (edge_labels, declared, False, {}, [taint | {"value": "tenant_other"}]),
            (edge_labels, declared, False, {}, [taint, {"key": "unrelated", "effect": "NoExecute"}]),
            (edge_labels | {"fugue.io/tenant-id": "tenant_other"}, declared, False, {}, [taint]),
            (edge_labels, {}, False, {}, [taint]),
            (edge_labels, None, False, {}, [taint]),
            (internal, declared, False, {}, [taint]),
            (edge_labels | internal, declared, False, {}, [taint]),
            (edge_labels | {"fugue.io/edge-workload": "dynamic"}, declared, False, {}, [taint]),
            (edge_labels | {"fugue.io/edge-group-id": "edge-group-other"}, declared, False, {}, [taint]),
            (edge_labels | {"fugue.io/edge-location-status": "pending"}, declared, False, {}, [taint]),
            (edge_labels | {"fugue.io/node-mode": "byo"}, declared, False, {}, [taint]),
            (edge_labels | {"node-role.kubernetes.io/etcd": "true"}, declared, False, {}, [taint]),
            (edge_labels | {"node-role.kubernetes.io/control-plane": "true"}, declared, False, {}, [taint]),
            (edge_labels, declared, False, {"uid": "replaced"}, [taint]),
        ):
            with self.subTest(labels=labels, edge=edge, changes=changes, taints=taints):
                selected = node(relay["node"], uid, labels)
                selected["metadata"].update(changes)
                selected["spec"] = {"taints": taints}
                collector = node(scraper["node"], scraper["nodeUID"], internal)
                cmd = ["jq", "-e", "--arg", "n", relay["node"], "--arg", "a", uid, "--arg", "s", scraper["node"], "--arg", "b", scraper["nodeUID"], "--argjson", "edge", json.dumps(edge), "-f", "scripts/worker_direct_observation_nodes.jq"]
                result = subprocess.run(cmd, cwd=ROOT, input=json.dumps({"items": [collector, selected]}), text=True, capture_output=True, timeout=5)
                self.assertEqual(result.returncode, 0 if expected else 1, result.stderr)

    def test_render_changes_only_one_exact_relay_placement(self):
        def deployment(name):
            return {"kind": "Deployment", "metadata": {"name": name}, "spec": {"template": {"spec": {"nodeSelector": {"kubernetes.io/hostname": name}}}}}

        relay, scraper = deployment(RELAY), deployment(SCRAPER)
        resources = [relay, scraper, *({"kind": kind} for kind in ("ConfigMap", "ServiceAccount", "ClusterRole", "ClusterRoleBinding"))]
        cmd = ["jq", "-se", "--arg", "tenant", "tenant_fixture", "--arg", "relay", RELAY, "-f", "scripts/worker_direct_observation_placement.jq"]

        def render(items):
            return subprocess.run(cmd, cwd=ROOT, input="\n".join(map(json.dumps, items)), text=True, capture_output=True, timeout=5)

        output = render(resources)
        self.assertEqual(output.returncode, 0, output.stderr)
        live = json.loads(output.stdout)["items"]
        self.assertEqual(live[1:], resources[1:])
        pod = live[0]["spec"]["template"]["spec"]
        self.assertEqual(pod["nodeSelector"], {"kubernetes.io/hostname": RELAY, "fugue.io/tenant-id": "tenant_fixture"})
        self.assertEqual(pod["tolerations"], [
            {"key": "fugue.io/tenant", "operator": "Equal", "value": "tenant_fixture", "effect": "NoSchedule"},
            {"key": "fugue.io/dedicated", "operator": "Equal", "value": "edge", "effect": "NoSchedule"}])
        self.assertNotEqual(render([relay, relay, *resources[2:]]).returncode, 0)
        relay["spec"]["template"]["spec"]["tolerations"] = [{"operator": "Exists"}]
        self.assertNotEqual(render(resources).returncode, 0)

    def test_failure_snapshot_keeps_only_bounded_diagnostic_fields(self):
        prefix = "fugue-kubernetes-"
        raw = {"status": "success", "data": {"activeTargets": [
            {"scrapePool": prefix + "nodes-direct-canary", "health": "up", "lastError": "", "lastScrapeDuration": 0.12},
            {"scrapePool": prefix + "cadvisor-direct-canary", "health": "down", "lastError": "sample limit exceeded: sensitive-detail", "lastScrapeDuration": 0.42, "scrapeUrl": "https://private-address/", "labels": {"secret": "sensitive-label"}},
            {"scrapePool": "unrelated", "health": "up", "lastError": "sensitive-other"},
        ]}}
        result = subprocess.run(["jq", "-ce", "-f", "scripts/worker_direct_observation_targets.jq"], cwd=ROOT, input=json.dumps(raw), capture_output=True, text=True, check=True, timeout=5)
        self.assertEqual(json.loads(result.stdout), [{"job": prefix + "nodes-direct-canary", "health": "up", "durationSeconds": 0.12, "error": "none"}, {"job": prefix + "cadvisor-direct-canary", "health": "down", "durationSeconds": 0.42, "error": "sample_limit"}])

    def test_legacy_comparators_distinguish_health_missing_and_duplicate(self):
        nodes, cadvisor = "fugue-kubernetes-nodes", "fugue-kubernetes-cadvisor"

        def target(job, node="selected", health="up", error=""):
            return {"labels": {"job": job, "node": node}, "health": health, "lastError": error, "scrapeUrl": "https://private-address/"}

        cases = [
            ([target(nodes), target(cadvisor), target(cadvisor, "other")], ["ok", "ok"]),
            ([target(nodes), target(cadvisor, "other")], ["ok", "missing"]),
            ([target(nodes), target(nodes, health="down"), target(cadvisor)], ["duplicate", "ok"]),
            ([target(nodes, health="down", error="deadline exceeded private-address"), target(cadvisor, health="down", error="server returned HTTP status 503")], ["timeout", "http_status"]),
        ]
        for targets, expected in cases:
            with self.subTest(expected=expected):
                result = subprocess.run(["jq", "-ce", "--arg", "node", "selected", "-f", "scripts/worker_direct_observation_legacy.jq"], cwd=ROOT, input=json.dumps({"status": "success", "data": {"activeTargets": targets}}), capture_output=True, text=True, check=True, timeout=5)
                self.assertEqual(json.loads(result.stdout), [{"job": job, "outcome": outcome} for job, outcome in zip((nodes, cadvisor), expected)])


if __name__ == "__main__":
    unittest.main()
