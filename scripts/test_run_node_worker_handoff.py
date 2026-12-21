import copy
import hashlib
import json
from pathlib import Path
from subprocess import TimeoutExpired
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from scripts import run_node_worker_handoff as driver
from scripts import replace_idle_worker_slot as idle
from scripts import edge_node_participation as participation
from scripts.test_node_worker_handoff import Fixture

TEST_ENVIRONMENT = "unit"


class IdleSlotPreparationTests(unittest.TestCase):
    def test_expired_installation_requires_no_cutover_and_the_exact_idle_process(self):
        proof = dict(component="edge-worker-spare", source="a"*40, imageDigest="sha256:"+"b"*64,
                     caddyDigest="sha256:"+"c"*64, releaseDigest="release", journalDigest="journal",
                     archiveUID="archive", resultUID="result")
        c = dict(active=dict(generation=9, podUID="serving"), old=dict(podUID="idle"),
                 front=dict(podUID="front"), slot="b", expiredInstallation=proof)
        pod = dict(metadata=dict(uid="idle", creationTimestamp="2025-01-02T00:00:00Z"))
        state = dict(generation=9, active_slot="a", updated_at="2025-01-01T00:00:00Z")
        prep = dict(schema="edge-worker-publication-preparation/v1", previous=state, target_slot="b",
                    worker_source_commit=proof["source"], worker_image_digest=proof["imageDigest"],
                    bundle_generation="bundle", created_at="2025-01-03T00:01:00Z", expires_at="2025-01-03T00:06:00Z")
        archive = dict(candidate_worker_uid="idle", predecessor_worker_uid="serving", candidate_process="process",
                       candidate_component=proof["component"], release_digest="release", expected=state,
                       recipient=dict(pod_uid="front"), fixed_rotation=True, fixed_transport=True,
                       created_at="2025-01-03T00:00:00Z",
                       candidate=driver.candidate_wire(dict(proof, slot="b", bundleGeneration="bundle")))
        result = dict(outcome="expired_without_cutover", activation=state)
        binding = dict(candidate_worker_uid="serving", predecessor_worker_uid="older", expected=dict(generation=8),
                       recipient=dict(pod_uid="front"))
        bindings = dict(schema="fugue.worker-fixed-bindings/v1", journals=[binding])
        with patch.object(idle, "guardian_outcome", return_value=(archive, result)), \
                patch.object(driver, "worker_process", return_value="process"), patch.object(driver, "pin_image") as pin:
            idle.require_expired(c, pod, state, prep, bindings, None)
            pin.assert_any_call(pod, "edge", proof["source"], proof["imageDigest"])
            pin.assert_any_call(pod, "caddy", proof["source"], proof["caddyDigest"])
            for target, key, value in (
                (result, "outcome", "verified"), (result, "activation", dict(state, generation=10)),
                (archive, "candidate_worker_uid", "other"), (archive, "candidate_process", "restarted"),
                (archive, "release_digest", "new-release"), (archive, "fixed_rotation", False),
                (prep, "expires_at", "2999-01-01T00:00:00Z"), (prep, "target_slot", "a"),
                (prep, "previous", dict(state, generation=8)), (prep, "bundle_generation", "changed"),
                (binding, "predecessor_worker_uid", "idle"), (binding, "candidate_worker_uid", "idle"),
            ):
                with self.subTest(key=key), patch.dict(target, {key: value}), self.assertRaises(ValueError):
                    idle.require_expired(c, pod, state, prep, bindings, None)

    def test_unselected_installation_cannot_borrow_an_older_pods_outcome(self):
        proof = dict(component="edge-worker-spare", source="b"*40, imageDigest="sha256:"+"c"*64,
                     caddyDigest="sha256:"+"d"*64, recordDigest="sha256:"+"e"*64, recordUID="record",
                     releaseDigest="release", releasePlanDigest="plan", process="process")
        config = dict(namespace="system", active=dict(generation=5, podUID="selected"), slot="b",
                      old=dict(podUID="idle", controllerUID="controller", controller="worker"), front=dict(podUID="front"),
                      unselectedInstallation=proof)
        previous = dict(old=dict(podUID="earlier"), expiredInstallation={})
        state = dict(generation=5, updated_at="2025-06-01T00:00:00Z")
        prep = dict(expires_at="2025-06-01T10:00:00Z", worker_source_commit="old", worker_image_digest="old")
        pod = dict(metadata=dict(uid="idle", creationTimestamp="2025-06-02T00:00:00Z"))
        binding = dict(candidate_worker_uid="selected", predecessor_worker_uid="retired",
                       expected=dict(generation=4), recipient=dict(pod_uid="front"))
        bindings = dict(schema="fugue.worker-fixed-bindings/v1", journals=[binding])
        ds = dict(kind="DaemonSet", metadata=dict(name="worker"), spec=dict(template=dict(
            spec=dict(containers=[dict(name="caddy", image="proxy@" + proof["caddyDigest"])]))))
        record = dict(metadata=dict(uid="record", namespace="system"), immutable=True,
                      data={"forward.json": json.dumps(dict(items=[ds]))})
        cluster = unittest.mock.Mock()
        cluster.get.return_value = record
        def verify():
            idle.require_unselected(config, pod, state, prep, bindings, cluster, "release")
        with patch.object(idle, "previous_installation", return_value=previous), \
             patch.object(idle, "expired_journal") as archive, patch.object(driver, "pin_image"), \
             patch.object(driver, "worker_process", return_value="process"), patch.object(idle, "installation_bytes", return_value=b"guard"), \
             patch.object(idle.subprocess, "run") as check:
            verify()
            archive.assert_called_once_with(previous, state, prep, cluster)
            self.assertEqual(check.call_args.args[0], ["release", "verify-idle-installation"])
            self.assertTrue(check.call_args.kwargs["check"])
            self.assertEqual(json.loads(check.call_args.kwargs["input"])["controllerUID"], "controller")
            for obj, key, value in (
                (previous["old"], "podUID", "idle"), (prep, "expires_at", pod["metadata"]["creationTimestamp"]),
                (prep, "worker_source_commit", proof["source"]), (prep, "worker_image_digest", proof["imageDigest"]),
                (binding, "candidate_worker_uid", "idle"), (binding, "predecessor_worker_uid", "idle"),
                (record, "immutable", False), (record["metadata"], "uid", "different"), (proof, "process", "restarted"),
            ):
                with self.subTest(key=key), patch.dict(obj, {key:value}), self.assertRaises(ValueError):
                    verify()
            self.assertEqual(check.call_count, 1)
            with patch.dict(proof, caddyDigest="sha256:" + "f"*64), self.assertRaises(ValueError):
                verify()

    def test_ingress_check_rejects_moved_predecessor_before_any_write(self):
        c = dict(node='target', nodeUID='original', group='pool', front=dict(podUID='front', source='source', imageDigest='digest'),
                 active=dict(podUID='worker', generation=4, source='release', imageDigest='digest'), probeIngress={})
        k, live = unittest.mock.Mock(), unittest.mock.Mock()
        k.get.return_value = {'immutable': True}
        live.service_front.return_value = ({'metadata': {'uid':'front'}}, None)
        live.worker_at.return_value = {'metadata': {'uid':'worker'}}
        physical = {'metadata': {'uid':'original', 'name':'target', 'labels':{'kubernetes.io/hostname':'target',
                     'fugue.io/edge-group-id':'pool', 'fugue.io/role.edge':'true'}},
                    'status': {'conditions':[{'type':'Ready','status':'True'}]}}
        activation = dict(active_slot='b', generation=4, worker_source_commit='release', worker_image_digest='digest')
        with patch.object(idle.front, 'read', return_value=physical), patch.object(idle.front, 'state', return_value=activation), \
             patch.object(idle.handoff, 'pin_image'), patch.object(idle.handoff, 'worker_process', return_value='process'):
            self.assertEqual(idle.check_ingress(c, k, live)[2], 'process')
            live.require_probe_ingress.assert_called_once()
            with patch.dict(physical["metadata"], annotations={participation.ANNOTATION: "held"}), self.assertRaisesRegex(ValueError, "release hold"):
                idle.check_ingress(c, k, live)
            activation['generation'] += 1
            with self.assertRaisesRegex(ValueError, 'inactive slot'):
                idle.check_ingress(c, k, live)
            physical['metadata']['uid'] = 'replaced'
            with self.assertRaisesRegex(ValueError, 'node changed'):
                idle.check_ingress(c, k, live)
            k.write_exclusion.assert_not_called()

    def test_overlap_port_requires_exact_live_activation_and_target(self):
        cfg = dict(namespace='edge', front=dict(address='192.0.2.8'), overlapPredecessor=True)
        expected = dict(active_slot='b', generation=14, bundle_generation='bundle', worker_source_commit='release',
                        worker_image_digest='image', authority='edge-control')
        physical = dict(active_slot='b', activation_generation=14, bundle_generation='bundle', worker_source_commit='release',
                        worker_image_digest='image', route_authority='edge-control', https_target='192.0.2.8:38443')
        with patch.object(driver, 'peer_serving_identity', return_value=physical) as read:
            self.assertEqual(driver.serving_predecessor({}, {}, expected), 28443)
            read.assert_not_called()
            self.assertEqual(driver.serving_predecessor(cfg, {}, expected), 38443)
            read.assert_called_once_with('edge', {}, physical=True)
            for key, value in [('https_target', '192.0.2.8:28443'), ('https_target', '192.0.2.9:38443'),
                               ('activation_generation', 13), ('active_slot', 'a'), ('worker_image_digest', 'changed'),
                               ('bundle_generation', 'expired')]:
                with self.subTest(key=key, value=value), self.assertRaisesRegex(ValueError, 'overlap predecessor'):
                    read.return_value = dict(physical, **{key: value})
                    driver.serving_predecessor(cfg, {}, expected)

    def test_retired_workload_binds_empty_controller_and_protected_ingresses(self):
        policy = dict(schema='fugue.edge-workload-retire/v1', namespace='edge', generation=1,
                      protectedServices=['public', 'probe'], workloads=[dict(kind='DaemonSet', name='old', reason='idle')])
        labels = {'fugue.io/edge-node': 'west', 'fugue.io/edge-slot': 'a', 'fugue.io/edge-group-id': 'group'}
        pod = dict(nodeSelector={'fugue.io/retired-slot': 'true'}, affinity=idle.parking.node_affinity('west', 'In'),
                   containers=[dict(ports=[dict(hostPort=18080), dict(hostPort=18443)])])
        template = dict(metadata=dict(labels=labels), spec=pod)
        ds = dict(kind='DaemonSet', metadata=dict(namespace='edge', uid='owner', name='old', generation=4, resourceVersion='5'),
                  spec=dict(template=template, updateStrategy=dict(type='OnDelete')),
                  status=dict(observedGeneration=4, desiredNumberScheduled=0, currentNumberScheduled=0, numberReady=0, numberMisscheduled=0))
        c = dict(group='group', node='west', namespace='edge', front=dict(service='public'), probeIngress=dict(service='probe'),
                 old=dict(controller='old', controllerUID='owner', generation=4, templateDigest=idle.kube.digest(template)),
                 retirement=dict(declarationDigest=idle.retirement_policy.digest(policy)))
        idle.require_parked_workload(c, ds, policy)
        # A permanently excluded group controller has no local Pod or
        # affinity. A node-owned controller must still prove its own identity.
        group_controller = copy.deepcopy(ds)
        shared = group_controller["spec"]["template"]
        shared["metadata"]["labels"].pop("fugue.io/edge-node")
        shared["spec"].pop("affinity")
        vacant = dict(c, retirement=dict(c["retirement"], vacant=True), peers={},
                      old=dict(c["old"], templateDigest=idle.kube.digest(shared)))
        idle.require_parked_workload(vacant, group_controller, policy)
        with self.assertRaises(ValueError):
            idle.require_parked_workload(dict(vacant, peers={"peer": "id"}), group_controller, policy)
        with self.assertRaises(ValueError):
            idle.require_parked_workload(dict(vacant, retirement=c["retirement"]), group_controller, policy)
        for field, attr, value in [('status', 'currentNumberScheduled', 1), ('metadata', 'uid', 'other'),
                                   ('status', 'observedGeneration', 3), ('metadata', 'deletionTimestamp', 'now')]:
            drift = copy.deepcopy(ds)
            drift[field][attr] = value
            expected_error = RuntimeError if attr == 'deletionTimestamp' else ValueError
            with self.subTest(attr=attr), self.assertRaises(expected_error):
                idle.require_parked_workload(c, drift, policy)
        with self.assertRaises(ValueError):
            idle.require_parked_workload(c, ds, dict(policy, generation=2))
        with self.assertRaises(ValueError):
            idle.require_parked_workload(dict(c, front=dict(service='unprotected')), ds, policy)
        pod['nodeSelector'] = {'kubernetes.io/hostname': 'west'}
        c['old']['templateDigest'] = idle.kube.digest(template)
        with self.assertRaises(ValueError):
            idle.require_parked_workload(c, ds, policy)

    def test_retired_history_needs_the_same_archive_drain_and_verified_successor(self):
        digest = 'sha256:' + '1' * 64
        c = dict(node='node', nodeUID='node-id', group='pool', namespace='edge', old=dict(podUID='old'),
                 active=dict(generation=5, podUID='new', source='source', imageDigest='image'),
                 front=dict(uid='public'), probeIngress=dict(uid='probe'),
                 retirement=dict(journalDigest=digest, archiveUID='a', drainUID='d', resultUID='r'))
        template = dict(metadata=dict(annotations={'fugue.pro/source-commit': 'prior'}),
                        spec=dict(containers=[dict(name='edge', image='worker@old-image')]))
        ds = dict(spec=dict(template=template))
        journal = dict(schema='edge-node-worker-advance/v1', digest=digest, node_uid='node-id', service_uid='public',
                       probe_service_uid='probe', predecessor_worker_uid='old', candidate_worker_uid='new',
                       recipient=dict(node='node', group='pool', pod_uid='front'),
                       expected=dict(active_slot='a', generation=4, worker_source_commit='prior', worker_image_digest='old-image'))
        drain = dict(schema='edge-node-worker-front-drain/v1', journal_digest=digest, front_uid='front', generation=5, forced_connections=0)
        result = dict(schema='edge-node-worker-result/v1', outcome='verified', journal_digest=digest,
                      activation=dict(generation=5, worker_source_commit='source', worker_image_digest='image'))
        cluster = unittest.mock.Mock()
        records = {'archive': ('a', 'archive', 'journal.json', journal),
                   'front-drained': ('d', 'front-drain', 'drain.json', drain),
                   'result': ('r', 'result', 'result.json', result)}

        def get(kind, name):
            self.assertEqual(kind, 'configmap')
            uid, label, key, value = records[name.removeprefix('fugue-node-worker-').removesuffix('-' + digest[7:39])]
            labels = {'app.kubernetes.io/managed-by': 'fugue-release-guardian', 'fugue.pro/group': 'pool',
                      'fugue.pro/authority-kind': 'node-worker-' + label}
            return dict(metadata=dict(namespace='edge', uid=uid, labels=labels, resourceVersion='5'),
                        immutable=True, data={key: json.dumps(value)})

        cluster.get.side_effect = get
        idle.require_handoff_history(c, ds, cluster, c["retirement"])
        # A node installation needs the exact archived pair and a quiet Front.
        installed = dict(source="prior", imageDigest="old-image")
        proof = dict(c["retirement"], installation=installed)
        del drain["forced_connections"]
        with self.assertRaises(ValueError):
            idle.require_handoff_history(c, ds, cluster, proof)
        with patch.dict(drain, forced_connections=0):
            idle.require_handoff_history(c, ds, cluster, proof)
            for obj, key, value in [(drain, "forced_connections", 1), (drain, "forced_connections", False),
                                    (installed, "source", "other"), (installed, "imageDigest", "another")]:
                with self.subTest(key=key), patch.dict(obj, {key:value}), self.assertRaises(ValueError):
                    idle.require_handoff_history(c, ds, cluster, proof)
        with patch.dict(result, drain_start="2026-01-01T15:30:00Z"), patch.dict(
                drain, forced_connections=2, deadline="2026-01-01T15:40:00Z", observed_at="2026-01-01T15:40:06Z"):
            idle.require_handoff_history(c, ds, cluster, proof)
        drain["forced_connections"] = 0
        for record, key in [(c['retirement'], 'archiveUID'), (journal, 'candidate_worker_uid'), (journal, 'service_uid'),
                            (journal, 'probe_service_uid'), (drain, 'front_uid'), (drain, 'journal_digest'),
                            (result, 'outcome'), (result['activation'], 'worker_image_digest')]:
            with self.subTest(key=key), patch.dict(record, {key: 'other'}), self.assertRaises(ValueError):
                idle.require_handoff_history(c, ds, cluster, c["retirement"])

    def test_only_verified_deadline_can_explain_forced_connections(self):
        result = {"drain_start": "2026-01-01T12:00:00Z"}
        receipt = dict(forced_connections=3, deadline="2026-01-01T12:10:00Z", observed_at="2026-01-01T12:10:05Z")
        idle.require_drain_count(result, receipt)
        with self.assertRaisesRegex(ValueError, "natural drain"):
            idle.require_drain_count(result, receipt, natural=True)
        for drift in (dict(forced_connections=-1), dict(forced_connections=True), dict(forced_connections="1"),
                      dict(observed_at="2026-01-01T12:09:59Z"), dict(deadline="2026-01-01T12:09:58Z"),
                      dict(observed_at=None)):
            with self.subTest(drift=drift), self.assertRaises(ValueError):
                idle.require_drain_count(result, {**receipt, **drift})

    def test_reuse_parked_ports_requires_distinct_retired_and_drained_processes(self):
        history = dict(podUID="overlap", retiredJournalDigest="earlier", retiredArchiveUID="a0", retiredResultUID="r0")
        proof = dict(journalDigest="current", archiveUID="a1", resultUID="r1", drainUID="d", drainedOverlap=history)
        c = dict(node="node", group="group", slot="b", old=dict(podUID="retired"), front=dict(podUID="front"),
                 active=dict(podUID="serving", source="current", imageDigest="new", generation=11), retirement=proof)
        def template(source, image):
            return dict(metadata=dict(annotations={"fugue.pro/source-commit": source}),
                        spec=dict(containers=[dict(name="edge", image="worker@" + image)]))
        ds = dict(spec=dict(template=template("retired", "first")))
        pod = template("overlap", "second")
        pod["metadata"].update(uid="overlap", labels={"fugue.io/edge-slot":"b", "fugue.io/edge-group-id":"group"})
        pod["spec"].update(nodeName="node")
        pod["spec"]["containers"][0]["ports"] = [dict(hostPort=38080), dict(hostPort=38443)]
        earlier = dict(predecessor_worker_uid="retired", fixed_rotation=True,
                       expected=dict(active_slot="b", worker_source_commit="retired", worker_image_digest="first"))
        parked = dict(generation=7)
        journal = dict(recipient=dict(pod_uid="front"), fixed_transport=True, overlap_predecessor=True,
                       candidate_worker_uid="serving", predecessor_worker_uid="overlap",
                       candidate_process="running", predecessor_process="old-process",
                       expected=dict(generation=10, active_slot="b", worker_source_commit="overlap", worker_image_digest="second"))
        activation = dict(active_slot="a", generation=11, worker_source_commit="current", worker_image_digest="new")
        drain = dict(schema="edge-node-worker-front-drain/v1", journal_digest="current", front_uid="front", generation=11, forced_connections=0)
        def records(config, cluster, digest, archive_uid, result_uid):
            if digest == "earlier":
                self.assertEqual((archive_uid, result_uid), ("a0", "r0"))
                return earlier, dict(activation=parked)
            self.assertEqual((digest, archive_uid, result_uid), ("current", "a1", "r1"))
            return journal, dict(activation=activation)
        with patch.object(idle, "handoff_records", side_effect=records), patch.object(idle, "guardian_record", return_value=drain), \
                patch.object(driver, "worker_process", return_value="old-process"), patch.object(driver, "pin_image") as pin:
            idle.verify_retained_overlap(c, ds, None, pod, "running")
            pin.assert_called_once_with(pod, "edge", "overlap", "second")
            vacant = dict(c, retirement=dict(proof, vacant=True, drainedOverlap={"podUID": pod["metadata"]["uid"]}))
            idle.verify_retained_overlap(vacant, ds, None, pod, "running")
            with patch.dict(drain, forced_connections=1), self.assertRaises(ValueError):
                idle.verify_retained_overlap(vacant, ds, None, pod, "running")
            for obj, key, value in [(earlier, "predecessor_worker_uid", "different"), (earlier, "fixed_rotation", False),
                                    (parked, "generation", 10), (journal, "overlap_predecessor", False),
                                    (journal, "predecessor_worker_uid", "retired"), (journal, "candidate_process", "restarted"),
                                    (journal, "predecessor_process", "restarted"), (journal["recipient"], "pod_uid", "other"),
                                    (drain, "journal_digest", "earlier"), (drain, "generation", 7),
                                    (pod["metadata"], "uid", "other"), (pod["spec"], "hostNetwork", True),
                                    (pod["spec"], "nodeName", "other"), (activation, "active_slot", "b")]:
                with self.subTest(key=key), patch.dict(obj, {key:value}), self.assertRaises(ValueError):
                    idle.verify_retained_overlap(c, ds, None, pod, "running")
            with self.assertRaises(ValueError):
                idle.require_handoff_history(c, ds, None, proof)

    def test_rotated_front_requires_original_incarnation_and_both_physical_targets(self):
        c = dict(namespace="deployment", node="node", group="group",
                 front=dict(podUID="new", address="192.0.2.3", source="source", imageDigest="image"))
        journal = dict(fixed_rotation=True, recipient=dict(pod_uid="old", incarnation="recipient"))
        activation = dict(active_slot="a", generation=9, bundle_generation="bundle")
        pods = [dict(metadata=dict(uid=uid, labels={"fugue.io/edge-group-id": "group"}),
                     spec=dict(containers=[dict(name="edge-front")])) for uid in ("new", "old")]
        with (patch.object(driver.ActiveCluster, "pods", return_value=pods) as roster,
              patch.object(driver, "process", return_value=dict(ready=True)),
              patch.object(driver, "pin_image") as pin,
              patch.object(idle.front, "state", return_value=activation) as state,
              patch.object(idle.front, "node_worker_recipient", return_value=journal["recipient"]) as old,
              patch.object(driver, "peer_serving_identity", return_value={"https_target":"192.0.2.3:18443"}) as target):
            idle.verify_front_rotation(c, journal, activation)
            pin.assert_called_once_with(pods[0], "edge-front", "source", "image")
            self.assertEqual(state.call_count, 2)
            for check, change in [(roster, pods[:1]), (old, dict(pod_uid="old", incarnation="restarted")),
                                  (state, dict(activation, bundle_generation="changed")),
                                  (target, {"https_target": "192.0.2.3:28443"})]:
                with self.subTest(change=change), patch.object(check, "return_value", change), self.assertRaises(ValueError):
                    idle.verify_front_rotation(c, journal, activation)

    def test_installed_slot_needs_both_original_processes_and_successful_drain(self):
        c = dict(group="group", front={"podUID": "front"}, slot="b", drainedHandoff={})
        journal = dict(fixed_transport=True, fixed_rotation=True, recipient=dict(pod_uid="front"),
                       expected=dict(worker_source_commit="rev", worker_image_digest="sha"),
                       predecessor_process="prior", candidate_process="active")
        activation = dict(active_slot="a")
        pod = dict(metadata=dict(labels={"fugue.io/edge-slot": "b", "fugue.io/edge-group-id": "group"}),
                   spec=dict(containers=[dict(ports=[dict(hostPort=p) for p in idle.slot_ports("b")])]))
        with patch.object(idle, "require_handoff_history", return_value=(journal, activation)), \
                patch.object(driver, "worker_process", return_value="prior"), patch.object(driver, "pin_image") as pin:
            idle.verify_drained_handoff(c, {}, None, pod, "active")
            pin.assert_called_once_with(pod, "edge", "rev", "sha")
            for obj, key, value in [(journal, "predecessor_process", "restarted"),
                                    (journal, "candidate_process", "restarted"),
                                    (journal, "overlap_predecessor", True),
                                    (journal, "fixed_rotation", False),
                                    (journal["recipient"], "pod_uid", "replacement"),
                                    (activation, "active_slot", "b"), (pod["spec"], "hostNetwork", True),
                                    (pod["metadata"]["labels"], "fugue.io/edge-slot", "a")]:
                with self.subTest(key=key), patch.dict(obj, {key: value}), self.assertRaises(ValueError):
                    idle.verify_drained_handoff(c, {}, None, pod, "active")

    def test_socket_witness_requires_both_listeners_and_no_live_session_on_either_port(self):
        header = "sl local_address remote_address st\n"
        def row(port, state):
            return f"1: 00000000:{port:04X} 00000000:0000 {state}\n"

        for slot, ports in [("a", (18080, 18443)), ("b", (28080, 28443))]:
            tables = header + row(ports[0], "0A") + header + row(ports[1], "0A")
            idle.require_empty_tcp(tables + row(ports[1], "06"), slot)
            for port in ports:
                for state in ("01", "02", "03", "08", "09"):
                    with self.subTest(slot=slot, port=port, state=state), self.assertRaises(ValueError):
                        idle.require_empty_tcp(tables + row(port, state), slot)
                with self.assertRaises(ValueError):
                    idle.require_empty_tcp(tables.replace(row(port, "0A"), ""), slot)
            with self.assertRaises(ValueError):
                idle.require_empty_tcp(tables, "a" if slot == "b" else "b")

    def test_never_activated_installation_is_not_a_drained_process(self):
        header = "sl local_address rem_address st\n"
        empty = header + "1: 00000000:1E98 00000000:0000 0A\n" + header
        idle.require_empty_tcp(empty, "a", unprepared=True)
        with self.assertRaises(ValueError):
            idle.require_empty_tcp(empty, "a")
        for row in ("1: 00000000:46A0 00000000:0000 0A", "2: 00000000:480B 00000000:0000 06",
                    "3: 00000000:480B 00000000:0000 01"):
            with self.subTest(row=row), self.assertRaises(ValueError):
                idle.require_empty_tcp(empty + row, "a", unprepared=True)
        with self.assertRaises(ValueError):
            idle.require_empty_tcp(header, "a", unprepared=True)

        install = dict(source="a"*40, imageDigest="sha256:"+"b"*64)
        cfg = dict(active=dict(generation=12, podUID="other"), front=dict(podUID="front"), group="region", slot="a", unpreparedInstallation=install)
        pod = dict(metadata=dict(uid="idle", creationTimestamp="2026-01-02T00:00:00Z"),
                   spec=dict(containers=[dict(name="edge", env=[dict(name="FUGUE_EDGE_REQUIRE_LISTENER_PREPARATION", value="true")])]))
        active = dict(worker_source_commit="s", worker_image_digest="i", bundle_generation="v")
        state = dict(generation=12, active_slot="b", updated_at="2026-01-01T12:00:00Z", **active)
        prep = dict(schema="edge-worker-publication-preparation/v1", previous=dict(generation=11, edge_group_id="region"),
                    target_slot="b", expires_at="2026-01-01T12:01:00Z", **active)
        journal = dict(candidate_worker_uid="other", predecessor_worker_uid="earlier",
                       expected=prep["previous"], recipient=dict(pod_uid="front"))
        bindings = dict(schema="fugue.worker-fixed-bindings/v1", journals=[journal])
        with patch.object(idle.handoff, "pin_image") as pin:
            idle.require_unprepared(cfg, pod, state, prep, bindings)
            self.assertEqual([call.args[1] for call in pin.call_args_list], ["edge", "caddy"])
            for obj, drift in [(prep, dict(target_slot="a")), (prep, dict(previous=dict(generation=12))),
                               (prep, dict(expires_at="2026-01-02T00:01:00Z")),
                               (journal, dict(candidate_worker_uid="idle")), (journal, dict(predecessor_worker_uid="idle")),
                               (state, dict(active_slot="a")), (state, dict(generation=13)),
                               (state, dict(updated_at="2026-01-02T00:00:01Z")),
                               (pod["spec"]["containers"][0], dict(env=[]))]:
                with self.subTest(drift=drift), patch.dict(obj, drift), self.assertRaises(ValueError):
                    idle.require_unprepared(cfg, pod, state, prep, bindings)

    def test_explicit_slot_requires_bound_history_before_parking(self):
        uid = "10000000-0000-4000-8000-000000000001"
        proof = dict(journalDigest="sha256:" + "a" * 64, archiveUID=uid, drainUID=uid, resultUID=uid)
        cfg = dict(schema="fugue.idle-fixed-worker-replacement/v1", namespace="system", group="region",
                   node="node-a", nodeUID=uid, peers={}, host="edge.example.test", slot="b", drainedHandoff=proof,
                   old=dict(controller="worker-b", controllerUID=uid, generation=4, templateDigest="d", podUID=uid),
                   active=dict(podUID=uid, source="a", imageDigest="i", generation=8),
                   front=dict(service="public", uid=uid, generation=2, address="192.0.2.1", source="r", imageDigest="i", podUID=uid),
                   probeIngress=dict(service="probe", uid=uid, generation=3, port=15443),
                   next=dict(component="edge-worker-fixed", controller="fugue-edge-worker-fixed"))
        idle.validate(cfg)
        for key in ("slot", "drainedHandoff"):
            invalid = dict(cfg)
            invalid.pop(key)
            with self.assertRaises(ValueError):
                idle.validate(invalid)
        for key in proof:
            with self.subTest(key=key), patch.dict(proof, {key: ""}), self.assertRaises(ValueError):
                idle.validate(cfg)
        with self.assertRaises(ValueError):
            idle.validate(dict(cfg, retirement=proof))
        with self.assertRaises(ValueError):
            idle.validate(dict(cfg, overlapPredecessor=True))
        controller = dict(metadata=dict(uid=uid, name="worker-b", generation=4, resourceVersion="7"),
                          spec=dict(updateStrategy=dict(type="OnDelete"), template=dict(spec=dict(
                              containers=[dict(ports=[dict(hostPort=28080), dict(hostPort=28443)])]))))
        cfg["old"]["templateDigest"] = idle.kube.digest(controller["spec"]["template"])
        patch_ops = idle.parked_patch(cfg, controller)
        self.assertEqual(patch_ops[-1]["value"], idle.parking.exclusion_affinity(["node-a"]))
        with self.assertRaises(ValueError):
            idle.parked_patch(dict(cfg, slot="a"), controller)
        spec = controller["spec"]["template"]["spec"]
        for change in (dict(protocol="UDP"), dict(containerPort=18443)):
            with patch.dict(spec["containers"][0]["ports"][1], change):
                self.assertFalse(idle.owns_fixed_ports(spec, "b"))

    def test_drained_node_slot_reuses_its_original_installation_and_no_peer(self):
        prior = dict(namespace="system", node="local", group="pool", nodeUID="original",
                     active=dict(generation=2), next=dict(component="edge-worker-old", controller="fugue-edge-worker-old"))
        proof = dict(component=prior["next"]["component"], declarationDigest=idle.kube.digest(prior),
                     source="a"*40, imageDigest="sha256:"+"b"*64, releasePlanDigest="sha256:"+"c"*64)
        old = dict(controller=prior["next"]["controller"], controllerUID="id", generation=1)
        c = dict(prior, slot="a", active=dict(generation=5), drainedHandoff=dict(installation=proof), peers={},
                 old=old, next=dict(component="edge-worker-new", controller="fugue-edge-worker-new"))
        idle.validate_installation(c, proof)
        self.assertIsNone(idle.installation(c))
        self.assertEqual(idle.isolated_predecessor(c), proof)
        with patch.object(idle, "installation_bytes", return_value=json.dumps(prior).encode()):
            self.assertEqual(idle.previous_installation(c, proof), prior)
            for key, value in [("node", "foreign"), ("nodeUID", "replacement"), ("slot", "b"), ("group", "other")]:
                with self.subTest(key=key), patch.dict(c, {key:value}), self.assertRaises(ValueError):
                    idle.previous_installation(c, proof)
            with patch.dict(proof, declarationDigest="sha256:"+"f"*64), self.assertRaises(ValueError):
                idle.previous_installation(c, proof)
            changed = dict(c)
            del changed["drainedHandoff"]
            with self.assertRaises(ValueError):
                idle.previous_installation(changed, proof)
        labels = {"fugue.io/edge-slot":"a","fugue.io/edge-group-id":"pool","app.kubernetes.io/component":proof["component"]}
        annotations = {"fugue.pro/production-config-sha":proof["source"],"fugue.pro/release-plan-digest":proof["releasePlanDigest"]}
        spec = dict(affinity=idle.parking.node_affinity("local", "In"), nodeSelector={"kubernetes.io/hostname":"local"},
                    containers=[dict(ports=[dict(hostPort=p) for p in idle.slot_ports("a")])])
        template = dict(metadata=dict(labels=labels), spec=spec)
        old["templateDigest"] = idle.kube.digest(template)
        ds = dict(metadata=dict(name=old["controller"], uid="id", namespace="system", generation=1,
                                resourceVersion="7",annotations=annotations),
                  spec=dict(template=template,updateStrategy=dict(type="OnDelete")))
        ops = idle.parked_patch(c, ds)
        self.assertEqual(ops[-1]["value"], idle.parking.exclusion_affinity(["local"]))
        for obj, key, value in [(c, "peers", {"other":"peer"}), (old, "generation", 2),
                                (annotations, "fugue.pro/production-config-sha", "f"*40),
                                (annotations, "fugue.pro/release-plan-digest", "sha256:"+"a"*64),
                                (labels, "fugue.io/edge-slot", "b"), (spec, "nodeSelector", {}),
                                (old, "controllerUID", "other")]:
            with self.subTest(key=key), patch.dict(obj, {key:value}), self.assertRaises(ValueError):
                idle.validate_installation(c, proof)
                idle.parked_patch(c, ds)

    def test_fixed_candidate_allows_only_its_own_scoped_ingress(self):
        cfg = dict(namespace='edge', node='local', group='pool', next=dict(controller='new', component='candidate'))
        labels = {'app.kubernetes.io/component': 'candidate', 'fugue.io/edge-node': 'local',
                  'fugue.io/edge-group-id': 'pool', 'fugue.io/edge-slot': 'a'}
        meta = dict(name='new', namespace='edge')
        selector = dict(matchLabels=labels)
        pod = dict(nodeSelector={'kubernetes.io/hostname': 'local'}, affinity=idle.parking.node_affinity('local', 'In'),
                   containers=[dict(ports=[dict(hostPort=18080), dict(hostPort=18443)])])
        ds = dict(kind='DaemonSet', metadata=meta, spec=dict(selector=selector, updateStrategy=dict(type='OnDelete'),
                  template=dict(metadata=dict(labels=labels), spec=pod)))
        rule = {'from': [dict(podSelector=dict(matchLabels={'app.kubernetes.io/component': 'front'}))],
                'ports': [dict(protocol='TCP', port=18443)]}
        policy = dict(apiVersion='networking.k8s.io/v1', kind='NetworkPolicy', metadata=meta,
                      spec=dict(podSelector=copy.deepcopy(selector), policyTypes=['Ingress'], ingress=[rule]))
        self.assertEqual(idle.ready_scope(cfg, dict(items=[ds])), labels)
        self.assertEqual(idle.ready_scope(cfg, dict(items=[policy, ds])), labels)
        with self.assertRaises(ValueError):
            idle.ready_scope(cfg, dict(items=[ds, policy, policy]))
        for key, value in [('fugue.io/edge-slot', 'b'), ('fugue.io/edge-node', 'other'),
                           ('app.kubernetes.io/component', 'prior')]:
            drift = copy.deepcopy(policy)
            drift['spec']['podSelector']['matchLabels'][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                idle.ready_scope(cfg, dict(items=[ds, drift]))
        for key, value in [('from', [{}]), ('ports', [dict(protocol='TCP', port=38443)]), ('ports', [])]:
            drift = copy.deepcopy(policy)
            drift['spec']['ingress'][0][key] = value
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                idle.ready_scope(cfg, dict(items=[ds, drift]))

    def test_preserves_prior_exclusions_and_rejects_unbound_changes(self):
        previous = ["node-b", "node-c"]
        template = {"spec": {"containers": [{"ports": [{"hostPort": port} for port in idle.slot_ports("a")]}],
                             "affinity": idle.parking.exclusion_affinity(previous)}}
        old = {"controller": "shared", "controllerUID": "owner", "generation": 12, "templateDigest": idle.kube.digest(template)}
        config = {"node": "node-a", "old": old, "priorExclusions": previous}
        controller = {"metadata": {"name": "shared", "uid": "owner", "resourceVersion": "60", "generation": 12,
                                   "annotations": {idle.ANNOTATION: "earlier"}},
                      "spec": {"updateStrategy": {"type": "OnDelete"}, "template": template}}
        change = idle.parked_patch(config, controller)
        self.assertEqual(change[-1]["value"], idle.parking.exclusion_affinity([*previous, "node-a"]))
        self.assertEqual(change[-2]["value"][idle.ANNOTATION], "earlier")
        for prior in ([], ["node-b"], list(reversed(previous))):
            with self.assertRaises(ValueError):
                idle.parked_patch(dict(config, priorExclusions=prior), controller)
        controller["metadata"].update(generation=13, annotations=change[-2]["value"])
        template["spec"]["affinity"] = change[-1]["value"]
        self.assertEqual(idle.parked_patch(config, controller), [])
        with self.assertRaises(ValueError):
            idle.parked_patch(dict(config, node="other"), controller)

    def test_lease_must_match_declared_group_and_slot(self):
        config = {"group": "group-test", "namespace": "system", "next": {"component": "edge-worker-fixed"},
                  "old": {"controller": "shared"}}
        worker = {"id": "edge-worker-region", "workload": {"namespace": "system"}, "concurrency": "fugue-production-edge-worker-region",
                  "transition": {"edgeGroupAB": {"groupId": "group-test", "workerAName": "shared", "workerBName": "spare"}}}
        registry = {"groups": [{"groupId": "group-test", "worker": worker}]}
        self.assertEqual(idle.worker_component(config, registry), worker["id"])
        self.assertEqual(idle.worker_component(dict(config, slot="b", old={"controller": "spare"}), registry), worker["id"])
        with self.assertRaises(ValueError):
            idle.worker_component(dict(config, slot="b"), registry)
        for changed in (dict(config, group="other"), dict(config, old={"controller": "other"})):
            with self.assertRaises(ValueError):
                idle.worker_component(changed, registry)
        registry["groups"] *= 2
        with self.assertRaises(ValueError):
            idle.worker_component(config, registry)

    def test_unknown_and_live_proxy_never_use_retirement_fallback(self):
        config = {"namespace": "system", "node": "node-a", "old": {"podUID": "prior"}}
        proxy = {"name": "caddy", "state": {"waiting": {}}}
        pod = {"metadata": {"uid": "prior", "name": "old", "namespace": "system", "resourceVersion": "18"},
               "spec": {"nodeName": "node-a"}, "status": {"containerStatuses": [proxy]}}
        with patch.object(idle.subprocess, "run") as run:
            with self.assertRaises(ValueError):
                idle.verify_idle(config, pod, "release")
            run.assert_not_called()
            proxy["state"] = {"running": {}}
            run.return_value.returncode = 0
            run.return_value.stdout = "sl local_address remote_address st\n" * 2 + "1: 0000:480B 0000:0000 01\n"
            with self.assertRaises(ValueError):
                idle.verify_idle(config, pod, "release")
            self.assertEqual(run.call_args.args[0][0], "kubectl")
            proxy["state"] = {"terminated": {}}
            idle.verify_idle(config, pod, "release")
            self.assertEqual(run.call_args.args[0], ["release", "verify-retired-worker", "system", "node-a", "prior", "18"])


class PeerServingIdentityTest(unittest.TestCase):
    def test_peer_can_have_only_its_exact_serving_slot(self):
        cluster = driver.ActiveCluster({"namespace": "sample", "node": "pilot", "group": "group"})
        image = "sample.test/worker@sha256:" + "a" * 64
        identity = {"active_slot": "a", "worker_source_commit": "b" * 40, "worker_image_digest": image.split("@")[1]}
        pod = {"metadata": {"uid": "active", "name": "worker", "labels": {"fugue.io/edge-slot": "a"}, "annotations": {"fugue.pro/source-commit": identity["worker_source_commit"]}},
               "spec": {"containers": [{"name": "edge", "image": image}, {"name": "caddy", "image": image, "ports": [{"hostPort": 18443}]}]},
               "status": {"phase": "Running", "containerStatuses": [{"name": name, "imageID": image, "containerID": name, "ready": True, "restartCount": 0, "state": {"running": {"startedAt": "2026-11-01T00:00:00Z"}}} for name in ["edge", "caddy"]]}}
        self.assertEqual(driver.peer_selected_worker(cluster, [pod], identity), "active")
        with self.assertRaisesRegex(ValueError, "host port"):
            driver.peer_selected_worker(cluster, [], identity)
        with self.assertRaisesRegex(ValueError, "pinned ready release"):
            driver.peer_selected_worker(cluster, [pod], dict(identity, worker_source_commit="c" * 40))

    def test_snapshots_legacy_peer_readyz_without_streaming_exec(self):
        pod = {"metadata": {"name": "peer-front"}}
        health = {"status": "ok", "route_authority": "edge-control", "active_slot": "a", "activation_generation": 913, "bundle_generation": "bundle.p1.r2", "worker_source_commit": "e" * 40, "worker_image_digest": "sha256:" + "a" * 64}
        with patch.object(driver.front, "read", return_value=health) as read:
            self.assertEqual(driver.peer_serving_identity("fugue-system", pod), {k: v for k, v in health.items() if k != "status"})
            read.assert_called_once_with("get", "--raw", "/api/v1/namespaces/fugue-system/pods/peer-front:7831/proxy/readyz")
        physical = dict(health, https_target="192.0.2.7:38443")
        with patch.object(driver.front, "read", return_value=physical) as read:
            self.assertEqual(driver.peer_serving_identity("fugue-system", pod, physical=True)["https_target"], physical["https_target"])
            read.assert_called_once_with("get", "--raw", "/api/v1/namespaces/fugue-system/pods/peer-front:7831/proxy/healthz")
        for key, invalid in [("status", "degraded"), ("activation_generation", True), ("worker_image_digest", "unknown")]:
            with self.subTest(key=key), patch.object(driver.front, "read", return_value=dict(health, **{key: invalid})):
                with self.assertRaisesRegex(ValueError, "peer-front"):
                    driver.peer_serving_identity("fugue-system", pod)


def independent_declaration():
    config = pinned()
    config.pop("peers")
    config["evidenceProtocol"] = "independent_canary_v1"
    config["candidate"]["daemonSet"] = config["candidate"].pop("deployment")
    config["verifyDrain"] = True
    config["probe"]["bodyDigest"] = "sha256:" + "a" * 64
    config["probeIngress"] = {"service": "front-probe", "uid": "00000000-0000-4000-8000-000000000010", "port": 15443, "generation": 1}
    return config


def pinned():
    f = Fixture()
    f.before["schema"] = "edge-front-group-activation/v1"
    def uid(i):
        return "00000000-0000-4000-8000-%012d" % i
    def actor(name):
        return {"deployment": name, "source": "a"*40, "imageDigest": "sha256:" + "a"*64}
    return {"schema": "fugue.node-worker-handoff/v1", "namespace": "system-fixture", "group": "edge-group-fixture",
            "node": "node-pilot", "nodeUID": uid(1),
            "front": {"service": "front-public", "uid": uid(2), "generation": 3, "address": "8.8.4.4", "source": "b"*40, "imageDigest": "sha256:" + "b"*64},
            "guardian": actor("guardian"), "candidate": dict(actor("worker-overlap"), component="worker-pilot", releaseDigest="sha256:" + "d"*64, slot="a", bundleGeneration="bundle.p45.r1"),
            "expected": f.before, "peers": [{"node": "node-peer", "service": "peer-front", "uid": uid(3)}],
            "probe": {"host": "probe.example.test", "path": "/healthz"}}


class NodeWorkerDriverTests(unittest.TestCase):
    def test_healthy_but_held_target_does_not_start_independent_qualification(self):
        cfg = independent_declaration()
        cfg["guardian"]["proberDeployment"] = "independent-prober"
        cluster = driver.ActiveCluster(driver.validate(cfg))
        node = {"metadata": {"name": cfg["node"], "uid": cfg["nodeUID"],
                             "labels": {"fugue.io/edge-group-id": cfg["group"], "fugue.io/role.edge": "true"}},
                "status": {"conditions": [{"type": "Ready", "status": "True"}]}}
        with patch.object(driver.front, "read", return_value=node), patch.object(cluster, "read_service") as read_service:
            for hold in ('{"reason":"maintenance"}', "invalid", ""):
                node["metadata"]["annotations"] = {driver.participation.ANNOTATION: hold}
                with self.subTest(hold=hold), self.assertRaisesRegex(ValueError, "release hold"):
                    cluster.exact_actors()
            read_service.assert_not_called()
        del node["metadata"]["annotations"]
        driver.require_worker_release_node(cfg, node)

    def test_independent_qualification_before_claim(self):
        config = independent_declaration()
        config['guardian']['proberDeployment'] = 'independent-prober'
        cluster = driver.ActiveCluster(driver.validate(config))
        selected = {'metadata': {'name': 'front', 'uid': config['nodeUID']}}
        entry = dict(group=config['group'], node=config['node'], node_uid=config['nodeUID'],
                     service_uid=config['front']['uid'], probe_service_uid=config['probeIngress']['uid'], address=config['front']['address'])
        def actor(role):
            env = [{'name': 'FUGUE_RELEASE_GUARDIAN_' + key, 'value': value} for key, value in {
                'ROLE': role, 'NODE_WORKER_INDEPENDENT': 'true', 'NODE_WORKER_INGRESSES': json.dumps([entry]),
                'CANDIDATE_CANARY': ','.join([config['group'], 'other-a', 'other-b', *[config['probe'][key] for key in ('host', 'path', 'bodyDigest')]])}.items()]
            return {'spec': {'containers': [{'name': 'release-guardian', 'env': env}]}}
        guardian = actor('guardian')
        slot = config['expected']['active_slot']
        socket = dict(front_uid=config['nodeUID'], slot=slot, target=entry['address'] + (':18443' if slot == 'a' else ':28443'))
        result = dict(schema='edge-node-worker-prober-readonly/v1', authorizes_traffic=False, group=config['group'], samples=2,
                      public=dict(socket, id='first'), probe=dict(socket, id='second'))
        with patch.object(cluster, 'deployment_actor', return_value=actor('canary-prober')), patch.object(cluster, 'exec_guardian') as invoke:
            invoke.return_value = json.dumps(result).encode()
            self.assertEqual(cluster.qualify_ingress(selected, guardian), result)
            invoke.return_value = json.dumps(dict(result, probe=result['public'])).encode()
            with self.assertRaisesRegex(ValueError, 'distinct sockets'):
                cluster.qualify_ingress(selected, guardian)
            invoke.reset_mock()
            entry['probe_service_uid'] = 'replaced'
            with self.assertRaisesRegex(ValueError, 'both Services'):
                cluster.qualify_ingress(selected, actor('guardian'))
            invoke.assert_not_called()

    def test_overlap_predecessor_requires_independent_fixed_handoff(self):
        config = dict(independent_declaration(), overlapPredecessor=True)
        self.assertEqual(driver.validate(config), config)
        for overrides in ({"overlapPredecessor": False}, {"fixedRotation": True}, {"evidenceProtocol": None}):
            with self.subTest(overrides=overrides), self.assertRaises(ValueError):
                driver.validate(dict(config, **overrides))

    def test_overlap_retirement_requires_bound_probe_and_explicit_drain(self):
        config = pinned()
        config["retirement"] = {"daemonSet": "worker-predecessor", "uid": "00000000-0000-4000-8000-000000000011", "generation": 8, "witness": "background"}
        with self.assertRaisesRegex(ValueError, "retirement must pin"):
            driver.validate(config)
        config["verifyDrain"] = True
        config["probeIngress"] = {"service": "front-probe", "uid": "00000000-0000-4000-8000-000000000010", "port": 15443, "generation": 1}
        config["probe"]["bodyDigest"] = "sha256:" + "a" * 64
        config["frontDiagnostic"] = {"renewerImage": "registry.example/renewer@sha256:" + "e" * 64, "trustConfigMap": "trust-fixture"}
        self.assertEqual(driver.validate(config), config)
        with self.assertRaisesRegex(ValueError, "exact renewal image"):
            driver.validate(dict(config, frontDiagnostic=dict(config["frontDiagnostic"], renewerImage="renewer:latest")))
        with self.assertRaisesRegex(ValueError, "rearm"):
            driver.validate(dict(config, rearm={"journalDigest": "sha256:" + "b" * 64}))

    def test_new_independent_submission_requires_explicit_enrollment(self):
        flag = {"name": "FUGUE_RELEASE_GUARDIAN_NODE_WORKER_INDEPENDENT", "value": "true"}
        pod = {"containers": [{"name": "release-guardian", "env": [flag]}]}
        driver.require_independent_submission(pod)
        for env in ([], [dict(flag, value="false")], [flag, flag]):
            pod["containers"][0]["env"] = env
            with self.subTest(env=env), self.assertRaisesRegex(ValueError, "not enrolled"):
                driver.require_independent_submission(pod)
        with TemporaryDirectory() as folder, patch.dict(driver.os.environ, {"GITHUB_SHA": "a" * 40}), patch.object(driver, "ActiveCluster") as cluster:
            c = cluster.return_value
            c.deployment_actor.return_value = {"spec": pod}
            c.exec_guardian.return_value = b'{"phase":"not_found"}'
            with self.assertRaisesRegex(ValueError, "not enrolled"):
                driver.run(independent_declaration(), Path(folder) / "receipt.json")
            c.exact_actors.assert_not_called()
            self.assertEqual(c.exec_guardian.call_count, 1)

    def test_bounded_drain_requires_live_capability_and_excludes_natural(self):
        config = independent_declaration()
        with patch.object(driver, "read_drain_metrics", return_value={"capability": 1}) as metrics:
            driver.require_drain_mode(config, {}, {"env": []})
            for invalid in ({}, {"capability": 1, "natural": 1}, {"capability": 0}):
                metrics.return_value = invalid
                with self.subTest(metrics=invalid), self.assertRaisesRegex(ValueError, "bounded drain"):
                    driver.require_drain_mode(config, {}, {"env": []})

    def test_natural_drain_needs_retention_and_a_live_capability(self):
        config = dict(independent_declaration(), drainMode="natural")
        driver.validate(config)
        with self.assertRaisesRegex(ValueError, "natural drain"):
            driver.validate(dict(pinned(), drainMode="natural"))
        with self.assertRaisesRegex(ValueError, "natural drain"):
            driver.validate(dict(config, drainMode="invalid"))
        env = {"env": [{"name": "FUGUE_EDGE_FRONT_WORKER_DRAIN_MODE", "value": "natural"}]}
        with self.assertRaisesRegex(ValueError, "drain mode differs"):
            driver.require_drain_mode(config, {}, {"env": []})
        with self.assertRaisesRegex(ValueError, "drain mode differs"):
            driver.require_drain_mode(pinned(), {}, env)
        with patch.object(driver, "read_drain_metrics", return_value={"capability": 1}) as metrics:
            with self.assertRaisesRegex(ValueError, "did not prove"):
                driver.require_drain_mode(config, {}, env)
            metrics.return_value["natural"] = 1
            driver.require_drain_mode(config, {}, env)

    def test_only_the_first_public_read_timeout_can_request_a_fresh_fleet_observation(self):
        cfg = independent_declaration()
        cluster = driver.ActiveCluster(cfg)
        prior = dict(version=cfg["candidate"]["bundleGeneration"], edge=cfg["node"], group=cfg["group"])
        with (patch.object(driver.front, "proof", side_effect=TimeoutError()) as proof,
              patch.object(cluster, "qualify_ingress") as check):
            with self.assertRaises(driver.PublicationTimeout):
                driver.qualify_current_ingress(cluster, {}, {})
            proof.assert_called_once()
            check.assert_not_called()
        with (patch.object(driver.front, "proof", side_effect=[prior, TimeoutError()]),
              patch.object(cluster, "qualify_ingress", side_effect=driver.GuardianCommandError()) as check):
            with self.assertRaises(driver.GuardianCommandError) as result:
                driver.qualify_current_ingress(cluster, {}, {})
            self.assertIsInstance(result.exception.__cause__, driver.PublicationTimeout)
            check.assert_called_once()

    def test_qualification_requires_convergence_after_a_forward_publication(self):
        cfg = independent_declaration()
        cluster = driver.ActiveCluster(cfg)
        cfg["candidate"]["bundleGeneration"] = "initial.p5.r2"
        prior = dict(version=cfg["candidate"]["bundleGeneration"], edge=cfg["node"], group=cfg["group"])
        after = dict(prior, version="current.p6.r2")
        with (patch.object(driver.front, "proof", return_value=dict(prior, version="old.p4.r2")),
              patch.object(cluster, "qualify_ingress") as check):
            with self.assertRaisesRegex(ValueError, "regressed"):
                driver.qualify_current_ingress(cluster, {}, {})
            check.assert_not_called()
        refused = driver.GuardianCommandError("opaque prober failure")
        for latest, pair, allowed in (
            (after, after, True), (prior, prior, False), (dict(after, version="old.p4.r2"), after, False),
            (dict(after, version="new.p6.r1"), after, False), (dict(after, edge="another"), after, False),
            (after, prior, False), (after, dict(after, digest="split"), False),
        ):
            with (self.subTest(latest=latest, pair=pair),
                  patch.object(driver.front, "proof", side_effect=[prior, latest]),
                  patch.object(driver.front, "stable_proof_pair", return_value={"proof": pair}),
                  patch.object(cluster, "qualify_ingress", side_effect=[refused, "both sessions"]) as check):
                if allowed:
                    self.assertEqual(driver.qualify_current_ingress(cluster, {}, {}), "both sessions")
                    self.assertEqual(check.call_count, 2)
                else:
                    with self.assertRaises(ValueError):
                        driver.qualify_current_ingress(cluster, {}, {})
                    self.assertEqual(check.call_count, 1)

    def test_fleet_intent_follows_seal_and_precedes_a_single_uncertain_claim(self):
        config = independent_declaration()
        guardian = {"metadata": {"uid": "guardian"}, "spec": {}}
        unsigned = {"created_at": "2026-12-01T00:00:00Z"}
        for stop in ("probe", "seal", "fence", "claim", "reserved"):
            events = []
            def invoke(pod, command, body, *args):
                events.append(command)
                if command == "node-worker-status":
                    if stop == "reserved":
                        return json.dumps({"phase": "reserved", "journal_digest": "sha256:" + "a" * 64,
                                           "journal": {"digest": "sha256:" + "a" * 64,
                                                       "recipient": {"node": config["node"], "group": config["group"]}}}).encode()
                    return json.dumps(driver.NO_SUBMISSION).encode()
                if command == "node-worker-seal":
                    journal = json.loads(body)
                    if stop == "seal":
                        journal["different"] = True
                    return json.dumps(dict(journal, digest="sha256:" + "b" * 64)).encode()
                raise TimeoutExpired("claim", 1)

            def fence(journal):
                events.append("fence")
                if stop == "fence":
                    raise ValueError("superseded state")

            with (self.subTest(stop=stop), TemporaryDirectory() as td,
                  patch.dict(driver.os.environ, GITHUB_SHA="a" * 40), patch.object(driver, "ActiveCluster") as fake,
                  patch.object(driver, "require_independent_submission"),
                  patch.object(driver, "qualify_current_ingress", return_value={"samples": 2}) as qualify):
                path = Path(td) / "guardian.json"
                cluster = fake.return_value
                cluster.deployment_actor.return_value = guardian
                cluster.exact_actors.return_value = ({}, guardian, dict(unsigned))
                cluster.exec_guardian.side_effect = invoke
                if stop == "probe":
                    qualify.side_effect = ValueError("split route")
                with self.assertRaises((ValueError, TimeoutExpired)):
                    driver.run_independent(config, path, before_claim=fence)
                record = json.loads(path.read_text())
                self.assertEqual(events.count("fence"), int(stop in ("fence", "claim")))
                self.assertEqual(events.count("node-worker-claim"), int(stop == "claim"))
                self.assertEqual("submitted_journal_digest" in record, stop == "claim")
                if stop == "claim":
                    self.assertEqual(events, ["node-worker-status", "node-worker-seal", "fence",
                                              "node-worker-claim", "node-worker-status"])

    def test_independent_resume_consumes_only_guardian_outcome(self):
        config = dict(independent_declaration(), drainMode="natural")
        driver.validate(config)
        with self.assertRaisesRegex(ValueError, "no peer overrides"):
            driver.validate(dict(config, peers=[]))
        commit = "b" * 40
        operation = "sha256:" + "c" * 64
        declaration = driver.kube.digest(config)
        terminal = {"phase": "archived", "journal_digest": operation,
                    "journal": {"digest": operation, "recipient": {"group": config["group"], "node": config["node"]}},
                    "plan": {"source_commit": commit, "declaration_digest": declaration, "journal_digest": operation, "probe_protocol": config["evidenceProtocol"], "scope": "node_local_keep_predecessor"},
                    "result": {"outcome": "verified"}, "front_drain": {"forced_connections": 0}}
        with TemporaryDirectory() as td, patch.dict(driver.os.environ, {"GITHUB_SHA": commit}), \
                patch.object(driver, "ActiveCluster") as cluster, patch.object(driver.handoff, "handoff") as old_handoff:
            path = Path(td) / "receipt.json"
            c = cluster.return_value
            c.exec_guardian.return_value = json.dumps(terminal).encode()
            driver.run(config, path)
            status = json.loads(path.read_text())
            self.assertEqual(status["observation"], "verified_and_drained")
            self.assertEqual(status["guardian"], terminal)
            c.exec_guardian.assert_called_once_with(c.deployment_actor.return_value, "node-worker-status", b"", config["group"], commit, declaration)
            c.exact_actors.assert_not_called()
            c.peer_snapshot.assert_not_called()
            old_handoff.assert_not_called()
            for forced in (1, None, False):
                terminal["front_drain"]["forced_connections"] = forced
                c.exec_guardian.return_value = json.dumps(terminal).encode()
                with self.assertRaisesRegex(ValueError, "zero forced connections"):
                    driver.run(config, path)
            terminal.pop("front_drain")
            c.exec_guardian.return_value = json.dumps(terminal).encode()
            with self.assertRaisesRegex(ValueError, "no Front drain receipt"):
                driver.run(config, path)

            for retained_config in (config, dict(independent_declaration(), overlapPredecessor=True), independent_declaration()):
                pending_plan = dict(terminal["plan"], declaration_digest=driver.kube.digest(retained_config))
                pending = dict(terminal, phase="claimed", plan=pending_plan)
                if not retained_config.get("overlapPredecessor") and retained_config.get("drainMode") != "natural":
                    pending["retained_on_node"] = True
                with self.subTest(overlapPredecessor=retained_config.get("overlapPredecessor")), \
                        TemporaryDirectory() as pending_dir, \
                        patch.dict(driver.os.environ, {"GITHUB_SHA": commit}), \
                        patch.object(driver, "ActiveCluster") as pending_cluster, \
                        patch.object(driver.time, "monotonic", side_effect=[0] if retained_config.get("overlapPredecessor") else [0, 18 * 60]), \
                        patch.object(driver.time, "sleep") as wait:
                    pending_path = Path(pending_dir) / "receipt.json"
                    pending_cluster.return_value.exec_guardian.return_value = json.dumps(pending).encode()
                    driver.run(retained_config, pending_path)
                    evidence = json.loads(pending_path.read_text())
                    self.assertEqual(evidence["observation"], "verified_drain_pending")
                    self.assertEqual(evidence["guardian"], pending)
                    self.assertNotIn("observation_error", evidence)
                    pending_cluster.return_value.exact_actors.assert_not_called()
                    wait.assert_not_called()

    def test_independent_lost_claim_reply_only_recovers_the_submitted_journal(self):
        config = independent_declaration()
        commit, declaration = "b" * 40, driver.kube.digest(config)
        operation = "sha256:" + "c" * 64
        recipient = {"group": config["group"], "node": config["node"]}
        journal = {"digest": operation, "recipient": recipient, "created_at": "2026-12-01T00:00:00Z"}
        for same_journal in [True, False]:
            with self.subTest(same_journal=same_journal), TemporaryDirectory() as td, \
                    patch.dict(driver.os.environ, {"GITHUB_SHA": commit}), patch.object(driver, "ActiveCluster") as cluster:
                path = Path(td) / "receipt.json"
                found = operation if same_journal else "sha256:" + "d" * 64
                terminal = {"phase": "archived", "journal_digest": found, "journal": dict(journal, digest=found), "plan": {"source_commit": commit, "declaration_digest": declaration, "journal_digest": found, "probe_protocol": config["evidenceProtocol"], "scope": "node_local_keep_predecessor"}, "result": {"outcome": "verified"}, "front_drain": {"forced_connections": 0}}
                encode = lambda value: json.dumps(value).encode()
                c = cluster.return_value
                c.exec_guardian.side_effect = [encode({"phase": "reserved", "journal_digest": operation, "journal": journal}), encode(journal), TimeoutExpired("claim", 1), encode(terminal)]
                if same_journal:
                    driver.run(config, path)
                    self.assertEqual(json.loads(path.read_text())["submission_reply"], "recovered_from_durable_claim")
                else:
                    with self.assertRaisesRegex(ValueError, "another journal owns"):
                        driver.run(config, path)
                    self.assertNotIn("submission_reply", json.loads(path.read_text()))
                c.exact_actors.assert_not_called()
                c.peer_snapshot.assert_not_called()

    def test_lost_status_after_claim_rechecks_only_the_original_operation(self):
        config = independent_declaration()
        commit, declaration = "c" * 40, driver.kube.digest(config)
        digest = "sha256:" + "d" * 64
        journal = {"digest": digest, "recipient": {"group": config["group"], "node": config["node"]},
                   "created_at": "2026-12-01T00:00:00Z"}
        plan = {"source_commit": commit, "declaration_digest": declaration, "journal_digest": digest,
                "probe_protocol": config["evidenceProtocol"], "scope": "node_local_keep_predecessor"}
        terminal = {"phase": "archived", "journal_digest": digest, "journal": journal, "plan": plan,
                    "result": {"outcome": "verified"}, "front_drain": {"forced_connections": 0}}
        with TemporaryDirectory() as td, patch.dict(driver.os.environ, {"GITHUB_SHA": commit}), \
                patch.object(driver, "ActiveCluster") as cluster, patch.object(driver.time, "sleep"):
            path = Path(td) / "receipt.json"
            call = cluster.return_value.exec_guardian
            call.side_effect = [json.dumps(dict(terminal, phase="reserved")).encode(), json.dumps(journal).encode(),
                                b"claimed", driver.GuardianCommandError("EOF"), json.dumps(terminal).encode()]
            driver.run(config, path)
            self.assertEqual(json.loads(path.read_text())["observation"], "verified_and_drained")
            self.assertEqual([item.args[1] for item in call.call_args_list],
                             ["node-worker-status", "node-worker-seal", "node-worker-claim", "node-worker-status", "node-worker-status"])
            self.assertEqual(call.call_args_list[-1], call.call_args_list[-2])
            for problem, count in [(TimeoutExpired("status", 1), 3), (ValueError("identity changed"), 1), (b"{}", 1)]:
                call.reset_mock()
                call.side_effect = [problem] * count
                with self.assertRaises((ValueError, TimeoutExpired)):
                    driver.run(config, path)
                self.assertEqual(call.call_count, count)
                self.assertTrue(all(c.args[1] == "node-worker-status" for c in call.call_args_list))

    def test_rearm_write_accepts_only_exact_kubernetes_generation_annotation(self):
        generation = "deprecated.daemonset.template.generation"
        before = {"metadata": {"uid": "controller", "generation": 32}}
        expected = {generation: "32", "rearmed": "receipt", "peer-retired": "retained"}
        after = {"metadata": {"uid": "controller", "generation": 33, "annotations": dict(expected, **{generation: "33"})}, "spec": {"template": {"placement": "unchanged-peer"}}}
        template = copy.deepcopy(after["spec"]["template"])
        driver.verify_rearm_write(before, after, template, expected)
        for key, value in [(generation, "34"), ("peer-retired", "changed"), ("rearmed", "different")]:
            modified = copy.deepcopy(after)
            modified["metadata"]["annotations"][key] = value
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "exact rearm"):
                driver.verify_rearm_write(before, modified, template, expected)

    def test_rearm_lease_classifies_only_a_bound_holder_as_contention(self):
        cfg = pinned()
        helper = driver.parking.Cluster(cfg)
        name, labels = "fugue-production-worker", {"component": "worker"}
        lease = {"metadata": {"name": name, "namespace": cfg["namespace"], "uid": "lease-uid", "resourceVersion": "10", "labels": labels}, "spec": {"holderIdentity": "writer", "leaseDurationSeconds": 900}}
        with patch.object(helper, "get", return_value=lease), patch.object(helper, "lease_patch") as write:
            with self.assertRaisesRegex(driver.parking.LeaseBusy, "in use"):
                helper.lock(name, labels, 900)
            with self.assertRaisesRegex(ValueError, "different binding") as rejected:
                helper.lock(name, labels, 120)
            self.assertNotIsInstance(rejected.exception, driver.parking.LeaseBusy)
            write.assert_not_called()

    def test_rearm_waits_for_contention_without_holding_partial_leases(self):
        calls = []
        class Helper:
            def lock(self, name, labels, ttl):
                calls.append(("lock", name))
                if len(calls) == 2:
                    raise driver.parking.LeaseBusy(name)
                return name

            def unlock(self, name):
                calls.append(("release", name))

        component, group = "fugue-production-worker", "fugue-authority-pool"
        with patch.object(driver.time, "sleep", side_effect=lambda delay: calls.append(("wait", delay))):
            with driver.rearm_leases(Helper(), "worker", "pool") as held:
                self.assertEqual(held, [component, group])
        self.assertEqual(calls, [("lock", component), ("lock", group), ("release", component), ("wait", 3), ("lock", component), ("lock", group), ("release", group), ("release", component)])

    def test_rearm_wait_is_bounded_and_binding_errors_fail_closed(self):
        class Helper:
            def __init__(self, error):
                self.error = error

            def lock(self, *_):
                raise self.error

        with patch.object(driver.time, "sleep") as delay:
            with self.assertRaisesRegex(ValueError, "timed out waiting"):
                with driver.rearm_leases(Helper(driver.parking.LeaseBusy("busy")), "worker", "pool", wait_seconds=0):
                    self.fail("contended lease acquired")
            with self.assertRaisesRegex(ValueError, "different binding"):
                with driver.rearm_leases(Helper(ValueError("different binding")), "worker", "pool"):
                    self.fail("foreign lease acquired")
        delay.assert_not_called()

    def test_rearm_accepts_peer_retirement_without_mutating_peer_placement(self):
        cfg = pinned()
        node = cfg["node"]
        candidate = cfg["candidate"]
        candidate["daemonSet"] = "worker-fixture"
        digest = "sha256:" + "a" * 64
        cfg["rearm"] = {"journalDigest": digest}
        decision = {"node": node, "plan": {"daemonset_uid": "worker-controller", "generation": 30}}
        labels = {"fugue.io/edge-slot": candidate["slot"], "fugue.io/edge-group-id": cfg["group"]}
        suffix = hashlib.sha256(node.encode()).hexdigest()[:20]
        parked, enabled = "fugue.pro/worker-retired-" + suffix, "fugue.pro/worker-rearmed-" + suffix
        own = {"key": "metadata.name", "operator": "NotIn", "values": [node]}
        peer = {"key": "metadata.name", "operator": "NotIn", "values": ["node-other"]}
        def terms(owner):
            affinity = owner["spec"]["template"]["spec"]["affinity"]["nodeAffinity"]
            return affinity["requiredDuringSchedulingIgnoredDuringExecution"]["nodeSelectorTerms"]
        initial = {"metadata": {"uid": "worker-controller", "name": candidate["daemonSet"], "generation": 32, "annotations": {parked: json.dumps(decision), "other-receipt": "retained"}},
                   "spec": {"updateStrategy": {"type": "OnDelete"}, "template": {"metadata": {"labels": labels, "annotations": {"fugue.pro/source-commit": candidate["source"]}}, "spec": {"containers": [{"name": "edge", "image": "registry.example/worker@" + candidate["imageDigest"]}], "affinity": {"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [{"matchFields": [own, peer]}]}}}}}}}
        annotations, template = driver.candidate_rearm_template(initial, cfg, decision)
        self.assertEqual(annotations, {enabled: digest, "other-receipt": "retained"})
        rearmed = copy.deepcopy(initial)
        rearmed["metadata"].update(annotations=annotations, generation=33)
        rearmed["spec"]["template"] = template
        self.assertEqual(terms(rearmed), [{"matchFields": [peer]}])
        self.assertEqual(driver.peer_template(initial, cfg, None, decision), driver.peer_template(rearmed, cfg, None, decision))
        self.assertEqual(driver.candidate_rearm_template(rearmed, cfg, decision), (None, template))
        terms(rearmed)[0]["matchFields"].append(own)
        with self.assertRaisesRegex(ValueError, "outside the exact rearm"):
            driver.candidate_rearm_template(rearmed, cfg, decision)
        initial["metadata"]["annotations"][parked] = json.dumps(dict(decision, node="another-node"))
        with self.assertRaisesRegex(ValueError, "does not match|no longer matches"):
            driver.candidate_rearm_template(initial, cfg, decision)

    def test_discovered_peer_must_prove_exclusion_before_omitting_live_checks(self):
        config = pinned()
        config.pop("peers")
        driver.validate(config)
        cluster = driver.ActiveCluster(config)
        physical = {"metadata": {"name": "peer-node", "uid": "peer-uid"}, "status": {"conditions": [{"type": "Ready", "status": "Unknown"}]}}
        member = {"node": "peer-node", "node_uid": "peer-uid", "group": config["group"], "component": "edge-worker-fixture", "reason": "network_unavailable"}
        policy = {"namespace": config["namespace"], "members": [member]}
        cluster.participation_policy = policy
        selector = {"fugue.io/edge-node": "peer-node"}
        spec = {"type": "ClusterIP", "selector": selector, "externalIPs": ["9.9.9.9"], "externalTrafficPolicy": "Local", "ports": [{"name": "http", "port": 80, "targetPort": 80, "protocol": "TCP"}, {"name": "https", "port": 443, "targetPort": 443, "protocol": "TCP"}]}
        svc = {"metadata": {"name": "peer-service", "uid": "service-peer", "annotations": {"transport.fugue.dev/phase": "serving", driver.stage.GENERATION: "1", driver.stage.DIGEST: driver.kube.digest(driver.kube.service_projection(spec))}}, "spec": spec}
        edge = {"public_ipv4": "9.9.9.9", "observation": {"reason": "heartbeat_stale", "heartbeat_fresh": False, "dns_admission_intent": {"state": "suspended", "reason": "network_unavailable", "serving_evidence": "excluded_from_verified_full"}}}
        endpoints = {"items": [{"metadata": {"uid": "slice", "ownerReferences": [{"kind": "Service", "uid": "service-peer", "controller": True}]}, "endpoints": [{"nodeName": "peer-node", "conditions": {"ready": False, "serving": False}}]}]}
        roster = {config["node"]: {}, "peer-node": physical}
        with patch.object(cluster, "roster", return_value=roster), patch.object(participation, "serving_services", return_value=[svc]), \
                patch.object(cluster, "read_service", return_value=svc), patch.object(participation, "read_edge_node", return_value=edge), \
                patch.object(driver.front, "read", return_value=endpoints), \
                patch.object(cluster, "service_front", side_effect=ValueError("live Front proof required")) as live:
            self.assertEqual(cluster.peer_snapshot()["peer-node"]["state"], "isolated")
            edge["observation"]["dns_admission_intent"]["serving_evidence"] = "excluded_across_full_transition"
            self.assertEqual(cluster.peer_snapshot()["peer-node"]["state"], "isolated")
            live.assert_not_called()
            physical["status"]["conditions"][0]["status"] = "True"
            self.assertEqual(cluster.peer_snapshot()["peer-node"]["state"], "isolated")
            physical["status"]["conditions"][0]["status"] = "Unknown"
            live.assert_not_called()
            for mutation in ("unknown_dns_selection", "missing_owner_policy", "serving_endpoint", "ready_with_serving_endpoint", "wrong_reason", "recovered"):
                original, state = copy.deepcopy(edge), copy.deepcopy(physical)
                try:
                    if mutation == "unknown_dns_selection":
                        edge["observation"]["dns_admission_intent"]["serving_evidence"] = "not_evaluated"
                    elif mutation == "missing_owner_policy":
                        cluster.participation_policy = None
                    elif mutation == "serving_endpoint":
                        endpoints["items"][0]["endpoints"][0]["conditions"]["serving"] = True
                    elif mutation == "ready_with_serving_endpoint":
                        physical["status"]["conditions"][0]["status"] = "True"
                        endpoints["items"][0]["endpoints"][0]["conditions"]["ready"] = True
                    elif mutation == "wrong_reason":
                        edge["observation"]["dns_admission_intent"]["reason"] = "maintenance"
                    else:
                        physical["status"]["conditions"][0]["status"] = "True"
                        edge["observation"].update(reason="inventory_checks_passed", heartbeat_fresh=True)
                    with self.subTest(mutation=mutation), self.assertRaisesRegex(ValueError, "live Front proof|serving or unproven"):
                        cluster.peer_snapshot()
                finally:
                    edge.update(original)
                    physical.update(state)
                    endpoints["items"][0]["endpoints"][0]["conditions"].update(serving=False, ready=False)
                    cluster.participation_policy = policy
            physical["status"]["conditions"][0]["status"] = "True"
            edge["observation"].update(reason="inventory_checks_passed", heartbeat_fresh=True)
            annotations = physical["metadata"]["annotations"] = {participation.ANNOTATION: json.dumps(participation.hold(member)), participation.STATE: json.dumps({"schema": participation.STATE_SCHEMA, "owner": participation.participation_owner(member), "phase": "recovering"})}
            live.reset_mock()
            self.assertEqual(cluster.peer_snapshot()["peer-node"]["state"], "isolated")
            live.assert_not_called()
            state = annotations[participation.STATE]
            annotations[participation.STATE] = state.replace('"recovering"', '"active"')
            with self.assertRaisesRegex(ValueError, "live Front proof"):
                cluster.peer_snapshot()
            annotations[participation.STATE] = state
            endpoints["items"][0]["endpoints"][0]["conditions"]["ready"] = True
            with self.assertRaisesRegex(ValueError, "live Front proof"):
                cluster.peer_snapshot()

    def test_shadow_keeps_verified_dns_exclusion_separate_from_direct_front(self):
        member = {"node": "peer-node", "node_uid": "physical-uid", "group": "pool-a", "component": "edge-worker-fixture", "reason": "quota_exhausted"}
        node = {"metadata": {"name": "peer-node", "uid": "physical-uid"}}
        policy = {"namespace": "platform"}
        spec = {"type": "ClusterIP", "selector": {"fugue.io/edge-node": "peer-node"}, "externalIPs": ["192.0.2.10"], "externalTrafficPolicy": "Local", "ports": [{"name": "https", "port": 443, "targetPort": 443, "protocol": "TCP"}]}
        svc = {"metadata": {"name": "peer-service", "uid": "service-uid", "labels": {"app.kubernetes.io/managed-by": driver.stage.MANAGER}, "annotations": {"transport.fugue.dev/phase": "serving", driver.stage.DIGEST: driver.kube.digest(driver.kube.service_projection(spec))}}, "spec": spec}
        intent = {"state": "suspended", "reason": "quota_exhausted", "serving_evidence": "excluded_from_verified_full"}
        edge = {"id": "peer-node", "edge_group_id": "pool-a", "public_ipv4": "192.0.2.10", "observation": {"heartbeat_fresh": True, "dns_admission_intent": intent}}
        endpoint = {"nodeName": "peer-node", "conditions": {"ready": True}}
        slices = {"items": [{"metadata": {"uid": "slice", "ownerReferences": [{"kind": "Service", "uid": "service-uid", "controller": True}]}, "endpoints": [endpoint]}]}
        with patch.object(driver.front, "read", return_value=slices) as read:
            def observe():
                return participation.observe_handoff_participation(policy, member, node, svc, edge)

            live = observe()
            self.assertEqual(live["global_dns"], "excluded")
            self.assertEqual(live["front_endpoints"], "serving")
            self.assertEqual(live["heartbeat"], "fresh")
            endpoint["conditions"] = {"ready": False, "serving": False}
            self.assertEqual(observe(), dict(live, front_endpoints="not_serving"))
            intent["serving_evidence"] = "excluded_across_full_transition"
            self.assertEqual(observe()["global_dns"], "excluded")
            intent["serving_evidence"] = "not_evaluated"
            edge["observation"].update(heartbeat_fresh=False, reason="heartbeat_stale")
            self.assertEqual(observe()["global_dns"], "exclusion_unproven")
            intent["serving_evidence"] = "excluded_from_verified_full"
            edge["public_ipv4"] = "192.0.2.11"
            self.assertEqual(observe()["global_dns"], "exclusion_unproven")
            edge["public_ipv4"] = "192.0.2.10"
            node["metadata"]["annotations"] = {participation.ANNOTATION: json.dumps({"reason": "maintenance"})}
            self.assertEqual(observe()["global_dns"], "hold_conflict")
            endpoint["nodeName"] = "another-node"
            with self.assertRaisesRegex(ValueError, "unproven Front endpoint"):
                observe()
            self.assertTrue(all(call.args[:2] == ("get", "endpointslices") for call in read.call_args_list))

    def test_candidate_uses_guardian_repair_release_wire_fields(self):
        candidate = pinned()["candidate"]
        self.assertEqual(driver.candidate_wire(candidate), {"Slot": "a", "BundleGeneration": "bundle.p45.r1", "WorkerSourceCommit": "a"*40, "WorkerImageDigest": "sha256:" + "a"*64})

    def test_declaration_allows_no_generic_command_or_unpinned_candidate(self):
        config = pinned()
        self.assertEqual(driver.validate(config), config)
        for key, value in (("nodeUID", "other"), ("probe", {"host": "ok.example.test", "path": "/\r\nHeader"}),
                           ("peers", [{"node": config["node"], "service": "peer-front", "uid": config["nodeUID"]}]),
                           ("front", dict(config["front"], address="127.0.0.1")),
                           ("guardian", dict(config["guardian"], command="anything")),
                           ("candidate", dict(config["candidate"], slot="b")),
                           ("candidate", dict(config["candidate"], imageDigest="latest"))):
            with self.subTest(key=key), self.assertRaises(ValueError):
                driver.validate(dict(config, **{key: value}))

    def test_fixed_rotation_requires_exact_fixed_candidate_and_real_drain_witness(self):
        config = pinned()
        with self.assertRaisesRegex(ValueError, "fixed rotation"):
            driver.validate(dict(config, fixedRotation=True))
        config["candidate"]["daemonSet"] = config["candidate"].pop("deployment")
        config["probeIngress"] = {"service": "probe-front", "uid": "00000000-0000-4000-8000-000000000004", "generation": 1, "port": 15443}
        with self.assertRaisesRegex(ValueError, "drain evidence"):
            driver.validate(dict(config, fixedRotation=True))
        config.update(verifyDrain=True, fixedRotation=True)
        config["probe"]["bodyDigest"] = "sha256:" + "f"*64
        self.assertEqual(driver.validate(config), config)
        f = Fixture()
        f.journal["fixed_rotation"] = True
        f.activation["reason"] = "advance fixed Worker using journal " + f.journal["digest"]
        cluster = unittest.mock.Mock()
        cluster.exec_guardian.side_effect = [b"pending", b"activated", b"invalid"]
        adapter = driver.ClaimedHandoff(cluster, {}, f.journal, "guardian")
        self.assertEqual(adapter.phase(f.before), "pending")
        self.assertEqual(adapter.phase(dict(f.before)), "pending")
        self.assertEqual(adapter.phase(f.activation), "activated")
        cluster.exec_guardian.assert_called_with("guardian", "node-worker-progress", driver.front.canonical({"journal": f.journal, "activation": f.activation}).encode())
        self.assertEqual(cluster.exec_guardian.call_count, 2)
        with self.assertRaisesRegex(ValueError, "unknown Guardian"):
            adapter.phase(dict(f.activation, reason="unrelated"))

    def test_immutable_input_readback_does_not_repeat_a_lost_write(self):
        adapter = driver.ClaimedHandoff(unittest.mock.Mock(), {}, {"recipient": {"group": "edge-group-fixture"}, "digest": "sha256:" + "b"*64}, {})
        adapter.cluster.ns = "system-fixture"
        target = {}

        def lose(*_, body):
            target.update(json.loads(body))
            target["metadata"].update(uid="created", resourceVersion="1")
            raise TimeoutExpired("fixture", 1)

        adapter.cluster.get_config.side_effect = lambda name: target if name == target["metadata"]["name"] else None
        with patch.object(driver.kube, "kubectl", side_effect=lose) as kubectl:
            adapter.arm({"held": "old"})
            kubectl.assert_called_once()
        adapter.cluster.get_config.side_effect = None
        adapter.cluster.get_config.return_value = dict(target, data={"arm.json": "{}"})
        with patch.object(driver.kube, "kubectl", side_effect=TimeoutExpired("fixture", 1)) as kubectl:
            with self.assertRaisesRegex(ValueError, "another input"):
                adapter.arm({"held": "old"})
            kubectl.assert_called_once()

    def test_lost_claim_is_left_unarmed_and_peer_change_fails_real_receipt(self):
        for result in ("lost_claim", "rejected_claim", "peer_moved", "ok"):
            with self.subTest(result=result), TemporaryDirectory() as td:
                config, f = pinned(), Fixture()
                evidence = Path(td) / "receipt.json"
                unsigned = {k: v for k, v in f.journal.items() if k not in ("digest", "created_at")}
                baseline = {"peer": {"process": "same"}}
                different = {"peer": {"process": "new"}}
                with patch.object(driver, "ActiveCluster") as cluster_class, patch.object(driver, "ClaimedHandoff") as adapter_class, patch.object(driver.handoff, "handoff") as exercise:
                    cluster = cluster_class.return_value
                    cluster.exact_actors.return_value = ({"name": "front"}, {"name": "guardian"}, copy.deepcopy(unsigned))
                    cluster.peer_snapshot.side_effect = [baseline, baseline, different if result == "peer_moved" else baseline, baseline]

                    def execute(_, subcommand, raw):
                        if subcommand == "node-worker-seal":
                            payload = json.loads(raw)
                            payload["digest"] = f.journal["digest"]
                            return json.dumps(payload).encode()
                        if result == "lost_claim":
                            raise TimeoutExpired("fixture", 1)
                        if result == "rejected_claim":
                            raise ValueError("Guardian component Lease was busy")
                        return b"{}"

                    cluster.exec_guardian.side_effect = execute
                    adapter_class.return_value.phase.return_value = "pending"
                    if result == "rejected_claim":
                        adapter_class.return_value.require_claim.side_effect = ValueError("missing journal")
                    exercise.return_value = {"outcome": "verified"}
                    if result == "ok":
                        driver.run(config, evidence)
                    else:
                        with self.assertRaises(ValueError):
                            driver.run(config, evidence)
                    actual = json.loads(evidence.read_text())
                    self.assertEqual(actual["peers_unchanged"], result != "peer_moved")
                    if result in ("lost_claim", "rejected_claim"):
                        exercise.assert_not_called()
                        adapter_class.return_value.require_claim.assert_called_once()
                        self.assertNotIn("guardian_result", actual)
                        self.assertIn("claim_command_error", actual)
                        if result == "rejected_claim":
                            self.assertEqual(actual["error"], "Guardian component Lease was busy")
                            self.assertEqual(actual["claim_readback_error"], "missing journal")
                    else:
                        exercise.assert_called_once()

    def test_actions_mutations_require_an_explicit_declaration_and_common_concurrency(self):
        workflow = (Path(__file__).resolve().parents[1] / ".github/workflows/ci.yml").read_text()
        plan = workflow.split("\n  production_maintenance_plan:", 1)[1].split("\n\n", 1)[0]
        body = workflow.split("\n  node_worker_handoff:", 1)[1].split("\n\n", 1)[0]
        self.assertIn('scripts.release_operations "$BASE_SHA" "$GITHUB_SHA" --github-output "$GITHUB_OUTPUT"', plan)
        self.assertIn("steps.selected.outputs.worker", plan)
        self.assertIn("needs.production_maintenance_plan.outputs.worker != ''", body)
        self.assertIn("CONFIG: ${{ needs.production_maintenance_plan.outputs.worker }}", body)
        self.assertIn("git diff --exit-code HEAD origin/main", body)
        for name in ("node_worker_handoff", "front_replacement", "front_replacement_recovery", "front_serving_handoff", "front_public_recovery"):
            job = workflow.split("\n  " + name + ":\n", 1)[1].split("\n    steps:", 1)[0]
            self.assertIn("group: fugue-production-front-executor-replacement", job)
