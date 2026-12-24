import copy
import json
from datetime import datetime, timezone, timedelta
from pathlib import Path
import unittest
from unittest.mock import patch

from scripts import edge_host_bindings as bindings, edge_host_traffic as traffic
from scripts import edge_host_handoff as handoff
from scripts.edge_fleet import GROUP, NODE

TEST_ENVIRONMENT = "unit"


class Coverage(unittest.TestCase):
    def setUp(self):
        self.row = dict(node="edge-a", group="group-a")
        self.address = "8.8.8.8"
        self.alternate = "edge-b"
        self.query = dict(name="app.example", ttl=60, candidates=[dict(ip=self.address, edge_id="edge-a")])
        self.peer = dict(edge_id="edge-b", edge_group_id="group-a", family="A",
                         probe_ids=["cert", "origin"], address="8.8.4.4")
        self.source = dict(self.peer, edge_id="edge-a", probe_ids=["old"], address=self.address)
        self.record = dict(hostname=self.query["name"], minimum_healthy_edges=1, targets=[self.source, self.peer])
        self.plan = dict(records=[self.record], probes=[self.peer, self.source])
        self.bundle = dict(readiness_plan=self.plan, query_views=[dict(records=[self.query])])

    def check(self, *ready, absent=False):
        return traffic.check_plan(self.bundle, self.row, self.address, self.alternate, set(ready), absent=absent)

    def test_all_probe_ids_must_survive_on_peer_for_each_name(self):
        self.assertEqual(self.check("cert", "origin")["affected"], 1)
        with self.assertRaisesRegex(ValueError, "insufficient"):
            self.check("cert", "old")
        self.record["minimum_healthy_edges"] = 2
        with self.assertRaisesRegex(ValueError, "insufficient"):
            self.check("cert", "origin", "old")

    def test_absent_peer_is_not_a_pending_probe(self):
        other = dict(self.peer, edge_id="edge-c", address="9.9.9.8", probe_ids=["other"])
        self.plan["probes"] = [self.source, other]
        self.record["targets"] = [self.source, other]
        with self.assertRaisesRegex(ValueError, "missing paired destination") as err:
            self.check("other")
        self.assertNotIsInstance(err.exception, traffic.DNSObservationPending)

    def test_scope_and_residual_probe_both_block_withdrawal(self):
        self.record["targets"] = [self.peer]
        self.query["scoped_candidates"] = [dict(candidates=self.query.pop("candidates"))]
        with self.assertRaisesRegex(ValueError, "still probing"):
            self.check("cert", "origin", absent=True)
        self.plan["probes"] = [self.peer]
        with self.assertRaisesRegex(ValueError, "unexpected DNS reference"):
            self.check("cert", "origin", absent=True)
        self.query.pop("scoped_candidates")
        self.assertEqual(self.check("cert", "origin", absent=True)["affected"], 0)

    def read_coverage(self, api, *, until=None, names=("a", "b")):
        snapshot = dict(nodes=[dict(node=name, roles=dict(dns=True)) for name in names])
        return traffic.dns_coverage(api, snapshot, self.row, self.address, self.alternate,
                                    absent=False, until=until)

    def dns_rows(self, generation, ready=("a", "b")):
        at = datetime.fromtimestamp(traffic.time.time(), timezone.utc).isoformat()
        rows = []
        for key, address in (("a", "9.9.9.9"), ("b", "8.8.4.4")):
            observation = dict(source="selected_artifact_consumer", observed_at=at,
                               backend_pod_uid=key if key in ready else "",
                               state="ready" if key in ready else "unknown",
                               artifact_id=generation, artifact_release_id="release-"+generation,
                               release_set_id="set-"+generation)
            rows.append(dict(id=key, healthy=key in ready, edge_group_id="group", public_ipv4=address,
                             udp_listen=True, tcp_listen=True, serving_observation=observation))
        return dict(nodes=rows)

    def dns_facts(self, key, generation):
        expiry = (datetime.now(timezone.utc) + timedelta(seconds=90)).isoformat()
        assignment = dict(artifact_id=generation, artifact_release_id="release-"+generation,
                          release_set_id="set-"+generation)
        return dict(backend=dict(pod_uid=key), ready=True, ready_probe_ids=["cert", "origin"],
                    snapshot=dict(assignment=assignment, node_id=key, edge_group_id="group",
                                  checkpoint_valid_until=expiry))

    def child(self, generation):
        return dict(artifact=dict(id=generation, status="validated",
                                   artifact_kind="dns_answer_bundle", content=self.bundle))

    @patch.object(traffic.time, "sleep")
    def test_incomplete_reads_must_converge_in_one_snapshot(self, sleep):
        answers = iter([(), (), ("a",), ("b",), ("a", "b"), ("a", "b")])

        def api(method, path):
            self.assertEqual(method, "GET")
            if path == "/v1/dns/nodes":
                return self.dns_rows("one", next(answers))
            if path == "/v1/admin/artifacts/one":
                return self.child("one")
            return self.dns_facts(path.split("/")[-1], "one")

        result, _ = self.read_coverage(api)
        self.assertEqual(set(result["plans"]), {"a", "b"})
        self.assertEqual(sleep.call_count, 4)
        answers = iter([("a",), ("a", "b")])
        with patch.object(traffic.time, "time", return_value=100), self.assertRaisesRegex(ValueError, "incomplete"):
            self.read_coverage(api, until=115)
        self.assertEqual(next(answers), ("a", "b"))
        answers = iter([("a",)] * 6)
        with self.assertRaisesRegex(ValueError, "incomplete"):
            self.read_coverage(api)
        answers = iter([("a", "b")])
        with self.assertRaisesRegex(ValueError, "unaccounted"):
            self.read_coverage(api, names=("a",))

    @patch.object(traffic.time, "sleep")
    def test_release_turnover_invalidates_the_entire_dns_read(self, sleep):
        for cause in ("unavailable", "assignment", "final_selection", "expiry", "peer_probe", "quorum_probe"):
            with self.subTest(cause):
                reads = []
                generation = "old"

                def api(method, path):
                    nonlocal generation
                    self.assertEqual(method, "GET")
                    if path == "/v1/dns/nodes":
                        return self.dns_rows(generation)
                    if path == "/v1/admin/artifacts/" + generation:
                        child = copy.deepcopy(self.child(generation))
                        if cause == "peer_probe":
                            plan = child["artifact"]["content"]["readiness_plan"]
                            other = dict(self.peer, edge_id="edge-c", address="9.9.9.8", probe_ids=["other"])
                            plan["probes"].append(other)
                            plan["records"][0]["targets"].append(other)
                        return child
                    key = path.split("/")[-1]
                    reads.append((generation, key))
                    facts = self.dns_facts(key, generation)
                    if key == "b" and generation == "old":
                        if cause in ("peer_probe", "quorum_probe"):
                            facts["ready_probe_ids"] = ["cert", "other"] if cause == "peer_probe" else ["cert"]
                        if cause == "unavailable":
                            raise traffic.ArtifactHTTPError(503)
                        if cause == "assignment":
                            return self.dns_facts(key, "new")
                        if cause == "final_selection":
                            generation = "new"
                        if cause == "expiry":
                            facts["snapshot"]["checkpoint_valid_until"] = datetime.now(timezone.utc).isoformat()
                    return facts

                def after_wait(_):
                    nonlocal generation
                    generation = "new"

                sleep.side_effect = after_wait
                result, _ = self.read_coverage(api)
                self.assertEqual(reads, [("old", "a"), ("old", "b"), ("new", "a"), ("new", "b")])
                expected = {key: ["group", key, "new", "set-new", "release-new"] for key in ("a", "b")}
                self.assertEqual(result["consumers"], traffic.digest(traffic.canonical(expected)))
                sleep.assert_called_once_with(20)
                sleep.reset_mock(side_effect=True)

    @patch.object(traffic.time, "sleep")
    def test_dns_failure_preserves_authority_and_maintenance_deadline(self, sleep):
        calls = []

        def api(method, path):
            self.assertEqual(method, "GET")
            calls.append(path)
            raise traffic.ArtifactHTTPError(code)

        for code in (401, 403, 404, 500):
            with self.subTest(code=code), self.assertRaises(traffic.ArtifactHTTPError):
                self.read_coverage(api)
        sleep.assert_not_called()
        code = 503
        with patch.object(traffic.time, "time", return_value=100), self.assertRaises(ValueError) as failed:
            self.read_coverage(api, until=105)
        self.assertEqual(failed.exception.__cause__.status, 503)
        self.assertEqual(len(calls), 5)
        sleep.assert_not_called()

    def test_multiple_zones_on_same_receiver_use_one_exact_backend(self):
        now = datetime.now(timezone.utc)
        assignment = dict(artifact_id="child", artifact_release_id="release", release_set_id="set")
        observation = dict(state="ready", source="selected_artifact_consumer", backend_pod_uid="uid",
                           observed_at=now.isoformat(), **assignment)
        dns = dict(physical_node_id="node-a", edge_group_id="group-a", public_ipv4="9.9.9.9",
                   healthy=True, udp_listen=True, tcp_listen=True, serving_observation=observation)
        records = [dict(dns, id="zone-a"), dict(dns, id="zone-b")]
        facts = dict(ready=True, ready_probe_ids=["cert", "origin"], backend=dict(pod_uid="uid"),
                     snapshot=dict(assignment=assignment, node_id="node-a", edge_group_id="group-a",
                                   checkpoint_valid_until=(now+timedelta(seconds=60)).isoformat()))
        values = {
            "/v1/dns/nodes": dict(nodes=records),
            "/v1/admin/artifacts/child": dict(artifact=dict(id="child", status="validated",
                                                         artifact_kind="dns_answer_bundle", content=self.bundle)),
            "/v1/admin/platform-state/dns-runtime-facts/node-a": facts,
        }
        snapshot = dict(nodes=[dict(node="node-a", roles=dict(dns=True))])
        reads = []

        def api(method, path):
            self.assertEqual(method, "GET")
            reads.append(path)
            return values[path]

        def inspect():
            return traffic.dns_coverage(api, snapshot, self.row, self.address, self.alternate, absent=False)

        result, addresses = inspect()
        self.assertEqual(addresses, {"9.9.9.9"})
        self.assertEqual(len(reads), 4)
        self.assertEqual(result["plans"]["node-a"]["ttl"], 60)
        records[1]["serving_observation"] = dict(observation, backend_pod_uid="other")
        with self.assertRaisesRegex(ValueError, "per-zone"):
            inspect()
        records.pop()
        facts["backend"]["pod_uid"] = "changed"
        with self.assertRaisesRegex(ValueError, "changed or expired"):
            inspect()

    def test_maintenance_exclusion_survives_only_a_proven_continuous_withdrawal(self):
        intent = dict(reason="maintenance", state="suspended", serving_evidence="excluded_across_full_transition")
        node = dict(id=self.row["node"], edge_group_id=self.row["group"], public_ipv4=self.address,
                    draining=True, observation=dict(dns_admission_intent=intent))

        def read(method, path):
            self.assertEqual((method, path), ("GET", "/v1/edge/nodes/" + self.row["node"]))
            return dict(node=node)

        self.assertEqual(traffic.exclusion(read, self.row, self.address)["reason"], "maintenance")
        for change in [dict(state="allowed"), dict(reason="network_unavailable"),
                       dict(serving_evidence=""), dict(serving_evidence="included_in_verified_full")]:
            node["observation"]["dns_admission_intent"] = dict(intent, **change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                traffic.exclusion(read, self.row, self.address)

    @patch.object(traffic.time, "sleep")
    def test_wait_for_undecided_gray_before_starting_the_host_clock(self, sleep):
        now = 0
        intent = dict(state="suspended", reason="maintenance")
        node = dict(id=self.row["node"], edge_group_id=self.row["group"], public_ipv4=self.address,
                    draining=True, observation=dict(dns_admission_intent=intent))
        reads = []

        def advance(seconds):
            nonlocal now
            now += seconds

        def api(method, path):
            self.assertEqual(method, "GET")
            if path == "/v1/edge/nodes/" + self.row["node"]:
                reads.append(now)
                intent["serving_evidence"] = "excluded_from_verified_full"
                if 88 <= now < 232:
                    intent["serving_evidence"] = "not_evaluated"
                return dict(node=node)
            self.assertEqual(path, "/v1/admin/edge/nodes/edge-a/dns-maintenance")
            return dict(edge_id=self.row["node"], group=self.row["group"], address=self.address,
                        verified=True, hold="maintenance", gray_pending=now < 88)

        sleep.side_effect = advance
        traffic.prepare_switch(api, self.row, self.address)
        self.assertEqual(reads, [0, 20, 60, 105, 150, 195, 240])
        # The preflight has no authority if the declaration then changes.
        intent["state"] = "allowed"
        with self.assertRaisesRegex(ValueError, "verified maintenance"):
            traffic.exclusion(api, self.row, self.address)

    @patch.object(traffic.time, "sleep")
    def test_rollback_needs_fresh_exclusion_and_fresh_dns_in_one_read(self, sleep):
        now = 0
        intent = dict(state="suspended", reason="maintenance", serving_evidence="not_evaluated")
        node = dict(id=self.row["node"], edge_group_id=self.row["group"], public_ipv4=self.address,
                    draining=True, observation=dict(dns_admission_intent=intent))
        snapshot = dict(nodes=[dict(node="a", roles=dict(dns=True))])
        reads = []

        def advance(seconds):
            nonlocal now
            now += seconds

        def read(method, path):
            self.assertEqual((method, path), ("GET", "/v1/edge/nodes/" + self.row["node"]))
            reads.append(now)
            if now >= 136:
                intent["serving_evidence"] = "excluded_from_verified_full"
            return dict(node=node)

        sleep.side_effect = advance
        with patch.object(traffic.time, "time", side_effect=lambda: now), \
                patch.object(traffic, "dns_snapshot", side_effect=[
                    traffic.DNSObservationPending("new assignment"), "verified"]) as observe:
            result = traffic.dns_coverage(read, snapshot, self.row, self.address, self.alternate, absent=True)
            self.assertEqual(result, "verified")
            self.assertEqual(reads, [0, 20, 60, 105, 150, 195])
            self.assertEqual(observe.call_count, 2)

    @patch.object(traffic.time, "sleep")
    def test_pending_maintenance_cannot_authorize_a_change_or_outlive_its_deadline(self, sleep):
        intent = dict(reason="maintenance", state="suspended", serving_evidence="not_evaluated")
        node = dict(id=self.row["node"], edge_group_id=self.row["group"], public_ipv4=self.address,
                    draining=True, observation=dict(dns_admission_intent=intent))

        def read(method, path):
            self.assertEqual(method, "GET")
            return dict(node=node)

        def check():
            return traffic.exclusion(read, self.row, self.address)

        with self.assertRaises(traffic.DNSObservationPending):
            check()
        with patch.object(traffic.time, "time", return_value=100), self.assertRaisesRegex(ValueError, "incomplete"):
            traffic.observe_dns(check, until=120)
        sleep.assert_not_called()
        for change in [dict(id="other"), dict(draining=False), dict(edge_group_id="other"),
                       dict(public_ipv4=self.peer["address"]), dict(public_ipv6="2001:db8::1")]:
            with self.subTest(change=change), patch.dict(node, change), self.assertRaisesRegex(ValueError, "identity"):
                traffic.observe_dns(check)
        for change in [dict(state="identity_conflict"), dict(reason="network_unavailable"),
                       dict(serving_evidence="included_in_verified_full"), dict(serving_evidence="")]:
            with self.subTest(change=change), patch.dict(intent, change), self.assertRaisesRegex(ValueError, "exclusion"):
                traffic.observe_dns(check)
        sleep.assert_not_called()

        sleep.side_effect = lambda delay: intent.update(state="allowed")
        with self.assertRaisesRegex(ValueError, "verified maintenance"):
            traffic.observe_dns(check)
        sleep.assert_called_once_with(20)

    def test_admitted_listener_keeps_maintenance_separate_from_drain(self):
        pair = dict(sender=self.row["node"], receiver=self.alternate, group=self.row["group"])
        common = dict(edge_group_id=pair["group"], healthy=True, draining=False,
                      last_heartbeat_at=datetime.now(timezone.utc).isoformat(), tls_status="ready",
                      route_bundle_version="current", caddy_applied_version="current", caddy_route_count=2)
        control = dict(reason="maintenance", state="suspended", serving_evidence="excluded_from_verified_full")
        nodes = {pair["sender"]: dict(common, id=pair["sender"], public_ipv4=self.address,
                                      observation=dict(dns_admission_intent=control)),
                 pair["receiver"]: dict(common, id=pair["receiver"], public_ipv4=self.peer["address"])}

        def read(method, path):
            self.assertEqual(method, "GET")
            return dict(node=nodes[path.split("/")[-1]])

        self.assertTrue(traffic.parity(read, pair, self.address, drained=False)["maintenance"])
        with self.assertRaises(ValueError):
            traffic.exclusion(read, self.row, self.address)
        snapshot = dict(nodes=[dict(node="a", roles=dict(dns=True))])
        with patch.object(traffic, "dns_snapshot", side_effect=TimeoutError) as check:
            with self.assertRaises(TimeoutError):
                traffic.coverage(read, {}, snapshot, self.row, dict(node=self.alternate), self.address, {},
                                 absent=True, detached=True, drained=False)
            self.assertTrue(check.call_args.kwargs["absent"])
            control["serving_evidence"] = "included_in_verified_full"
            self.assertFalse(traffic.parity(read, pair, self.address, drained=False)["maintenance"])
            with self.assertRaisesRegex(ValueError, "exclusion"):
                traffic.coverage(read, {}, snapshot, self.row, dict(node=self.alternate), self.address, {},
                                 absent=True, detached=True, drained=False)
            check.assert_called_once()

    def test_one_control_write_even_when_the_result_is_lost(self):
        now = datetime.now(timezone.utc)
        state = dict(last_heartbeat_at=now.isoformat(), edge_id="edge-a", edge_group_id="group-a",
                     draining=False, canary_state="canary", workload_mode="dynamic", canary_weight=1,
                     tls_ready=True, route_ready=True, public_probe_status="passing", dns_eligible=True)
        mutations = []

        def api(verb, path):
            if verb == "POST":
                mutations.append(path)
                raise TimeoutError()
            return dict(desired_state=state)

        with self.assertRaises(TimeoutError):
            traffic.withdraw(api, {}, self.row, self.address, traffic.original_control(state))
        self.assertEqual(mutations, ["/v1/admin/edge/nodes/edge-a/drain"])

    @patch.object(traffic.time, "sleep")
    def test_withdrawing_a_host_checks_both_probes_on_the_same_invocation(self, sleep):
        state = dict(last_heartbeat_at=datetime.now(timezone.utc).isoformat(), edge_id="edge-a", edge_group_id="group-a",
                     draining=False, canary_state="canary", workload_mode="dynamic", canary_weight=1,
                     tls_ready=True, route_ready=True, public_probe_status="passing", dns_eligible=True)
        drained = dict(state, draining=True, canary_state="drained", dns_eligible=False)
        writes = []

        def api(verb, path):
            if verb == "POST":
                writes.append(path)
            return dict(desired_state=drained if writes else state)

        owner = dict(digest="b"*64)
        samples = [dict(announcement=traffic.ANNOUNCEMENT, at=10), dict(announcement="", at=30)]
        with patch.object(traffic, "probe", side_effect=samples) as probe:
            result = traffic.withdraw(api, {}, self.row, self.address, traffic.original_control(state), owner=owner)
        self.assertEqual(writes, ["/v1/admin/edge/nodes/edge-a/drain"])
        self.assertEqual(result["stopped"], samples[-1])
        self.assertEqual([call.kwargs["owner"] for call in probe.call_args_list], [owner, owner])
        self.assertGreater(result["expires"], samples[-1]["at"])

    @patch.object(traffic.time, "sleep")
    def test_resume_restores_only_the_captured_admission_with_dns_still_held(self, sleep):
        state = dict(last_heartbeat_at=datetime.now(timezone.utc).isoformat(),
                     edge_id=self.row["node"], edge_group_id=self.row["group"], workload_mode="dynamic",
                     draining=False, canary_state="canary", canary_weight=1, tls_ready=True,
                     route_ready=True, public_probe_status="passing", dns_eligible=True)
        original = traffic.original_control(state)
        drained = dict(state, draining=True, canary_state="drained", dns_eligible=False)
        owner = {"digest": "a"*64}

        def execute(*, lost=False, changed=False, held=True):
            def api(method, path):
                if method == "POST":
                    self.assertEqual(path, "/v1/admin/edge/nodes/edge-a/undrain")
                    writes.append(path)
                    if lost:
                        raise TimeoutError()
                    return dict(desired_state=state)
                if path.endswith("desired-state"):
                    return dict(desired_state=state if writes else drained)
                hold = dict(state="suspended", reason="maintenance", serving_evidence="excluded_from_verified_full")
                if not held:
                    hold["state"] = "allowed"
                return dict(node=dict(id="edge-a", edge_group_id="group-a", public_ipv4=self.address,
                                      draining=not writes, observation=dict(dns_admission_intent=hold)))
            samples = [dict(body="ok", announcement=""), dict(body="ok", announcement=traffic.ANNOUNCEMENT)]
            with patch.object(traffic, "probe", side_effect=samples) as probe:
                prior = dict(original, canary_weight=2) if changed else original
                result = traffic.resume(api, {}, self.row, self.address, prior, owner, "ok")
                self.assertEqual(probe.call_args.kwargs["owner"], owner)
                self.assertEqual(result, samples[-1])

        writes = []
        for option in (dict(changed=True), dict(held=False)):
            with self.assertRaises(ValueError):
                execute(**option)
            self.assertFalse(writes)
        with self.assertRaises(TimeoutError):
            execute(lost=True)
        self.assertEqual(len(writes), 1)
        writes.clear()
        execute()
        self.assertEqual(len(writes), 1)
        self.assertEqual(sleep.call_count, 2)

    def test_legacy_ssh_must_match_acknowledged_projection(self):
        uid = "a"*36
        route = dict(hostname="ssh.example", public_port=2222, target_port=22)
        legacy = dict(hostNetwork=True, ready=True, uid="legacy",
                      loaded=dict(listeners=1, active_conns=0, bundle_version="before"))
        node = dict(self.row, components=dict(ssh=2), sshFronts=[
            legacy, dict(hostNetwork=False, ready=True, uid=uid)])
        now = datetime.now(timezone.utc)
        actual = dict(routes=1, digest=traffic.projection([route]), copies=1)
        ack = dict(edge_id="edge-a", edge_group_id="group-a", instance_uid=uid, persisted=True,
                   observed_at=now.isoformat(), expires_at=(now+timedelta(seconds=40)).isoformat(),
                   routes=[route], connections=[], bundle_version="current", route_digest="digest")

        def api(*args):
            return dict(fresh=True, current_routes_match=True, acknowledgement=ack)

        with self.assertRaisesRegex(ValueError, "legacy"):
            traffic.ssh_coverage(api, node, actual)
        legacy["loaded"]["bundle_version"] = "current"
        self.assertEqual(traffic.ssh_coverage(api, node, actual, withdrawn=True)[1], {"ssh.example"})
        ack["connections"] = [dict(count=1)]
        with self.assertRaisesRegex(ValueError, "active SSH"):
            traffic.ssh_coverage(api, node, actual, withdrawn=True)


class PublicBinding(unittest.TestCase):
    def setUp(self):
        self.row = dict(node="a", machine="machine", group="region", dependencies=["ssh_handoff"])
        self.ip = "192.0.2.12"
        self.services = []
        for manager, ports in [(bindings.FRONT, [80, 443]), (bindings.PROBE, [15443]),
                               (bindings.SSH, [3022]), (None, [443])]:
            name = manager or "udp"
            item = dict(name=name, namespace="ns", uid=name, resourceVersion="1", annotations={},
                        labels={"app.kubernetes.io/managed-by": manager})
            selector = {NODE:"a", GROUP:"region"} if manager != bindings.SSH else {"fugue.pro/ssh-front-slot":"slot"}
            spec = dict(type="ClusterIP", selector=selector, ipFamilies=["IPv4"], externalIPs=[self.ip],
                        externalTrafficPolicy="Local",
                        ports=[dict(port=port, protocol="TCP" if manager else "UDP") for port in ports])
            self.services.append(dict(metadata=item, spec=spec))

    def inspect(self):
        return bindings.inventory(self.services, self.row, self.ip, "ns")

    def test_service_recreation_or_changed_route_invalidates_saved_owner(self):
        before = self.inspect()
        first = self.services[0]
        first["metadata"]["annotations"][bindings.MARK] = before["front"]["marker"]
        del first["spec"]["externalIPs"], first["spec"]["externalTrafficPolicy"]
        self.assertEqual(bindings.fingerprint(before), bindings.fingerprint(self.inspect()))
        first["metadata"]["uid"] = "another"
        with self.assertRaisesRegex(ValueError, "no longer matches"):
            self.inspect()

    def test_unknown_shared_or_incomplete_address_fails_closed(self):
        self.services[0]["spec"]["externalIPs"].append("192.0.2.3")
        with self.assertRaisesRegex(ValueError, "shared"):
            self.inspect()
        self.services.pop(0)
        with self.assertRaisesRegex(ValueError, "missing public"):
            self.inspect()



    def test_binding_authority_has_a_short_lifetime_and_matches_the_machine(self):
        self.row.update(bootID="boot", roles=dict(dns=False), workloads="pods", mounts="volumes")
        inspection = dict(runtime=dict(workloads="pods",mounts="volumes"), activity=dict(ssh=0,quic=0),
                          flows=dict(ssh=0))
        grant = dict(action="isolate", head="a"*40, machine="machine", boot="boot", observed=1000,
                     selection_gone=800, dns_expires=900, discovery=dict(expires=910),
                     stopped=dict(body="proof",announcement=""),coverage=dict(peer=dict(body="proof")),
                     bindings=bindings.fingerprint(self.inspect()),inspection=dict(result=inspection))
        bindings.authorize(grant, "a"*40, self.row, self.inspect(), 1002)
        for change in (dict(boot="other"),dict(head="b"*40),dict(bindings="other"),dict(dns_expires=1001),
                       dict(observed=700),dict(discovery=dict(expires=1100))):
            with self.subTest(change), self.assertRaises(ValueError):
                bindings.authorize(dict(grant,**change), "a"*40, self.row, self.inspect(), 1002)
        inspection["activity"]["ssh"] = 1
        with self.assertRaisesRegex(ValueError, "protected"):
            bindings.authorize(grant, "a"*40, self.row, self.inspect(), 1002)

    def test_ssh_retirement_only_after_exact_peer_selection(self):
        from scripts import reconcile_managed_ssh_runtime as ssh
        peer = dict(node="peer",group=self.row["group"])
        address = "192.0.2.2"
        edges = [dict(edge_id="peer", edge_group_id="region", public_address=address)]
        cfg = dict(generation=2, runtime=dict(required_edges=edges))

        def check():
            meta = dict(annotations={ssh.DIGEST:ssh.digest(cfg), ssh.GENERATION:"2"})
            obj = dict(metadata=meta, data={"runtime.json":json.dumps(cfg["runtime"]),
                                            "declaration.json":json.dumps(cfg)})
            bindings.check_ssh_retirement(self.row, peer, address, cfg, obj)

        check()
        edges.append(dict(edge_id="a"))
        with self.assertRaisesRegex(ValueError, "still depends"):
            check()
        edges.pop()
        edges[0]["public_address"] = self.ip
        with self.assertRaisesRegex(ValueError, "alternate"):
            check()

    def exchange(self, *, attach=False, lose=None, fail_preview=False, replace=False):
        attempts = []
        self.attempts = attempts

        def patch_service(*args):
            self.assertEqual(args[:2], ("patch", "service"))
            preview = "--dry-run=server" in args
            attempts.append((args[2], preview))
            if preview and fail_preview and len(attempts) == len(self.services):
                raise ValueError("admission declined")
            original, = [s for s in self.services if s["metadata"]["name"] == args[2]]
            item = copy.deepcopy(original)
            change = json.loads(args[args.index("-p")+1])
            for key in ("resourceVersion", "uid"):
                self.assertEqual(change["metadata"][key], original["metadata"][key])
            meta = item["metadata"]
            meta["resourceVersion"] = str(int(meta["resourceVersion"])+1)
            for body, changes in ((item["spec"], change["spec"]),
                                  (meta["annotations"], change["metadata"]["annotations"])):
                for name, value in changes.items():
                    if value is None:
                        del body[name]
                    else:
                        body[name] = value
            if not preview:
                original.update(item)
                if len(attempts) == len(self.services)+(lose or 0):
                    if replace:
                        meta["uid"] = "new"
                    raise TimeoutError()
            return item

        with patch.object(bindings, "kubectl", side_effect=patch_service):
            return bindings.transfer(lambda *_: self.services, self.row, self.ip, "ns", self.inspect(), attach=attach)

    def test_dry_run_every_service_first_and_round_trip_only_owned_fields(self):
        before = bindings.fingerprint(self.inspect())
        after = self.exchange()
        self.assertEqual([attempt[1] for attempt in self.attempts], [True]*4+[False]*4)
        self.assertFalse(any(v["attached"] for v in after.values()))
        self.assertEqual(before, bindings.fingerprint(after))
        original = self.exchange(attach=True)
        self.assertTrue(all(v["attached"] for v in original.values()))
        self.assertEqual(before, bindings.fingerprint(original))
        with self.assertRaisesRegex(ValueError, "admission"):
            self.exchange(fail_preview=True)
        self.assertTrue(all(preview for _, preview in self.attempts))

    def test_response_lost_after_mutation_compensates_without_replaying(self):
        with self.assertRaisesRegex(RuntimeError, "predecessor restored"):
            self.exchange(lose=2)
        writes = [name for name, preview in self.attempts if not preview]
        self.assertEqual(writes, [bindings.SSH, bindings.PROBE, bindings.PROBE, bindings.SSH])
        self.assertTrue(all(v["attached"] for v in self.inspect().values()))

    def test_lost_response_and_different_uid_do_not_touch_replacement(self):
        with self.assertRaisesRegex(ValueError, "no longer matches"):
            self.exchange(lose=2, replace=True)
        self.assertEqual(sum(not preview for _, preview in self.attempts), 2)


class Handoff(unittest.TestCase):
    def test_preflight_is_read_only_and_exact_before_withdrawal(self):
        from scripts.edge_fleet_host import transition
        from scripts.edge_host_enrollment import digest
        from scripts.edge_gateway_pair import canonical
        row = dict(node="edge-a", nodeUID="uid", bootID="original", machine="machine", group="us",
                   state="candidate", dependencies=[], roles=dict(edge=True, dns=False), clusterRoles=[])
        old = dict(machine=row["machine"], nodeUID=row["nodeUID"], bootHash=digest(row["bootID"].encode()))
        alt = dict(machine="alternate", nodeUID="peer", bootHash=digest(b"boot"))
        peer = dict(row, **{k:alt[k] for k in ("machine", "nodeUID")}, node="edge-b", bootID="boot")
        pair = dict(sender="edge-a", receiver="edge-b", group="us")
        binding = dict(action="bind-peer", pair=pair, members=dict(sender=old,receiver=alt))
        release = dict(old, run=41, attempt=1, role="edge", generation=2, engine="worker", manager="e"*64,
                       archive="a"*64, revision="a"*40, manifest="c"*64, listen="192.0.2.30",
                       core_ip="192.0.2.31", gateway=digest(canonical(pair)))
        stage = dict(action="stage", head="e"*40, boot=row["bootID"], machine=row["machine"],
                     result=dict(staged=release["manifest"], predecessor="d"*64, configuration="c"*64))
        snap = dict(revision="a"*40, schema="fugue.edge-host-inventory/v1", nodes=[row,peer],
                    bindings={"front":dict(fingerprint="f"*64, attached=True)})
        report = dict(address="192.0.2.90", peer=dict(body="page"), dns=dict(plans={"node":dict(ttl=90)}),
                      authority=dict(ttl=60))
        facts = dict(staged=dict(configuration="c"*64), observed=dict(digest="d"*64), ssh={}, runtime={}, agent={},
                     management="m")
        manifest = dict(arch="amd64", files={"bin/fugue-edge-host":release["manager"]})

        def doc(action, generation):
            return dict(schema="fugue.edge-host-fleet/v1", generation=generation, transition=dict(release,action=action))

        def api(verb, path):
            raise AssertionError("unexpected control write " + path)

        previous = doc("stage", 3)
        preflight = doc("preflight", 4)
        with patch.object(handoff,"published_receipt",return_value=(stage["head"],stage)) as prior, \
             patch.object(handoff,"read",side_effect=lambda f: binding if f==handoff.PAIRING else {}), \
             patch.object(handoff,"registered_updater",return_value=dict(id="agent",capabilities=["operate-edge-host"])), \
             patch.object(handoff,"qualified",return_value=(manifest,Path("."))), \
             patch.object(handoff,"exit_receipt",return_value=dict(task="task",result=facts)), \
             patch.object(traffic,"coverage",return_value=report), \
             patch.object(traffic,"parity",return_value=dict(alternate=report["address"])), \
             patch.object(traffic,"probe",return_value=dict(body="page")), \
             patch.object(traffic,"endpoint", return_value={}), \
             patch.object(traffic,"original_control",return_value=dict(edge_id="edge-a")), \
             patch.object(traffic,"withdraw") as drain:
            result = handoff.handoff(api,preflight,previous,snap,"repo","base",snap["revision"],b"")
            self.assertEqual(result["ttl"],90)
            self.assertEqual(result["bindings"],bindings.fingerprint(snap["bindings"]))
            self.assertEqual(transition(preflight)["action"], "preflight")
            drain.assert_not_called()
            prior.return_value = (result["head"], result)
            snap["bindings"]["front"]["fingerprint"] = "a"*64
            with self.assertRaisesRegex(ValueError, "changed maintenance inputs"):
                handoff.handoff(api,doc("withdraw",5),preflight,snap,"repo","base",snap["revision"],b"")
            drain.assert_not_called()
