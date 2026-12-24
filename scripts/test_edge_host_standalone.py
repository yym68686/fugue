"""The external coordinator cannot infer a handoff from a deployment or a stale Node."""
import copy
import time
import unittest
from unittest.mock import patch

from scripts import edge_host_standalone as host, edge_host_handoff as handoff
from scripts.edge_host_enrollment import digest
from scripts.edge_gateway_pair import canonical

TEST_ENVIRONMENT = "unit"


class Withdrawal(unittest.TestCase):
    def setUp(self):
        self.at = 1900000000
        self.coverage = dict(ssh=dict(count=3, digest="a"*64), address="192.0.2.8")
        self.prior = dict(selection_gone=self.at-180, dns_expires=self.at-120,
                          discovery=dict(expires=self.at-170), coverage=self.coverage)
        self.status = dict(state="unassigned", digest="1"*64,
                           live=dict(current=dict(engine="off",generation=0), invocation="", started=0,
                                     machine="host-a", role="edge", boot="cold"))
        self.sample = dict(result=dict(at=self.at, blocked="", observed=self.status, management="b"*64,
                                       runtime=dict(mounts="c"*64, workloads="d"*64),
                                       agent=dict(identity="e"*64), staged=dict(configuration="f"*64),
                                       ssh=dict(routes=3,copies=2,digest="a"*64),
                                       activity=dict(ssh=0,quic=0,tcp=0,requests=0),
                                       flows=dict(tcp=0,ssh=0,quic_mappings=3)))
        self.proof = handoff.exit_proof(self.prior,self.sample,self.coverage,self.at)
        self.anchor = dict(exit=self.proof, fence=dict(task="exit"), coverage=self.coverage)
        self.isolated = dict(result=dict(state="isolated",cold={},observed=self.status,
                                        report=self.proof["report"]))

    def test_exit_rechecks_every_live_flow_and_expiry(self):
        self.assertEqual(self.proof["report"], digest(canonical(self.sample)))
        for group, fields in (("activity", ("ssh","tcp","quic","requests")), ("flows", ("ssh","tcp"))):
            for key in fields:
                with self.subTest(group, field=key), self.assertRaises(ValueError):
                    changed = copy.deepcopy(self.sample)
                    changed["result"][group][key] = 1
                    handoff.exit_proof(self.prior,changed,self.coverage,self.at)
        with self.assertRaises(ValueError):
            handoff.exit_proof(self.prior,self.sample,self.coverage,self.at+120)
        with self.assertRaises(ValueError):
            handoff.exit_proof(dict(self.prior,dns_expires=self.at+1),self.sample,self.coverage,self.at)

    def test_cold_worker_and_drained_listener_use_different_observations(self):
        def report():
            return host.withdrawn(self.status,self.isolated,self.anchor,self.coverage,self.at)
        self.assertEqual(report()["inventory"],digest(canonical(self.isolated)))
        self.status["live"].update(current=dict(engine="worker", generation=1),invocation="id",started=1)
        self.isolated["result"].pop("cold")
        active = dict(invocation="id",draining=True,tcp=0,quic=0,requests=0)
        self.isolated["result"]["activity"]=active
        self.assertEqual(report()["current_connections"],0)
        for drift in (dict(tcp=1),dict(quic=1),dict(requests=1),dict(tcp=False),dict(invocation="other"),
                      dict(draining=False)):
            self.isolated["result"]["activity"]=dict(active,**drift)
            with self.subTest(drift), self.assertRaises(ValueError):
                report()

    def test_later_maintenance_must_not_reuse_cluster_exit_times(self):
        public = dict(at=self.at, announcement="")
        prior = dict(ttl=180, discovery=dict(expires=self.at + 60))
        leases = host.observed_leases(prior, public)
        receipt = dict(action="verify-host", leases=leases)
        def report(now):
            return host.withdrawn(self.status, self.isolated, self.anchor, self.coverage, now,
                                  leases=host.previous_leases(receipt))
        with self.assertRaisesRegex(ValueError, "discovery leases"):
            report(self.at + 180)
        proof = report(self.at + 181)
        self.assertEqual(host.traffic.moment(proof["selection_gone"]), self.at)
        self.assertEqual(host.traffic.moment(proof["dns_expires"]), self.at + 181)
        switched = dict(action="switch-engine", withdrawal=proof)
        self.assertEqual(host.previous_leases(switched), leases)
        with self.assertRaisesRegex(ValueError, "withdrawn predecessor"):
            host.previous_leases(dict(action="resume-host", withdrawal=proof))
        with self.assertRaises(ValueError):
            host.observed_leases(dict(ttl=1), dict(public, announcement=host.traffic.ANNOUNCEMENT))
        short = host.observed_leases(dict(ttl=1, discovery=dict(expires=self.at + 360)), public)
        self.assertEqual(short["advertisement_expires"], self.at + 360)
        with self.assertRaisesRegex(ValueError, "discovery leases"):
            host.require_expired(short, short["advertisement_expires"] - 1)
        recovery = host.observed_leases(None, public)
        self.assertGreater(recovery["dns_expires"] - self.at, host.traffic.MAX_DNS_TTL)

    def test_traffic_proof_cannot_be_borrowed_from_another_release(self):
        for delta in (dict(report="b"*64),dict(state="restart_unconfirmed"),dict(observed={})):
            with self.subTest(delta),self.assertRaises(ValueError):
                host.withdrawn(self.status,dict(result=dict(self.isolated["result"],**delta)),
                               self.anchor,self.coverage,self.at)


class DrainObservation(unittest.TestCase):
    def setUp(self):
        self.before = dict(digest="a"*64, state="committed",
                           live=dict(boot="new", machine="host", role="edge",
                                     current=dict(engine="haproxy"), invocation="listener"))
        self.original = dict(bootID="old", machine="host")
        self.anchor = dict(fence=dict(head="base", result=dict(report="exit", fence="guard")))
        self.window = host.HostWindow(None, "repo", "commit",
                                     dict(action="switch-engine", fence="guard"),
                                     dict(bootID="new"), "updater", None)
        self.window.until = time.time() + 240

    def observation(self, **activity):
        counts = dict(invocation="listener", draining=True, tcp=0, quic=0, requests=0)
        counts.update(activity)
        result = dict(observed=copy.deepcopy(self.before), previous_boot="old",
                      state="isolated", head="base", report="exit", fence="guard", activity=counts)
        return dict(result=result), dict(issued=0)

    def inspect(self):
        return self.window.inspect(self.original, self.anchor, self.before)

    @patch.object(host.time, "sleep")
    def test_busy_then_idle_uses_new_readback_without_repeating_staging(self, sleep):
        earlier = self.observation(tcp=1, quic=1, requests=1)
        later = self.observation()
        with patch.object(host, "task", side_effect=[earlier, later]) as submit:
            self.assertEqual(self.inspect(), (later[0], self.before))
        self.assertEqual([call.args[7] for call in submit.call_args_list], ["inspect-fence"]*2)
        self.assertEqual(self.window.receipts, [earlier[0], later[0]])
        sleep.assert_called_once()

    @patch.object(host.time, "sleep")
    def test_no_wait_for_verification_or_immediate_idle(self, sleep):
        for action, count in (("switch-engine", 0), ("verify-host", 1)):
            self.window.intent["action"] = action
            first = self.observation(quic=count)
            with patch.object(host, "task", return_value=first) as submit:
                self.assertEqual(self.inspect(), (first[0], self.before))
                submit.assert_called_once()
        sleep.assert_not_called()

    @patch.object(host.time, "sleep")
    def test_only_verified_busy_status_allows_another_observation(self, sleep):
        for invalid in (dict(invocation="changed"), dict(draining=False),
                        dict(quic=False), dict(requests=-1)):
            with self.subTest(invalid), patch.object(host, "task", return_value=self.observation(**invalid)) as submit:
                with self.assertRaises(ValueError):
                    self.inspect()
                submit.assert_called_once()
        self.window.until = time.time() + host.HANDOFF_RESERVE
        with patch.object(host, "task", return_value=self.observation(tcp=1)) as submit:
            with self.assertRaises(ValueError):
                self.inspect()
            submit.assert_called_once()
        sleep.assert_not_called()

    @patch.object(host.time, "sleep")
    def test_busy_listener_cannot_timeout_into_activation(self, sleep):
        with patch.object(host, "task", return_value=self.observation(requests=1)) as submit:
            with self.assertRaisesRegex(ValueError, "has not drained .*tcp=0 quic=0 requests=1"):
                self.inspect()
            self.assertEqual(submit.call_count, 3)
        self.assertEqual(sleep.call_count, 2)

    @patch.object(host.time, "sleep")
    def test_lost_observation_does_not_restart_an_operation(self, sleep):
        with patch.object(host, "task", side_effect=TimeoutError) as submit:
            with self.assertRaises(TimeoutError):
                self.inspect()
            submit.assert_called_once()
        sleep.assert_not_called()

    @patch.object(host.time, "sleep")
    def test_changed_predecessor_invalidates_zero_counts(self, sleep):
        changed = self.observation()
        changed[0]["result"]["observed"]["digest"] = "b"*64
        with patch.object(host, "task", side_effect=[self.observation(quic=1), changed]):
            with self.assertRaisesRegex(ValueError, "host changed"):
                self.inspect()
        sleep.assert_called_once()


class ListenerHandoff(unittest.TestCase):
    def setUp(self):
        self.target = dict(configuration="a"*64, revision="b"*40, engine="worker",
                           generation=1, manifest="c"*64)
        self.intent = dict(machine="host", role="edge", action="start-worker",
                           listen="192.0.2.4", manager="d"*64, **self.target)
        row = dict(machine="host",node="edge",bootID="boot")
        self.window = host.HostWindow(None,"repo","0"*40,self.intent,row,"updater",None)
        self.window.until = int(time.time())+200
        original = dict(current=dict(engine="off"),machine="host",boot="boot",role="edge")
        self.before = dict(digest="e"*64, live=original, state="unassigned")
        self.status = self.before
        self.actions = []
        self.after = dict(digest="f"*64, transaction="1"*64, state="awaiting_external_proof",
                          live=dict(original,current=self.target,started=1,invocation="2"*32,sockets="3"*64))

    def task(self, *args, **kwargs):
        action = args[-1]
        self.actions.append(action)
        command = kwargs.get("command")
        if action == "observe":
            result = self.status
        elif action == "plan":
            self.assertEqual(command["release"]["predecessor"],self.status["digest"])
            self.assertEqual(command["release"]["withdrawal"],digest(host.ordered(command["withdrawal"])))
            result = dict(before=self.status["live"],after=self.target,transaction=self.after["transaction"])
        elif action == "apply":
            self.status = self.after
            if self.interrupted:
                raise TimeoutError()
            result = dict(transaction=self.status["transaction"])
        elif action == "resolve":
            self.assertEqual(command["evidence"]["observation"],self.status["digest"])
            self.status = dict(self.status,state="committed")
            result = dict(transaction=self.status["transaction"],observed=self.status)
        else:
            self.fail("unexpected command "+action)
        return dict(action=action,result=result), {}

    def test_timeout_after_select_only_reads_back_and_never_replays(self):
        self.interrupted = True
        with patch.object(host,"task",self.task),patch.object(host,"release",return_value=dict(self.target,
                         role="edge",machine="host",predecessor=self.before["digest"],withdrawal=digest(b"{}"))):
            with self.assertRaises(TimeoutError):
                self.window.activate(self.before,self.target,{})
        self.assertEqual(self.actions, ["observe","plan","apply","observe"])
        self.assertEqual(self.window.receipts[-1]["result"],self.after)

    def test_confirmation_requires_external_response_for_the_running_invocation(self):
        self.interrupted = False
        with patch.object(host,"task",self.task),patch("scripts.edge_host_operations.sign_bytes",return_value=""), \
                patch.object(host.traffic,"probe") as probe:
            after = self.window.activate(self.before,self.target,{})
            coverage = dict(peer=dict(body="expected"))
            probe.return_value = dict(body="wrong")
            with self.assertRaisesRegex(ValueError,"origin"):
                host.confirm_public(self.window,{},after,coverage)
            self.assertNotIn("resolve",self.actions)
            probe.return_value = dict(body="expected")
            final, _ = host.confirm_public(self.window,{},after,coverage)
            self.assertEqual(final["state"],"committed")
            self.assertEqual(self.actions,["observe","plan","apply","observe","observe","resolve","observe"])
            self.assertEqual(probe.call_args.kwargs["owner"],after)

    def test_maintenance_after_admission_binds_generation_and_checks_public_owner(self):
        live = dict(self.after, state="committed")
        admitted = dict(self.intent, action="resume-host", detachment="6"*40, fence="5"*64)
        requested = dict(admitted, action="withdraw-host")
        commit = "a"*40
        prior = dict(head=commit, machine="host", action="resume-host", selected=live,
                     admission=dict(announcement=host.traffic.ANNOUNCEMENT), public=dict(digest="ok"))
        with patch.object(host, "transition", return_value=admitted), \
                patch.object(host, "published_receipt", return_value=(commit, prior)):
            host.check_previous(requested, {}, live, {}, "repo", "base")
            for change in (dict(generation=2), dict(engine="haproxy"), dict(action="switch-engine")):
                with self.subTest(change), self.assertRaises(ValueError):
                    host.check_previous(dict(requested, **change), {}, live, {}, "repo", "base")
            with self.assertRaises(ValueError):
                host.check_previous(requested, {}, dict(live, digest="0"*64), {}, "repo", "base")
            prior["admission"]["announcement"] = ""
            with self.assertRaises(ValueError):
                host.check_previous(requested, {}, live, {}, "repo", "base")

        self.window.intent = requested
        anchor = dict(inspection=dict(result=dict(ssh={})), coverage=dict(address="192.0.2.5"), original={})
        proof = dict(body="ok")
        coverage = dict(address="192.0.2.5", dns=dict(plans={"a": dict(ttl=120)}),
                        authority=dict(ttl=60), peer=proof)
        with patch.object(host.traffic, "endpoint", return_value={}), \
                patch.object(host.traffic, "original_control", return_value=anchor["original"]), \
                patch.object(host, "confirmation_task", return_value="confirmed"), \
                patch.object(host.traffic, "coverage", return_value=coverage) as observe, \
                patch.object(host.traffic, "parity", return_value=dict(alternate="192.0.2.5", maintenance=False)) as parity, \
                patch.object(host.traffic, "probe", return_value=proof) as probe, \
                patch.object(host.traffic, "withdraw", return_value=dict(stopped=proof)) as stop, \
                patch.object(host, "gh") as main:
            def run():
                return host.admitted_host(self.window, {}, {}, {}, anchor, {}, live)
            main.return_value = dict(object=dict(sha="b"*40))
            with self.assertRaisesRegex(ValueError, "superseded"):
                run()
            main.return_value = dict(object=dict(sha=self.window.head))
            probe.return_value = dict(body="different")
            with self.assertRaisesRegex(ValueError, "different origin"):
                run()
            stop.assert_not_called()
            probe.return_value = proof
            self.window.intent = dict(requested, action="verify-host")
            restored = run()
            self.assertEqual(restored["admission"], proof)
            self.assertTrue(probe.call_args.kwargs["announce"])
            stop.assert_not_called()
            self.window.intent = requested
            result = run()
            self.assertEqual(result["ttl"], 120)
            self.assertTrue(observe.call_args.kwargs["detached"])
            self.assertFalse(observe.call_args.kwargs["absent"])
            self.assertEqual(probe.call_args.kwargs["owner"], live)
            stop.assert_called_once()
            self.assertEqual(stop.call_args.kwargs["owner"], live)
            self.assertEqual(result["selected"], live)
            parity.return_value["maintenance"] = True
            self.window.intent = dict(requested, action="verify-host")
            held = run()
            self.assertTrue(observe.call_args.kwargs["absent"])
            self.assertFalse(observe.call_args.kwargs["drained"])
            self.assertEqual(held["ttl"], host.traffic.MAX_DNS_TTL)
            stop.assert_called_once()

    def test_resumption_needs_exact_receipt_and_generation(self):
        self.status = dict(self.after, state="committed")
        predecessor = dict(self.intent, detachment="6"*40, fence="5"*64)
        requested = dict(predecessor, action="resume-host")
        commit = "a"*40
        receipt = dict(head=commit, machine="host", action="start-worker", selected=self.status,
                       public=dict(digest="ok"))
        with patch.object(host, "transition", return_value=predecessor), \
                patch.object(host, "published_receipt", return_value=(commit, receipt)):
            def check(directive=requested):
                host.check_previous(directive, {}, self.status, {}, "repo", "base")
            check()
            for change in (dict(generation=2), dict(fence="7"*64), dict(engine="haproxy")):
                with self.subTest(change), self.assertRaises(ValueError):
                    check(dict(requested, **change))
            receipt["selected"] = dict(self.status, transaction="1"*64, digest="9"*64)
            with self.assertRaises(ValueError):
                check()


class RuntimeUpdate(unittest.TestCase):
    def test_update_and_reversal_keep_the_installed_owner(self):
        old = dict(manager="a"*64, manifest="b"*64, archive="c"*64, role="edge",
                   machine="node", revision="d"*40, run=1, attempt=1, action="detach",
                   generation=3, gateway="e"*64, listen="192.0.2.1",
                   platform=dict(source="prior-worker", certificate="8"*64))
        start = dict(old, action="start-worker", fence="f"*64, detachment="1"*40)
        target = dict(start, action="switch-engine", revision="2"*40, archive="3"*64,
                      manifest="4"*64, run=2, generation=4,
                      platform=dict(old["platform"], source="selected"))
        manager = dict(arch="amd64", files={"bin/fugue-edge-host":old["manager"],
                                           "units/fugue-host-edge.service":"5"*64})
        updated = copy.deepcopy(manager)
        updated["files"]["bin/fugue-edge-host"] = "6"*64
        host.validate_release(old, start, manager, manager)
        host.validate_release(old, target, manager, updated)
        enrolled = dict(target, manager="6"*64)
        with patch("scripts.edge_host_checkpoint.host_setting", return_value='{"%s":"%s"}' % (target["fence"],enrolled["manager"])):
            host.validate_release(old, enrolled, manager, updated)
            with self.assertRaises(ValueError):
                host.validate_release(old, target, manager, updated)
            with self.assertRaises(ValueError):
                host.validate_release(old, dict(enrolled, fence="5"*64), manager, updated)
            self.assertEqual(host.enrolled_manager(old, manager), old["manager"])
        host.validate_release(old, dict(start, action="switch-engine", generation=5), manager, manager)
        for change in (dict(manager="6"*64),dict(action="start-worker"),dict(listen="192.0.2.2"),
                       dict(machine="different"),dict(gateway="7"*64),dict(platform=None),
                       dict(platform=dict(target["platform"],certificate="9"*64)),
                       dict(platform=dict(target["platform"],source="another-source"))):
            with self.subTest(change), self.assertRaises(ValueError):
                host.validate_release(old, dict(target, **change), manager, updated)
        with self.assertRaises(ValueError):
            host.validate_release(old, target, updated, updated)
        with self.assertRaises(ValueError):
            host.validate_release(old, target, manager, dict(updated, arch="arm64"))
        updated["files"]["units/fugue-host-edge.service"] = "8"*64
        with self.assertRaises(ValueError):
            host.validate_release(old, target, manager, updated)
