import struct
import unittest
from unittest.mock import MagicMock, patch

from scripts import platform_acme_dns_handoff as handoff
from scripts import platform_acme_dns_wire as wire


class WireTests(unittest.TestCase):
    def setUp(self):
        self.question = wire.question("fixture.test", "A", 17)[12:]
        self.response = (struct.pack("!6H", 17, 0x8400, 1, 1, 0, 0) + self.question +
                         b"\xc0\x0c" + struct.pack("!HHIH4B", 1, 1, 60, 4, 192, 0, 2, 5))

    def test_matches_question_and_canonical_record(self):
        self.assertEqual(wire.parse(self.response, "fixture.test", "A", 17),
                         (0, (("fixture.test", 1, "192.0.2.5"),), ()))
        for packet, name, kind, ident in (
            (self.response, "another.test", "A", 17),
            (self.response, "fixture.test", "AAAA", 17),
            (self.response, "fixture.test", "A", 18),
            (self.response[:2] + b"\x86\x00" + self.response[4:], "fixture.test", "A", 17),
            (self.response[:-1], "fixture.test", "A", 17),
            (self.response + b"\0", "fixture.test", "A", 17),
        ):
            with self.assertRaises(ValueError):
                wire.parse(packet, name, kind, ident)

    def test_exact_authoritative_servfail_is_distinct_from_empty_and_timeout(self):
        failure = struct.pack("!6H", 17, 0x8402, 1, 0, 0, 0) + self.question
        self.assertEqual(wire.parse(failure, "fixture.test", "A", 17), (2, (), ()))
        with self.assertRaises(ValueError):
            wire.parse(b"", "fixture.test", "A", 17)


class CutoverTests(unittest.TestCase):
    zone = "fixture.test"
    broken = ("broken.fixture.test", "A")
    safe = ("stable.fixture.test", "A")
    soa = ("fixture.test", "SOA")
    txt = ("_acme-challenge.fixture.test", "TXT")
    empty = (0, (), ())
    failed = (2, (), ())
    stable = (0, ((safe[0], 1, "192.0.2.5"),), ())
    stable_soa = (0, ((soa[0], 6, ("ns.fixture.test", "hostmaster.fixture.test", 1, 300, 60, 3600, 60)),), ())

    def samples(self):
        return {(tcp, *name): result for tcp in (False, True) for name, result in
                ((self.broken, self.failed), (self.safe, self.stable), (self.soa, self.stable_soa))}

    def test_only_explicitly_broken_query_may_remain_failed(self):
        samples = self.samples()
        handoff.baseline(samples, self.broken, zone=self.zone)
        for changed in ({(True, *self.broken): self.empty}, {(False, *self.safe): self.failed},
                        {(True, *self.soa): self.empty}):
            with self.assertRaises(ValueError):
                handoff.baseline(samples | changed, self.broken, zone=self.zone)
            with self.assertRaises(ValueError):
                handoff.compare(samples, samples | changed)

    def test_requires_exact_txt_in_both_transports_without_losing_existing_rr(self):
        token = "a" * 43
        record = (self.txt[0], 16, (token.encode().hex(),))
        existing = (self.txt[0], 16, ("77",))
        prior = {(tcp, *self.txt): (0, (existing,), ()) for tcp in (False, True)}
        new = {key: (0, (existing, record), ()) for key in prior}
        with patch.object(handoff, "measurements", return_value=new):
            handoff.signed_txt("192.0.2.5", 53, self.txt[0], prior, token)
        for answers in (new | {(True, *self.txt): prior[(True, *self.txt)]},
                        {key: (0, (record,), ()) for key in prior}):
            with patch.object(handoff, "measurements", return_value=answers), self.assertRaises(ValueError):
                handoff.signed_txt("192.0.2.5", 53, self.txt[0], prior, token)

    def test_old_tcp_flow_is_reused_and_failed_postwrite_rolls_back(self):
        config = {"zone": self.zone, "namespace": "fixture"}
        listener = {"address": "192.0.2.5"}
        source = {"pod_uid": "old", "image": "predecessor", "revision": "previous"}
        item = {"node_uid": "node", "port": 53}
        assignment = {k: "same" for k in ("artifact_kind", "scope_key", "artifact_id", "content_hash",
                                          "expected_generation", "generation_sequence", "release_set_id")}
        bound = {"release_id": "r", "parent_hash": "d", "fence": 1, "assignment": assignment, "plan_digest": "p"}
        candidate = {**bound, "release_id": "different-channel-release", "fence": 2, "pod_uid": "new", "pod_ip": "10.0.0.5"}
        with self.assertRaises(ValueError):
            handoff.equivalent_content(bound, {**candidate, "assignment": {**assignment, "content_hash": "different"}})
        stream = MagicMock()
        for break_flow in [False, True]:
            with (
                patch.object(handoff, "get_service", return_value={}),
                patch.object(handoff, "selection", side_effect=["old", "new"]),
                patch.object(handoff, "verify_old", return_value=bound),
                patch.object(handoff, "measurements", return_value=self.samples()),
                patch.object(handoff, "signed_txt"),
                patch.object(handoff, "patch_operation", return_value=(("patch",), "patch", None, None, None)),
                patch.object(handoff.publisher, "reader", return_value=candidate),
                patch.object(handoff.transport, "kubectl") as write,
                patch.object(handoff.transport, "restore_staged_listener") as restore,
                patch.object(wire, "open_socket", return_value=stream),
                patch.object(wire, "exchange", side_effect=[self.stable_soa, OSError("closed") if break_flow else self.stable_soa]) as exchange,
            ):
                report = {}
                args = (config, {}, listener, source, item, candidate, "verifier", lambda: None, (),
                        self.samples(), {}, self.txt[0], "token", report, lambda: None)
                if break_flow:
                    with self.assertRaisesRegex(RuntimeError, "existing DNS TCP flow closed"):
                        handoff.switch_one(*args)
                    restore.assert_called_once()
                    self.assertEqual(report["phase"], "compensated_and_wire_verified")
                else:
                    handoff.switch_one(*args)
                    restore.assert_not_called()
                    self.assertTrue(report["existing_tcp_preserved"])
                write.assert_called_once()
                self.assertEqual([call.args[0] for call in exchange.call_args_list], [stream, stream])


if __name__ == "__main__":
    unittest.main()
