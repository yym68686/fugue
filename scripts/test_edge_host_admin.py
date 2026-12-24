import base64
import copy
import subprocess
import shutil
import unittest
from unittest.mock import Mock, patch

from scripts import edge_host_admin as admin, edge_host_rebind as host, edge_host_enrollment as e
from scripts.edge_gateway_pair import canonical


TEST_ENVIRONMENT = "unit"


class DetachedAdministration(unittest.TestCase):
    def setUp(self):
        self.row = dict(node="sender", group="group")
        self.ident = dict(head="a"*40, updater="agent", boot="boot", node="sender", invocation="c"*32)
        self.intent = dict(listen="192.0.2.10", machine="server", fence="a"*64, manager="f"*64)
        self.pin = dict(artifact_id="source", release_id="policy", fencing_token=8, content_hash="sha256:"+"0"*64)
        self.doc = dict(schema="fugue.edge-host-admin/v1", action="exclude-dns", generation=3,
                        observation="c"*64, machine="server", fence=self.intent["fence"], producer=self.pin)
        self.state = dict(hold="none", invocation=self.ident["invocation"], verified=True, gray_pending=False,
                          edge_id="sender", group="group", address=self.intent["listen"], producer=self.pin,
                          verification_evidence_hash="sha256:"+"7"*64, full=dict(self.pin, fencing_token=40))

    def test_no_implicit_target_or_user_policy(self):
        admin.validate(self.doc, self.intent, self.doc["observation"])
        for change in (dict(machine="elsewhere"), dict(fence="f"*64), dict(observation="b"*64),
                       dict(policy={"override": True}), dict(action="modify")):
            with self.subTest(change=change), self.assertRaises(ValueError):
                admin.validate(dict(self.doc, **change), self.intent, self.doc["observation"])

    @patch.object(admin.traffic.time, "sleep")
    @patch.object(admin, "current")
    @patch.object(e, "sign", side_effect=lambda obj, _: obj)
    def test_one_write_and_observe_selected_full(self, sign, current, sleep):
        api = Mock()
        next_pin = dict(self.pin, fencing_token=9)
        write = dict(producer=next_pin, head=self.ident["head"], action="exclude", preview_digest="sha256:"+"7"*64)
        after = dict(self.state, producer=next_pin, hold="maintenance", full=dict(self.pin, fencing_token=41))
        node = dict(id="sender", edge_group_id="group", public_ipv4=self.intent["listen"], draining=False,
                    observation=dict(dns_admission_intent=dict(state="suspended", reason="maintenance",
                                                              serving_evidence="excluded_from_verified_full")))
        api.side_effect = [dict(self.state, gray_pending=True), self.state, write,
                           dict(after, verified=False), after, {"node": node}]
        receipt = admin.publish(api, self.doc, self.row, self.intent, self.ident, "repo", None, "peer")
        command, = [args for args in api.call_args_list if args.args[0] == "POST"]
        self.assertEqual(command.args[1], "/v1/admin/edge/nodes/sender/dns-maintenance")
        self.assertEqual(command.args[2]["precondition"]["serving_full"], self.state["full"])
        self.assertEqual(command.args[2]["receiver"], "peer")
        self.assertEqual(receipt["serving"], after)
        current.assert_called_once_with("repo", self.ident["head"])

    @patch.object(admin.traffic.time, "sleep")
    @patch.object(admin, "current")
    @patch.object(e, "sign", return_value={})
    def test_no_retry_after_unknown_activation_or_changed_predecessor(self, sign, current, sleep):
        for state, error in ((self.state, TimeoutError), (dict(self.state, invocation="other"), ValueError),
                             (dict(self.state, hold="protected"), ValueError)):
            api = Mock(side_effect=[state, TimeoutError()])
            with self.assertRaises(error):
                admin.publish(api, self.doc, self.row, self.intent, self.ident, "repo", None, "peer")
            self.assertEqual(api.call_count, 2 if error == TimeoutError else 1)

    def test_distinct_trust_anchors_and_release_binding(self):
        def pair():
            secret = e.invoke("openssl", "genpkey", "-algorithm", "ED25519")
            return secret, e.invoke("openssl", "pkey", "-pubout", "-outform", "DER", data=secret)
        private, issuer = pair()
        signing, publisher = pair()
        rev = "d"*40
        archive = "edge-host-linux-amd64.tar.gz"
        assets = {archive: dict(digest="sha256:"+"7"*64), "manifest.json":dict(digest="sha256:"+"8"*64)}
        proof = dict(schema="fugue.edge-host-publication/v1", revision=rev, assets=assets)
        raw = canonical(proof)
        publication = dict(statement=base64.b64encode(raw).decode(),
                           signature=e.sign_bytes(e.native.DOMAIN+raw, signing))
        doc = dict(action="rebind-host", publication="sha256:"+host.sha(canonical(publication)),
                   manifest="8"*64, archive="7"*64, revision=rev)
        record = dict(self.ident, schema="fugue.edge-host-rebind/v1", issuer=host.sha(issuer), declaration=doc)
        envelope = dict(record=record, signature=e.sign_bytes(host.DOMAIN+canonical(record), private),
                        publication=publication)
        # The Linux receiver uses a fixed root PATH. On macOS the system
        # openssl is LibreSSL. Exercise real Ed25519 with the test toolchain.
        def openssl(*args):
            return subprocess.run([shutil.which(args[0]), *args[1:]], check=True, capture_output=True, timeout=10).stdout

        with patch.object(host.platform, "machine", return_value="x86_64"), patch.object(host, "run", openssl):
            self.assertEqual(host.check(envelope, record["head"], issuer, publisher), (record, archive))
            for other in ("head", "signature", "publication", "issuer", "publisher"):
                changed = copy.deepcopy(envelope)
                if other == "signature":
                    changed["record"]["boot"] = "other"
                if other == "publication":
                    changed["publication"]["signature"] = "1"*128
                with self.subTest(change=other), self.assertRaises((ValueError, subprocess.CalledProcessError)):
                    host.check(changed, "c"*40 if other=="head" else record["head"],
                               publisher if other=="issuer" else issuer, issuer if other=="publisher" else publisher)
