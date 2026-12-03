from copy import deepcopy
from unittest import TestCase, mock

from scripts import observe_passive_asn_enrollment_prerequisites as gate


def declaration():
    def uid(n):
        return "00000000-0000-0000-0000-" + str(n).zfill(12)

    def image(ch):
        return "ghcr.io/yym68686/fugue-observation-worker@sha256:" + ch * 64

    return {"schema": gate.SOURCE, "clusterUID": uid(1), "namespaceUID": uid(2),
            "worker": {"revision": "a" * 40, "image": image("a"), "workloadUID": uid(3), "accountUID": uid(4)},
            "rollback": {"revision": "b" * 40, "image": image("b")}}


class EnrollmentGate(TestCase):
    def test_refuses_nonpinned_or_overbroad_configuration(self):
        for mutate in (
            lambda d: d.update(clusterUID=d["namespaceUID"]),
            lambda d: d["worker"].update(accountUID=""),
            lambda d: d["worker"].update(image=d["worker"]["image"].replace("yym68686", "another")),
            lambda d: d["rollback"].update(revision=d["worker"]["revision"]),
            lambda d: d["rollback"].update(image=d["worker"]["image"]),
            lambda d: d["worker"].update(role="front"),
        ):
            with self.subTest(mutate=mutate):
                value = declaration()
                mutate(value)
                with self.assertRaises(gate.ProvisionError):
                    gate.load_declaration(value)

    def test_refuses_token_projection_and_shadow_config(self):
        good = {"spec": {"serviceAccountName": gate.WORKER, "automountServiceAccountToken": False,
                         "containers": [{"name": "observation-worker"}]}}
        gate.verify_standby_template(good, {})
        for mutate in (
            lambda s: s.update(serviceAccountName="default"),
            lambda s: s.update(automountServiceAccountToken=True),
            lambda s: s.update(hostNetwork=True),
            lambda s: s.update(volumes=[{"projected": {"sources": [{"serviceAccountToken": {}}]}}]),
            lambda s: s["containers"][0].update(env=[{"name": "FUGUE_OBSERVATION_PASSIVE_ASN_SHADOW_CREDENTIAL_DIR"}]),
            lambda s: s["containers"][0].update(envFrom=[{"configMapRef": {"name": "fixture"}}]),
        ):
            with self.subTest(mutate=mutate):
                altered = deepcopy(good)
                mutate(altered["spec"])
                with self.assertRaises(gate.ProvisionError):
                    gate.verify_standby_template(altered, {})

    @mock.patch.object(gate, "checked_rollback")
    @mock.patch.object(gate, "verify_workload")
    def test_refuses_unproven_running_image_and_rollback(self, live, checked):
        release = declaration()
        worker, rollback = release["worker"], release["rollback"]
        live.return_value = (worker["workloadUID"], 42, [("worker-pod", "worker-pod-uid")])
        checked.return_value = (rollback["revision"], rollback["image"])
        account = {"metadata": {"namespace": gate.NAMESPACE, "uid": worker["accountUID"]},
                   "automountServiceAccountToken": False}
        pod = {"metadata": {"uid": "worker-pod-uid"}, "spec": {"serviceAccountName": gate.WORKER,
               "automountServiceAccountToken": False, "containers": [{"name": "observation-worker"}]},
               "status": {"containerStatuses": [{"name": "observation-worker", "ready": True,
                          "imageID": worker["image"], "containerID": "containerd://fixture", "state": {"running": {}}}]}}
        provision = mock.Mock()
        provision.get.side_effect = lambda kind, _: {"serviceaccount": account, "pod": pod}[kind]
        self.assertEqual(gate.observe_workload(provision, release), {"generation": 42, "pod": "worker-pod", "podUID": "worker-pod-uid"})
        pod["status"]["containerStatuses"][0]["imageID"] = rollback["image"]
        with self.assertRaisesRegex(gate.ProvisionError, "exact enrolled image"):
            gate.observe_workload(provision, release)
        pod["status"]["containerStatuses"][0]["imageID"] = "docker-pullable://" + worker["image"]
        checked.return_value = (worker["revision"], worker["image"])
        with self.assertRaisesRegex(gate.ProvisionError, "rollback floor"):
            gate.observe_workload(provision, release)

    def test_database_proof_is_read_only_and_requires_owner_and_grant_checks(self):
        provision = mock.Mock()
        provision.config = {"role": "fugue_observation_test"}
        provision.identity_sql.return_value = "SELECT 1;"
        provision.sql.return_value = "1\n1"
        gate.observe_custody(provision, ("test-primary", "test-uid"))
        sql = provision.sql.call_args.args[1]
        self.assertIn("REPEATABLE READ READ ONLY", sql)
        self.assertIn("owner_v1() = 'api'", sql)
        self.assertEqual(sql.count("NOT has_function_privilege"), 5)
        provision.sql.return_value = "1"
        with self.assertRaises(gate.ProvisionError):
            gate.observe_custody(provision, ("test-primary", "test-uid"))
