import copy
import json
import unittest
from unittest.mock import patch

from scripts import reconcile_origin_vip_enrollment as enrollment


def declaration():
    return {"schema": "fugue.origin-vip-enrollment/v1", "clusterUID": "00000000-0000-4000-8000-000000000001",
            "target": {"tenant": "tenant", "app": "app", "namespace": "fixture", "managedApp": "sample",
                       "uid": "00000000-0000-4000-8000-000000000002"}, "previousTargets": ["peer/app"]}


class EnrollmentTest(unittest.TestCase):
    def test_reject_implicit_or_duplicate_enrollment(self):
        for key, value in [("app", "*"), ("tenant", ""), ("app", "a/b"), ("uid", "current")]:
            obj = declaration()
            obj["target"][key] = value
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                enrollment.validate(obj)
        obj = declaration()
        obj["previousTargets"] += ["tenant/app"]
        with self.assertRaises(ValueError):
            enrollment.validate(obj)

    def test_ordered_intermediate_states(self):
        _, old, new = enrollment.validate(declaration())
        self.assertEqual(enrollment.stages(old, new), [(old, old, old), (new, old, old), (new, new, old), (new, new, new)])
        states = enrollment.stages(old, new)
        for index, state in enumerate(states):
            self.assertEqual(enrollment.stage_index(states, state), index)
        with self.assertRaises(ValueError):
            enrollment.stage_index(states, (old, new, old))

    def test_cas_never_force_replaces_policy(self):
        obj = {"apiVersion": "admissionregistration.k8s.io/v1", "kind": "ValidatingAdmissionPolicy",
               "metadata": {"uid": "uid", "resourceVersion": "42", "name": "cohort", "annotations": {"keep": "yes"}}, "spec": {"old": True}}
        with patch.object(enrollment, "kube", return_value={}) as kube:
            enrollment.replace_spec(copy.deepcopy(obj), {"new": True})
        args, kwargs = kube.call_args
        self.assertEqual(args, ("replace", "--field-manager=" + enrollment.MANAGED, "-f", "-"))
        self.assertEqual(json.loads(kwargs["data"])["metadata"], obj["metadata"])
        self.assertEqual(json.loads(kwargs["data"])["spec"], {"new": True})

    def test_probe_rejects_cross_tenant_label(self):
        target, _, wanted = enrollment.validate(declaration())
        with patch.object(enrollment, "creation_probe", side_effect=[("uid", "uid"), (None, "uid"), (None, "uid"), ("uid", "uid")]):
            with self.assertRaisesRegex(ValueError, "unenrolled application"):
                enrollment.verify_creation(target, wanted)


if __name__ == "__main__":
    unittest.main()
