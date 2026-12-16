from copy import deepcopy
import json
import os
from pathlib import Path
import subprocess
import tempfile
from unittest import TestCase
from unittest.mock import Mock, patch

from scripts import prepare_passive_asn_comparison_issuer as backend_admission
from scripts import prepare_passive_asn_comparison_worker_binding as worker_admission
from scripts import test_prepare_passive_asn_comparison_issuer as fixtures
from scripts import test_verify_passive_asn_comparison as stage_fixtures
from scripts import verify_passive_asn_worker_binding as enrolled
from scripts.provision_observation_worker_database import ProvisionError


class ComparisonWorkerBindingTest(TestCase):
    def setUp(self):
        setup = fixtures.ComparisonIssuerTest()
        setup.setUp()
        self.setup = setup
        setup.name = worker_admission.issuer.WORKER_V2_BINDINGS + "-backends"
        self.previous = setup.render()
        self.release = enrolled.binding_release(setup.standby, setup.admission)
        self.backends = setup.backends
        self.name = worker_admission.SUFFIX + "1"
        self.image = self.release["worker"]["image"].split("@")[0] + "@sha256:" + "a" * 64
        self.declaration = {"schema": "fugue.passive-asn-comparison-binding/v1", "bindingName": self.name, "workerRevision": "f" * 40, "workerImage": self.image, "stageRun": "123456", "stageAttempt": "1"}
        self.helper = "ghcr.io/yym68686/fugue-observation-identity@sha256:" + "5" * 64

    def render(self, previous=None, **options):
        return worker_admission.render(self.previous if previous is None else previous, self.release, self.backends, **({"name": self.name, "image": self.image} | options))

    def test_preserves_existing_binding_bytes_and_admits_only_candidate_and_incumbent(self):
        original = deepcopy(self.previous)
        updated = self.render()
        self.assertEqual(self.previous, original)
        self.assertEqual(backend_admission.mounted_binding(updated), self.name)
        before, after = map(backend_admission.resource_index, (original, updated))
        deployment = ("Deployment", worker_admission.issuer.WORKLOAD)
        old_binding = ("ConfigMap", backend_admission.mounted_binding(original))
        self.assertEqual(after.keys() - before.keys(), {("ConfigMap", self.name)})
        for key in before.keys() - {deployment}:
            self.assertEqual(after[key], before[key])
        old = json.loads(before[old_binding]["data"]["bindings.json"])
        new = json.loads(after["ConfigMap", self.name]["data"]["bindings.json"])
        self.assertEqual(new["bindings"][0], {**old["bindings"][0], "image": self.image, "rollbackImage": self.release["worker"]["image"]})
        self.assertEqual(new["bindings"][1:], old["bindings"][1:])

    def test_refuses_old_non_pinned_or_foreign_image_and_changed_predecessor(self):
        for image in (self.release["worker"]["image"], self.release["rollback"]["image"], "registry.example/worker:latest", "registry.example/worker@sha256:" + "a" * 64):
            with self.subTest(image=image), self.assertRaises(ProvisionError):
                self.render(image=image)
        with self.assertRaises(ProvisionError):
            self.render(self.render(), name=worker_admission.SUFFIX + "2")
        changed = deepcopy(self.previous)
        name = backend_admission.mounted_binding(changed)
        binding = backend_admission.resource_index(changed)["ConfigMap", name]
        body = json.loads(binding["data"]["bindings.json"])
        body["bindings"].pop()
        binding["data"]["bindings.json"] = json.dumps(body)
        with self.assertRaisesRegex(ProvisionError, "does not match"):
            self.render(changed)

    def backend_declaration(self, name, backends):
        return {"schema": "fugue.passive-asn-backend-admission/v1", "bindingName": name, "renewerImage": self.helper, "backends": [{"binding": binding, "selector": selector} for binding, selector in backends]}

    def test_extension_checks_serving_and_new_workloads_with_dormant_registrations(self):
        serving, dns = self.backends
        extra = fixtures.backend("staged-front", "front", "6", "7")
        dormant = fixtures.backend("parked-dns", "dns", "8", "9")
        complete = [serving, dormant, dns, extra]
        running = [serving, dns, extra]
        fleet = {b["role"]: [Mock(workload_uid=b["uid"], pod_uid=b["name"])] for b, _ in self.backends}
        evidence = {b["name"]: {"daemonSetUID": b["uid"], "podUIDs": [b["name"]]} for b, _ in running}
        with patch.object(backend_admission, "observe_backends", return_value=evidence) as observe:
            actual = backend_admission.observe_serving_backends(
                "cluster", "standby", complete, self.helper, fleet, additions=[extra])
            self.assertEqual(actual, evidence)
            observe.assert_called_once_with("cluster", "standby", running, self.helper)
            for entries in (complete[:-1], complete[1:], complete + [extra]):
                with self.assertRaisesRegex(ProvisionError, "missing or ambiguous"):
                    backend_admission.observe_serving_backends(
                        "cluster", "standby", entries, self.helper, fleet, additions=[extra])
            observe.assert_called_once()
            evidence[serving[0]["name"]]["podUIDs"] = ["replacement"]
            with self.assertRaisesRegex(ProvisionError, "changed for a serving Pod"):
                backend_admission.observe_serving_backends(
                    "cluster", "standby", complete, self.helper, fleet, additions=[extra])

    def test_backend_extension_preserves_exact_worker_and_all_rollback_bindings(self):
        installed = self.render()
        extra = fixtures.backend("additional-front", "front", "6", "7")
        all_backends = self.backends + [extra]
        name = self.setup.name + "-inc"
        options = {"backend_declaration": self.backend_declaration(name, all_backends)}
        args = installed, {"revision": "e" * 40}, self.setup.standby, self.setup.network, self.setup.admission
        with patch.object(backend_admission, "read_predecessor", return_value=(self.backends, self.helper)):
            actual, forward, admitted, helper = worker_admission.release_manifest(*args, self.declaration, **options)
            self.assertEqual((actual, admitted, helper), (name, [extra], self.helper))
            before, after = map(backend_admission.resource_index, (installed, forward))
            self.assertEqual(backend_admission.mounted_binding(forward), name)
            self.assertEqual({key: after[key] for key in before if key[0] == "ConfigMap"}, {key: before[key] for key in before if key[0] == "ConfigMap"})
            old, new = (json.loads(after["ConfigMap", key]["data"]["bindings.json"]) for key in (self.name, name))
            self.assertEqual(new["bindings"][0], old["bindings"][0])
            self.assertCountEqual(new["bindings"][1:], old["bindings"][1:] + [extra[0]])
            with self.assertRaisesRegex(ProvisionError, "preserve the admitted Worker"):
                worker_admission.release_manifest(*args, {**self.declaration, "workerImage": "other"}, **options)
            with self.assertRaisesRegex(ProvisionError, "preserve the admitted renewer"):
                worker_admission.release_manifest(*args, self.declaration, backend_declaration={**options["backend_declaration"], "renewerImage": self.helper[:-1] + "6"})
            with self.assertRaisesRegex(ProvisionError, "retain existing"):
                worker_admission.release_manifest(*args, self.declaration, backend_declaration= self.backend_declaration(name, [self.backends[1], extra]))

    def test_replays_backend_then_worker_then_backend_without_accepting_changed_history(self):
        base, first, enrolled_worker, extension = (str(i) * 40 for i in range(1, 5))
        extra = fixtures.backend("additional-front", "front", "6", "7")
        all_backends = self.backends + [extra]
        final_name = self.setup.name + "-again"
        intermediate = self.render()
        final = backend_admission.add_backends(intermediate, self.setup.network, binding_name=final_name, backends=all_backends, retained=self.backends)
        path = worker_admission.issuer.BASE / "resources.json"
        files = {(base, path): self.setup.previous, (first, path): self.previous,
                 (enrolled_worker, path): intermediate, (extension, path): final,
                 (first, path.parent / backend_admission.DECLARATION):
                     self.backend_declaration(self.setup.name, self.backends),
                 (enrolled_worker, path.parent / worker_admission.DECLARATION): self.declaration,
                 (extension, path.parent / backend_admission.DECLARATION):
                     self.backend_declaration(final_name, all_backends)}
        for rev, predecessor in ((first, base), (enrolled_worker, first), (extension, enrolled_worker)):
            files[rev, path.parent / "intent.json"] = {"component": "observation-identity", "expectedPreviousPresent": True, "expectedPreviousOciRevision": predecessor, "expectedPreviousConfigSha": predecessor, "expectedPreviousManifestSha": predecessor, "expectedPreviousImageDigest": "sha256:" + "0" * 64, "generation": 5, "rollback": "previous-git-lkg"}
        options = self.setup.standby, self.setup.network, self.setup.admission
        with (patch.object(backend_admission, "git_json", side_effect=lambda *key: files[key]),
              patch.object(backend_admission.subprocess, "check_output", side_effect=lambda argv, **_: argv[-3] + "\n"),
              patch.object(enrolled, "read_binding_origin", return_value=self.setup.original)):
            self.assertEqual(backend_admission.read_predecessor(extension, final, *options), (all_backends, self.helper))
            files[enrolled_worker, path.parent / worker_admission.DECLARATION] = {**self.declaration, "workerImage": self.image[:-1] + "c"}
            with self.assertRaisesRegex(ProvisionError, "exceeds its exact declaration"):
                backend_admission.read_predecessor(extension, final, *options)

    def test_pod_bound_rotation_reuses_resources_and_replays_only_the_legacy_chain(self):
        issuer = worker_admission.issuer
        base, first, anchor = (str(i) * 40 for i in range(1, 4))
        previous = self.render()
        before = backend_admission.resource_index(previous)
        path = issuer.BASE / "resources.json"
        declared = issuer.BASE / backend_admission.DECLARATION
        files = {(base, path): self.setup.previous, (first, path): self.previous, (anchor, path): previous,
                 (first, declared): self.backend_declaration(self.setup.name, self.backends),
                 (anchor, issuer.BASE / worker_admission.DECLARATION): self.declaration}
        for rev, prior in ((first, base), (anchor, first)):
            files[rev, issuer.BASE / "intent.json"] = {
                "component": "observation-identity", "generation": 5, "expectedPreviousPresent": True,
                "expectedPreviousConfigSha": prior, "expectedPreviousOciRevision": prior,
                "expectedPreviousManifestSha": prior, "expectedPreviousImageDigest": "sha256:" + "1" * 64,
                "rollback": "previous-git-lkg"}
        revision, members = anchor, self.backends
        options = self.setup.standby, self.setup.network, self.setup.admission
        with (patch.object(backend_admission, "git_json", side_effect=lambda *key: files[key]),
              patch.object(backend_admission.subprocess, "check_output", side_effect=lambda argv, **_: argv[-3] + "\n") as history,
              patch.object(enrolled, "read_binding_origin", return_value=self.setup.original)):
            for step in range(1, backend_admission.MAX_PRIOR_ADMISSIONS + 4):
                current = deepcopy(members)
                target = current[step % 2][0]
                proof = {"component": "edge-client-generic", "name": target["name"], "previousImage": target["image"],
                         "revision": "a" * 40, "receiptDigest": "sha256:" + "b" * 64,
                         "planDigest": "sha256:" + "c" * 64, "generation": step}
                target["image"] = target["image"].split("@")[0] + f"@sha256:{step:064x}"
                declaration = self.backend_declaration(None, current)
                del declaration["bindingName"]
                declaration.update(schema=backend_admission.POD_BOUND, anchorRevision=anchor, rotation=proof)
                history.reset_mock()
                name, forward, _, _ = worker_admission.release_manifest(
                    previous, {"revision": revision}, *options, self.declaration, declaration)
                self.assertEqual(history.call_count, 2, "new rotations must not extend historical replay")
                self.assertIsNone(name)
                after = backend_admission.resource_index(forward)
                self.assertEqual(before.keys(), after.keys())
                for key in before:
                    if key[0] != "Deployment":
                        self.assertEqual(before[key], after[key])
                template = after["Deployment", issuer.WORKLOAD]["spec"]["template"]
                issuer.active_template(template, None, **backend_admission.template_binding(forward))
                with self.assertRaises(ProvisionError):
                    issuer.active_template(template, None, **backend_admission.template_binding(previous))
                revision = f"{step:040x}"
                files[revision, path] = forward
                files[revision, declared] = declaration
                previous, members = forward, current
            self.assertEqual(backend_admission.read_predecessor(revision, previous, *options), (members, self.helper))
            with self.assertRaisesRegex(ProvisionError, "rollback anchor"):
                worker_admission.release_manifest(previous, {"revision": revision}, *options, self.declaration,
                                                  {**declaration, "anchorRevision": first})
            files[revision, declared] = {**declaration, "anchorRevision": revision}
            with self.assertRaisesRegex(ProvisionError, "legacy immutable binding"):
                backend_admission.read_predecessor(revision, previous, *options)

    def test_inline_document_is_single_bounded_and_not_expanded_by_kubernetes(self):
        issuer = worker_admission.issuer
        raw = '{"bindings":[]}'
        for invalid in ("", '{"x":"$(EXPAND)"}', '{"x":"@@SOURCE@@"}', raw + " ", '"' + "a" * 65536 + '"'):
            with self.assertRaises(ProvisionError):
                issuer.bound_args(invalid)
        spec = {"containers": [{"args": issuer.bound_args(raw)}]}
        self.assertEqual(issuer.inline_binding(spec), raw)
        with self.assertRaisesRegex(ProvisionError, "ambiguous"):
            issuer.inline_binding({**spec, "volumes": [{"name": "bindings"}]})
        spec["containers"][0]["args"].append(issuer.ARGS[2])
        with self.assertRaisesRegex(ProvisionError, "ambiguous"):
            issuer.inline_binding(spec)

    def test_pod_receipt_pins_previous_digest_and_retained_map_owners(self):
        before = dict(deploymentUID="deployment", originalBindingUID="original", trustUID="trust", serviceUID="service",
                      activeBindingUID="old", bindingUIDs={"old": "old"}, activeBindingDigest="a" * 64,
                      generation=7, podUID="first")
        after = {**before, "previousBindingUID": "old", "activeBindingUID": None, "previousBindingDigest": "a" * 64,
                 "activeBindingDigest": "b" * 64, "generation": 8, "podUID": "second"}
        worker_admission.verify_issuer_replacement(before, after, None)
        for drift in ({"previousBindingDigest": "c" * 64}, {"activeBindingDigest": "a" * 64},
                      {"bindingUIDs": {}}, {"activeBindingUID": "untracked"}, {"trustUID": "other"}):
            with self.subTest(drift=drift), self.assertRaises(ProvisionError):
                worker_admission.verify_issuer_replacement(before, {**after, **drift}, None)

    def test_installed_stage_is_fenced_to_verified_image_and_unchanged_grants(self):
        revision = "e" * 40
        base = worker_admission.issuer.BASE
        inputs = {"resources.json": {"items": []}, "enrollment-only.json": {"issuerImage": self.helper},
                  "comparison-stage.json": {"attempt": 2, "dnsNodes": ["node-a", "node-b"]},
                  "intent.json": {"component": "observation-worker", "generation": 4, "rollback": "previous-git-lkg"}}
        current = deepcopy(inputs)
        current["comparison-stage.json"]["attempt"] = 3
        current["intent.json"].update(generation=5, expectedPreviousPresent=True, expectedPreviousManifestSha=revision,
                                      expectedPreviousConfigSha=revision, expectedPreviousOciRevision=revision,
                                      expectedPreviousImageDigest=self.image.split("@")[-1])

        def check(value, installed=self.image):
            with patch.object(backend_admission, "git_json", side_effect=lambda rev, p: inputs[p.name]):
                worker_admission.verify_stage_inputs(revision, base, lambda p: value[p.name], installed=installed)

        check(current)
        check(inputs, None)
        with self.assertRaises(ProvisionError):
            check(current, None)
        for path, key, value in (("intent.json", "expectedPreviousImageDigest", "sha256:" + "0" * 64),
                                 ("intent.json", "expectedPreviousManifestSha", "d" * 40),
                                 ("comparison-stage.json", "dnsNodes", ["node-c"]),
                                 ("comparison-stage.json", "attempt", 1), ("resources.json", "items", [{}]),
                                 ("enrollment-only.json", "issuerImage", "changed")):
            invalid = deepcopy(current)
            invalid[path][key] = value
            with self.subTest(path=path, key=key), self.assertRaises(ProvisionError):
                check(invalid)

    def test_selector_accepts_distinct_git_atoms_and_rejects_mixed_changes(self):
        root = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as temporary:
            checkout = Path(temporary)

            def git(*args):
                return subprocess.run(["git", *args], cwd=checkout, text=True, capture_output=True, check=True, timeout=10).stdout.strip()

            git("init", "-q", "-b", "main")
            git("remote", "add", "origin", ".")
            config = checkout / worker_admission.issuer.BASE
            config.mkdir(parents=True)
            files = {"intent.json": "0", "resources.json": "0", backend_admission.DECLARATION: "0"}
            for name, value in files.items():
                (config / name).write_text(value)

            def commit():
                git("add", ".")
                git("-c", "user.email=fixture@example.invalid", "-c", "user.name=fixture", "-c", "commit.gpgsign=false", "commit", "-qm", "fixture")
                return git("rev-parse", "HEAD")

            shared = checkout / "internal/declarativerelease"
            shared.mkdir(parents=True)
            grants = shared / "public_configmaps.json"
            owners = [{"component": "direct-observation", "name": "existing"}]
            grants.write_text(json.dumps(owners))
            base = commit()
            output = checkout / "github-output"

            def select(base, components='["observation-identity"]'):
                output.unlink(missing_ok=True)
                return subprocess.run(["bash", str(root / "scripts/observation_issuer_release.sh"), "select-comparison"], cwd=checkout, env={**os.environ, "PYTHONPATH": str(root), "BASE_SHA": base, "SELECTED": components, "GITHUB_OUTPUT": str(output)}, text=True, capture_output=True, timeout=15)

            (config / worker_admission.DECLARATION).write_text(json.dumps(self.declaration))
            for number, mode in enumerate(("worker", "backends", "mixed"), start=1):
                name = self.name if mode == "worker" else self.name + "-next"
                if mode != "worker":
                    (config / backend_admission.DECLARATION).write_text(json.dumps({"bindingName": name, "generation": number}))
                if mode != "mixed":
                    owners.append({"component": "observation-identity", "name": name})
                    grants.write_text(json.dumps(owners))
                if mode == "mixed":
                    (config / worker_admission.DECLARATION).write_text(json.dumps({**self.declaration, "bindingName": self.name + "-new"}))
                for name in ("intent.json", "resources.json"):
                    (config / name).write_text(str(number))
                candidate = commit()
                result = select(base)
                if mode == "mixed":
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("expected exactly one issuer", result.stderr)
                else:
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertIn("mode=" + mode + "\n", output.read_text())
                    self.assertNotEqual(select(base, '["api","observation-identity"]').returncode, 0)
                base = candidate

            def fence():
                return subprocess.run(["bash", str(root / "scripts/observation_issuer_release.sh"), "fence"], cwd=checkout, text=True, capture_output=True, timeout=15)

            (config / backend_admission.DECLARATION).write_text(json.dumps({"bindingName": "another"}))
            for name in ("intent.json", "resources.json"):
                (config / name).write_text("4")
            new = {"component": "observation-identity", "name": "another"}
            for invalid in (owners + [dict(new, name="wrong")], owners[1:] + [new],
                            owners + [dict(new, component="direct-observation")], owners + [new, new]):
                grants.write_text(json.dumps(invalid))
                commit()
                self.assertNotEqual(select(base).returncode, 0, invalid)
            base = git("rev-parse", "HEAD")
            (shared / "other_release_test.go").write_text("test fixture\n")
            fixture_revision = commit()
            git("checkout", "-q", "--detach", base)
            safe = fence()
            self.assertEqual(safe.returncode, 0, safe.stderr)
            git("checkout", "-q", "main")
            (shared / "runtime.go").write_text("runtime input\n")
            commit()
            git("checkout", "-q", "--detach", fixture_revision)
            self.assertNotEqual(fence().returncode, 0)

    def test_selector_recovers_backend_admission_after_a_preflight_only_failure(self):
        root = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as temporary:
            checkout = Path(temporary)

            def git(*args):
                return subprocess.run(["git", *args], cwd=checkout, text=True, capture_output=True, check=True, timeout=10).stdout.strip()

            git("init", "-q", "-b", "main")
            git("remote", "add", "origin", ".")
            config = checkout / worker_admission.issuer.BASE
            config.mkdir(parents=True)
            (config / backend_admission.DECLARATION).write_text("{}\n")
            (config / "resources.json").write_text("before\n")
            (config / worker_admission.DECLARATION).write_text(json.dumps(self.declaration) + "\n")
            (config / "intent.json").write_text("initial\n")

            def commit(message):
                git("add", ".")
                git("-c", "user.email=fixture@example.invalid", "-c", "user.name=fixture", "-c", "commit.gpgsign=false", "commit", "-qm", message)
                return git("rev-parse", "HEAD")

            previous = commit("admit the exact staged worker")
            (config / backend_admission.DECLARATION).write_text("extended\n")
            (config / "resources.json").write_text("extended resources\n")
            (config / "intent.json").write_text("failed preflight atom\n")
            failed = commit("preflight failed before issuer rollout")

            intent = {
                "apiVersion": "release.fugue.dev/v2", "kind": "ProductionComponentIntent",
                "component": "observation-identity", "generation": 21, "expectedPreviousPresent": True,
                "expectedPreviousConfigSha": previous, "expectedPreviousManifestSha": previous,
                "expectedPreviousOCIRevision": previous, "expectedPreviousImageDigest": "sha256:" + "0" * 64,
                "rollback": "previous-git-lkg", "supersedesFailedConfigSha": failed,
            }
            (config / "intent.json").write_text(json.dumps(intent) + "\n")
            revision = commit("retry only the admitted backend release")
            output = checkout / "github-output"
            result = subprocess.run(["bash", str(root / "scripts/observation_issuer_release.sh"), "select-comparison"], cwd=checkout, env={**os.environ, "PYTHONPATH": str(root), "BASE_SHA": failed, "SELECTED": '["observation-identity"]', "GITHUB_OUTPUT": str(output)}, text=True, capture_output=True, timeout=15)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("mode=backends\n", output.read_text())
            self.assertEqual(git("rev-parse", "HEAD"), revision)

            (config / backend_admission.DECLARATION).write_text("mutated\n")
            git("add", ".")
            git("-c", "user.email=fixture@example.invalid", "-c", "user.name=fixture", "-c", "commit.gpgsign=false", "commit", "-qm", "stale admission mutation")
            stale = subprocess.run(["bash", str(root / "scripts/observation_issuer_release.sh"), "select-comparison"], cwd=checkout, env={**os.environ, "PYTHONPATH": str(root), "BASE_SHA": revision, "SELECTED": '["observation-identity"]', "GITHUB_OUTPUT": str(output)}, text=True, capture_output=True, timeout=15)
            self.assertNotEqual(stale.returncode, 0)

    def test_pins_the_stage_evidence_artifact_and_unchanged_api_writer(self):
        setup = stage_fixtures.StagedComparisonTest()
        setup.setUp()
        image, rev = setup.receipt['immutableRef'], setup.receipt['ociRevision']
        prior = {'revision': setup.admission['workerRevision'], 'image': setup.admission['workerImage']}
        declaration = {'schema': 'fugue.passive-asn-comparison-binding/v1', 'bindingName': self.name, 'workerRevision': rev, 'workerImage': image, 'stageRun': '123456', 'stageAttempt': '1'}
        result = {'owner': 'api', 'revision': rev, 'image': image, 'rollbackRevision': prior['revision'], 'rollbackImage': prior['image'], 'continuousCredentialRenewal': 'not_checked', 'credentialUsable': False, 'comparisonRead': False, 'checkpointWrite': False, 'podUID': setup.admission['workerReleasePodUID'], 'generation': 6}
        self.assertEqual(worker_admission.staged_target(declaration, setup.receipt, result, prior)['image'], image)
        for changed in ({'owner': 'worker'}, {'image': prior['image']}, {'checkpointWrite': True}, {'comparisonRead': True}, {'credentialUsable': True}, {'continuousCredentialRenewal': 'verified'}, {'generation': True}, {'podUID': ''}):
            with self.subTest(changed=changed), self.assertRaisesRegex(ProvisionError, 'exact verified no-grant'):
                worker_admission.staged_target(declaration, setup.receipt, {**result, **changed}, prior)

    @patch.object(worker_admission.stage, 'observe_denied_current', return_value={'credentialUsable': True})
    @patch.object(worker_admission.stage, 'worker_metrics', side_effect=('unavailable', 'current'))
    @patch.object(worker_admission.stage, 'verify_denied_snapshot', side_effect=({'credentialUsable': False}, {'credentialUsable': True}))
    @patch.object(worker_admission.stage, 'parse_passive_metrics', side_effect=({'credential_usable': 0}, {'credential_usable': 1}))
    @patch.object(worker_admission.stage, 'worker_snapshot', return_value=(('deploy', 6, [('pod', 'uid')]), {'worker': ('container', 0, 'start')}))
    def test_initial_acquisition_does_not_require_continuous_renewal(self, snapshot, parse, check, metrics, observe):
        options = dict(template={}, rollback_template={}, release={}, candidate={}, incumbent={}, helper='helper', dns_nodes=('dns'), evidence={'podUID': 'uid', 'generation': 6}, usable=True, clock=lambda: 1000, monotonic=lambda: 0, sleep=Mock())
        result = worker_admission.observe_worker(Mock(), **options)
        self.assertEqual(result['continuousCredentialRenewal'], 'skipped')
        self.assertFalse(result['comparisonRead'])
        self.assertFalse(result['checkpointWrite'])
        self.assertEqual(result['runtime'], {'worker': ['container', 0, 'start']})
        self.assertEqual(metrics.call_count, 2)
        self.assertEqual(snapshot.call_count, 2)
        options['sleep'].assert_called_once_with(5)
        self.assertTrue(observe.call_args.kwargs['expect_usable'])

    def test_issuer_replacement_preserves_trust_service_and_retained_binding(self):
        before = dict(deploymentUID='deployment', originalBindingUID='original', trustUID='trust', serviceUID='service', previousBindingUID='original', activeBindingUID='prior', bindingUIDs={'old': 'prior'}, generation=1, podUID='first')
        after = {**before, 'previousBindingUID': 'prior', 'activeBindingUID': 'new', 'bindingUIDs': {'old': 'prior', self.name: 'new'}, 'generation': 2, 'podUID': 'second'}
        worker_admission.verify_issuer_replacement(before, after, self.name)
        for changed in ({'trustUID': 'other'}, {'bindingUIDs': {self.name: 'new'}}, {'podUID': 'first'}, {'previousBindingUID': 'unknown'}, {'generation': 1}):
            with self.subTest(changed=changed), self.assertRaisesRegex(ProvisionError, 'changed the issuer lineage'):
                worker_admission.verify_issuer_replacement(before, {**after, **changed}, self.name)


class IsolatedDNSAdmissionTest(TestCase):
    def setUp(self):
        from scripts import test_check_unselected_dns_roll as dns
        from contextlib import nullcontext

        self.ds, self.pods, self.services, self.slices = dns.inventory()
        self.helper = "registry.example/renewer@sha256:" + "a" * 64
        for obj in (self.ds["spec"]["template"], self.pods[0]):
            obj["spec"]["containers"].append({"name": "diagnostic-renewer", "image": self.helper})
        self.pods[0]["status"]["containerStatuses"].append(
            dict(name="diagnostic-renewer", imageID=self.helper, ready=True, restartCount=0, containerID="runtime://helper"))
        self.binding = dict(name=dns.DNS, uid=dns.DS_UID, namespace=dns.NS, image=dns.IMAGE, role="dns")
        self.entries = [(self.binding, self.ds["spec"]["selector"])]
        self.provision = Mock(config={"namespace": dns.NS})
        self.provision.get.return_value = self.ds
        self.provision.kube.side_effect = lambda verb, kind, *args: json.dumps({
            "items": {"pods": self.pods, "services": self.services, "endpointslices": self.slices}[kind]})
        self.target = Mock(role="front")
        self.fleet = {"front": [Mock(workload_uid="admitted-front")], "dns": [Mock(workload_uid="admitted-dns")]}
        serving = worker_admission.serving
        self.enterContext(patch.object(serving, "stable_reference", return_value=nullcontext(("primary", 101))))
        self.resolve = self.enterContext(patch.object(serving, "resolve_targets", return_value=([], [(self.target, 0)])))
        self.enterContext(patch.object(serving, "observe", return_value=self.fleet))
        self.enterContext(patch.object(worker_admission, "installed_server", return_value={"revision": "a" * 40}))

    def inventory(self):
        return worker_admission.standby_dns_inventory(self.provision, self.entries, self.entries, self.helper, ["node"])

    def test_isolation_is_independent_of_diagnostic_comparison(self):
        with patch.object(worker_admission, "ordinary_front", return_value={"podUID": "ordinary"}):
            fleet, evidence = self.inventory()
            self.assertEqual(fleet, self.fleet)
            self.assertEqual(evidence["ordinaryFronts"], [{"podUID": "ordinary"}])
            self.assertEqual(evidence["isolatedDNS"][self.binding["name"]]["podUID"], self.pods[0]["metadata"]["uid"])
            with self.assertRaises(worker_admission.serving.AdmissionGap):
                worker_admission.serving.discover(self.provision, "primary", 101, self.entries, approved_dns_nodes=["node"])
            with patch.dict(self.services[0]["spec"], selector={"slot": "standby"}):
                with self.assertRaisesRegex(ValueError, "selected by a Service"):
                    self.inventory()
            with patch.dict(self.slices[0]["endpoints"][0], addresses=[self.pods[0]["status"]["podIP"]]):
                with self.assertRaisesRegex(ValueError, "EndpointSlice"):
                    self.inventory()
            self.fleet["dns"][0].workload_uid = self.binding["uid"]
            with self.assertRaisesRegex(ProvisionError, "isolated DNS"):
                self.inventory()

    def test_unbound_dns_and_ambiguous_front_are_rejected(self):
        for role, count in (("dns", 0), ("front", 2)):
            self.resolve.return_value = ([], [(Mock(role=role), count)])
            with self.subTest(role=role), self.assertRaisesRegex(ProvisionError, "ambiguous admission"):
                self.inventory()

    def test_ordinary_front_must_be_a_distinct_credential_free_process(self):
        snapshot = dict(daemonSet="other", daemonSetUID="unbound", daemonSetGeneration=2,
                        pod="pod", podUID="uid", podResourceVersion="4", image="image", diagnosticRenewerPresent=False)
        spec = dict(containers=[{"name": "edge-front"}], automountServiceAccountToken=False)
        pod = dict(metadata=dict(uid="uid", resourceVersion="4", labels={"slot": "other"}), spec=spec)
        workload = dict(metadata=dict(uid="unbound", generation=2), spec=dict(template=deepcopy(pod)))
        self.provision.get.side_effect = lambda kind, name: {("pod", "pod"):pod, ("daemonset", "other"):workload, ("daemonset", self.binding["name"]):self.ds}[kind,name]
        with patch.object(worker_admission.serving, "observe_admission_gap", return_value=snapshot):
            self.assertEqual(self.inventory()[1]["ordinaryFronts"][0]["podUID"], "uid")
            for obj, change in ((snapshot, dict(diagnosticRenewerPresent=True)),
                                (snapshot, dict(daemonSetUID=self.binding["uid"])),
                                (pod["metadata"], dict(resourceVersion="5")),
                                (pod["metadata"], dict(labels={"app": "dns", "slot": "standby"})),
                                (spec, dict(automountServiceAccountToken=True)),
                                (spec, dict(initContainers=[{"name": "extra"}]))):
                with self.subTest(change=change), patch.dict(obj, change), self.assertRaises((ValueError, ProvisionError)):
                    self.inventory()
