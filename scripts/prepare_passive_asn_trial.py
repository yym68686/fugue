"""Verify Passive ASN standby or run a bounded, journaled read-only comparison."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import time

from scripts import deploy_passive_asn_enrollment as issuer
from scripts import observe_passive_asn_enrollment_prerequisites as gate
from scripts import passive_asn_comparison_trial as comparison
from scripts import passive_asn_inventory_release as inventory
from scripts import passive_asn_serving_evidence as serving
from scripts import passive_asn_trial_journal as trial_journal
from scripts import prepare_passive_asn_comparison_issuer as server_binding
from scripts import prepare_passive_asn_comparison_worker_binding as worker_binding
from scripts import verify_passive_asn_comparison as verify
from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_observation_rollback_floor import checked_rollback, verified_artifact


WORKER = Path("deploy/releases/observation-worker")


class TrialPreflight:
    def __init__(self, provision, *, issuer_target, issuer_predecessor, issuer_manifest, issuer_rollback,
                 network, admission, original, release, worker, incumbent, helper, template,
                 rollback_template, dns_nodes, backends, backend_helper, clock=time.time):
        self.provision = provision
        self.issuer_target = issuer_target
        self.issuer_predecessor = issuer_predecessor
        self.issuer_manifest = issuer_manifest
        self.issuer_rollback = issuer_rollback
        self.network = network
        self.admission = admission
        self.original = original
        self.release = release
        self.worker = worker
        self.incumbent = incumbent
        self.helper = helper
        self.template = template
        self.rollback_template = rollback_template
        self.dns_nodes = dns_nodes
        self.backends = backends
        self.backend_helper = backend_helper
        self.clock = clock

    def worker_rollback(self):
        floor = checked_rollback(
            self.provision, "observation-worker", self.worker,
            verify_template=lambda obj, _: verify.enrolled.verify_template(obj, self.template, inventory=True),
            verify_lkg_template=lambda obj, _: verify.enrolled.verify_template(obj, self.rollback_template),
        )
        if floor != (self.incumbent["revision"], self.incumbent["image"]):
            raise ProvisionError("Passive ASN comparison has no exact enrollment-only Worker rollback")

    def worker_identity(self):
        self.worker_rollback()
        return verify.worker_snapshot(self.provision, self.template, self.release, self.worker, self.helper)

    def issuer_identity(self):
        name = server_binding.mounted_binding(self.issuer_manifest)
        live = server_binding.hydrate_live(self.provision, self.issuer_rollback, self.issuer_manifest,
                                           self.original, self.network, self.admission, name, self.issuer_target)
        worker_binding.check_issuer_floor(self.provision, self.issuer_target,
                                         server_binding.mounted_binding(self.issuer_rollback), name, self.issuer_predecessor)
        return live

    def ready_fleet(self):
        db = self.provision
        primary = db.find_primary()
        reference = serving.current_reference(db, primary[0], int(self.clock()))
        fleet = serving.discover(db, primary[0], reference, self.backends, approved_dns_nodes=self.dns_nodes)
        if db.find_primary() != primary or serving.current_reference(db, primary[0], int(self.clock())) != reference:
            raise ProvisionError("Passive ASN primary or reference changed during fleet preflight")
        return reference, fleet

    def observe_serving_backends(self, fleet):
        # Discovery checks every authoritative Service against the entire registry.
        # Only its selected workloads must also be running during the trial.
        required = {(role, pod.workload_uid) for role, pods in fleet.items() for pod in pods}
        active = [(binding, selector) for binding, selector in self.backends
                  if (binding["role"], binding["uid"]) in required]
        by_identity = {(binding["role"], binding["uid"]): binding["name"] for binding, _ in active}
        if by_identity.keys() != required or len(active) != len(required):
            raise ProvisionError("Passive ASN serving workload admissions are missing or ambiguous")
        observations = server_binding.observe_backends(self.provision, self.original, active, self.backend_helper)
        for role, pods in fleet.items():
            for pod in pods:
                observed = observations.get(by_identity[role, pod.workload_uid], {})
                if observed.get("daemonSetUID") != pod.workload_uid or pod.pod_uid not in observed.get("podUIDs", ()):
                    raise ProvisionError("Passive ASN diagnostic identities changed for a serving Pod")
        return observations

    def observe_worker_denied(self, grants, standby):
        # Read a fresh point-in-time credential metric after the fleet checks.
        # Do not wait across a certificate lifetime or assert renewal.
        proof = verify.observe_denied_current(
            self.provision, self.template, self.release, self.worker, self.helper, self.worker_rollback,
            check_inventory_denied=lambda: grants.verify(enabled=False), expect_usable=True, clock=self.clock,
        )
        deployment, _ = standby
        if (proof["owner"] != "api" or proof["generation"] != deployment[1] or proof["podUID"] != deployment[2][0][1]
                or proof["revision"] != self.worker["revision"] or self.worker_identity() != standby):
            raise ProvisionError("Passive ASN trial credential evidence does not name the verified standby")
        return {**proof, "issuerRevision": self.issuer_target["revision"], "comparisonRead": False,
                "checkpointWrite": False, "continuousRenewalObservation": "skipped"}

    def observe_standby(self, grants, *, record_blocked_standby=None):
        standby, proof, _ = self._standby(grants, record_blocked_standby=record_blocked_standby)
        return standby, proof

    def require_idle_trial(self, grants):
        grants.cluster()
        trial_journal.require_absent(self.provision)
        primary = self.provision.find_primary()
        verify.require_closed_trial_acl(self.provision, primary)
        if self.provision.find_primary() != primary:
            raise ProvisionError("Passive ASN primary changed during trial custody preflight")
        grants.cluster()
        trial_journal.require_absent(self.provision)

    def _standby(self, grants, *, record_blocked_standby=None):
        live_issuer = self.issuer_identity()
        try:
            _, initial_fleet = self.ready_fleet()
        except serving.AdmissionGap as gap:
            # A known serving admission gap must still fail the full preflight.
            # It need not hide independent Worker evidence or reopen renewal.
            if record_blocked_standby is not None:
                try:
                    standby = self.worker_identity()
                    proof = self.observe_worker_denied(grants, standby)
                    if self.issuer_identity() != live_issuer or self.worker_identity() != standby:
                        raise ProvisionError("Passive ASN issuer or Worker changed during the blocked preflight")
                except ProvisionError as exc:
                    raise ProvisionError(f"{gap}; independent Worker observation refused: {exc}") from None
                report = {"schema": "fugue.passive-asn-blocked-standby/v1",
                          "fleetVerified": False, "trialReady": False, **proof}
                if gap.targets:
                    report["servingAdmissionGaps"] = self.observe_admission_gaps(gap.targets)
                record_blocked_standby(report)
            raise

        standby = self.worker_identity()
        backends = self.observe_serving_backends(initial_fleet)
        reference, fleet = self.ready_fleet()
        if fleet != initial_fleet or self.worker_identity() != standby:
            raise ProvisionError("Passive ASN serving fleet or Worker changed during trial preflight")
        if (self.issuer_identity() != live_issuer
                or self.observe_serving_backends(fleet) != backends):
            raise ProvisionError("Passive ASN trial inputs changed during standby observation")
        self.require_idle_trial(grants)
        proof = self.observe_worker_denied(grants, standby)
        trial_journal.require_absent(self.provision)
        return (standby, {**proof, "referenceAt": reference, "fronts": len(fleet["front"]), "dns": len(fleet["dns"]),
                          "trialCustody": "idle"},
                (live_issuer, backends, fleet))

    def observe_admission_gaps(self, gaps):
        reports = []
        for target, reason in gaps:
            row = {"role": target.role, "service": target.service, "reason": reason}
            try:
                selected = serving.observe_admission_gap(self.provision, target)
                if serving.observe_admission_gap(self.provision, target) != selected:
                    raise ProvisionError("selected backend changed during observation")
                row.update(selected)
            except (AttributeError, KeyError, TypeError, ValueError):
                row["observationError"] = "serving backend evidence is missing or malformed"
            except ProvisionError as exc:
                row["observationError"] = str(exc)
            reports.append(row)
        return reports

    def run_comparison(self, grants, journal):
        """Run one journaled comparison; caller owns serialized crash recovery."""
        pinned = None

        def prove_standby():
            nonlocal pinned
            standby, _, pinned = self._standby(grants)
            return standby

        def observe_match(started_after):
            issuer_identity, backends, fleet = pinned

            def pinned_serving(provision, primary, reference_at, admitted, *, approved_dns_nodes):
                current = serving.discover(provision, primary, reference_at, admitted, approved_dns_nodes=approved_dns_nodes)
                if current != fleet:
                    raise ProvisionError("Passive ASN serving fleet changed since the denied standby check")
                return current

            result = verify.observe_current(self.provision, self.template, self.release, self.worker, self.helper,
                                            self.worker_rollback, backends=self.backends, approved_dns_nodes=self.dns_nodes,
                                            started_after=started_after, observe_serving=pinned_serving, clock=self.clock)
            if (self.issuer_identity() != issuer_identity or
                    self.observe_serving_backends(fleet) != backends):
                raise ProvisionError("Passive ASN diagnostic identities changed during comparison")
            return result

        return comparison.ComparisonTrial(self.provision, grants, prove_standby=prove_standby,
                                          worker_identity=self.worker_identity, observe_match=observe_match,
                                          journal=journal, clock=self.clock).run()


def prepare(*, issuer_revision, issuer_receipt, worker_stage,
            git_json=server_binding.git_json, read=lambda path: json.loads(path.read_text()),
            provision_factory=issuer.EnrollmentProvision):
    base = issuer.BASE
    issuer_target = issuer.standby.exact_component(issuer_receipt, issuer_revision)
    # Require the same reviewed inputs on the protected release checkout, not
    # an unrelated or superseded issuer receipt supplied by an operator.
    for name in ("resources.json", "intent.json", "enrollment-observation.json", "enrollment-network.json",
                 "worker-binding-v2.json", "backend-admission.json", worker_binding.DECLARATION):
        path = base / name
        if read(path) != git_json(issuer_revision, path):
            raise ProvisionError("Passive ASN trial issuer inputs differ from the admitted Git revision")
    original = gate.load_declaration(read(base / "enrollment-observation.json"))
    network = issuer.load_network(read(base / "enrollment-network.json"))
    admission = verify.binding.load_declaration(read(base / "worker-binding-v2.json"))
    if verify.binding.requires_continuous_renewal(admission):
        raise ProvisionError("trial does not match the explicit continuous-renewal skip")
    compare = worker_binding.load_declaration(read(base / worker_binding.DECLARATION))
    worker_revision = compare["workerRevision"]
    worker_binding.verify_stage_inputs(worker_revision, WORKER, read, installed=compare["workerImage"], git_json=git_json)
    db_path = WORKER / "database.json"
    database = read(db_path)
    if database != git_json(worker_revision, db_path):
        raise ProvisionError("Passive ASN trial Worker inputs differ from the staged Git revision")
    helper = read(WORKER / "enrollment-only.json")["issuerImage"]
    release, incumbent, rollback_template, template = verify.staging_inputs(
        git_json(original["worker"]["revision"], WORKER / "resources.json"),
        git_json(admission["workerRevision"], WORKER / "resources.json"),
        read(WORKER / "resources.json"), original, admission, helper,
    )
    # Read the original immutable receipt from the installed release. Stage
    # evidence remains independently pinned to its exact Actions run.
    provision = provision_factory(database)
    worker_receipt = verified_artifact(provision, "observation-worker", worker_revision, compare["workerImage"])
    worker = worker_binding.staged_target(compare, worker_receipt, worker_stage, incumbent)
    manifest = read(base / "resources.json")
    predecessor = issuer.standby_predecessor(read(base / "intent.json"))
    previous = git_json(predecessor["revision"], base / "resources.json")
    backends, backend_helper = server_binding.read_predecessor(issuer_revision, manifest, original, network, admission)
    binding_set = server_binding.resource_index(manifest)
    active_name = server_binding.mounted_binding(manifest)
    origin_name = compare["bindingName"]
    recipient = issuer.binding_map(release)["bindings"][0]
    expected = {**recipient, "image": worker["image"], "rollbackImage": incumbent["image"]}
    for name in (active_name, origin_name):
        configmap = binding_set.get(("ConfigMap", name))
        if configmap is None or json.loads(configmap["data"]["bindings.json"])["bindings"][0] != expected:
            raise ProvisionError("Passive ASN trial issuer does not admit the exact Worker and enrollment-only rollback")
    dns_nodes = read(WORKER / "comparison-stage.json")["dnsNodes"]
    return TrialPreflight(provision, issuer_target=issuer_target, issuer_predecessor=predecessor,
                          issuer_manifest=manifest, issuer_rollback=previous, network=network, admission=admission,
                          original=original, release=release, worker=worker, incumbent=incumbent, helper=helper,
                          template=template, rollback_template=rollback_template, dns_nodes=dns_nodes,
                          backends=backends, backend_helper=backend_helper)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--issuer-revision", required=True)
    parser.add_argument("--issuer-receipt", required=True, type=Path)
    parser.add_argument("--worker-stage", required=True, type=Path)
    parser.add_argument("--trial-revision", required=True)
    parser.add_argument("--execute-comparison", action="store_true", help="temporarily enable only fenced comparison reads")
    parser.add_argument("--blocked-standby-evidence", type=Path,
                        help="write separate Worker-only evidence when serving admission blocks the preflight")
    args = parser.parse_args()
    try:
        preflight = prepare(issuer_revision=args.issuer_revision, issuer_receipt=json.loads(args.issuer_receipt.read_text()),
                            worker_stage=json.loads(args.worker_stage.read_text()))
        grants = inventory.InventoryRelease(preflight.provision, preflight.release, preflight.dns_nodes, args.trial_revision)
        if args.execute_comparison:
            if args.blocked_standby_evidence is not None or os.environ.get("GITHUB_RUN_ATTEMPT") != "1":
                raise ProvisionError("Passive ASN comparison requires a new declaration, not a rerun")
            attempt = os.environ.get("GITHUB_RUN_ID", "") + "/1"
            journal = trial_journal.TrialJournal(grants, attempt)
            result = preflight.run_comparison(grants, journal)
            print(json.dumps({**result, "trialRevision": args.trial_revision, "runAttempt": attempt}, sort_keys=True))
            return

        def record_blocked_standby(proof):
            with args.blocked_standby_evidence.open("x") as output:
                json.dump({**proof, "preflightRevision": args.trial_revision}, output, sort_keys=True)
                output.write("\n")

        _, result = preflight.observe_standby(
            grants, record_blocked_standby=record_blocked_standby if args.blocked_standby_evidence else None)
        print(json.dumps(result, sort_keys=True))
    except ProvisionError as exc:
        parser.exit(1, f"Passive ASN trial preflight refused: {exc}\n")
    except (AttributeError, KeyError, OSError, TypeError, ValueError, StopIteration, subprocess.SubprocessError):
        parser.exit(1, "Passive ASN trial preflight evidence is missing or malformed\n")


if __name__ == "__main__":
    main()
