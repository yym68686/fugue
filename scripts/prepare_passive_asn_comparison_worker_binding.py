"""Admit one staged Worker image without granting comparison or write access."""

import argparse
from copy import deepcopy
import json
from pathlib import Path
import subprocess
import time

from scripts import check_unselected_dns_roll as standby_dns
from scripts import deploy_passive_asn_enrollment as issuer
from scripts.check_passive_asn_backend_stage import verify_token_free_front
from scripts import observe_passive_asn_enrollment_prerequisites as gate
from scripts import passive_asn_serving_evidence as serving
from scripts import prepare_passive_asn_comparison_issuer as comparison
from scripts import verify_passive_asn_comparison as stage
from scripts.prepare_observation_worker_diagnostic_wiring import DNS_NAME
from scripts.provision_observation_worker_database import ProvisionError, UID
from scripts.verify_observation_rollback_floor import checked_rollback, verified_artifact
from scripts.verify_observation_writer_handoff import COMMIT, matches


SUFFIX = comparison.COMPARISON_BINDING_PREFIX
DECLARATION = "comparison-worker-binding.json"
RUN = r"[1-9][0-9]{5,19}"
ATTEMPT = r"[1-9][0-9]{0,4}"


def load_declaration(raw):
    if (not isinstance(raw, dict) or raw.keys() != {"schema", "bindingName", "workerRevision", "workerImage",
                                                  "stageRun", "stageAttempt"}
            or raw["schema"] != "fugue.passive-asn-comparison-binding/v1"
            or not isinstance(raw["bindingName"], str) or not DNS_NAME.fullmatch(raw["bindingName"])
            or not raw["bindingName"].startswith(SUFFIX) or raw["bindingName"] == SUFFIX
            or not matches(raw["workerRevision"], COMMIT) or not matches(raw["workerImage"], gate.IMAGE)
            or not matches(raw["stageRun"], RUN) or not matches(raw["stageAttempt"], ATTEMPT)):
        raise ProvisionError("comparison binding must identify a fresh immutable Worker artifact")
    return raw


def staged_target(declaration, receipt, evidence, incumbent):
    declaration = load_declaration(declaration)
    candidate = stage.staged_candidate(receipt, declaration["workerRevision"], incumbent)
    if (not isinstance(evidence, dict) or candidate["image"] != declaration["workerImage"]
            or any(evidence.get(key) != expected for key, expected in (
                ("owner", "api"), ("revision", candidate["revision"]), ("image", candidate["image"]),
                ("rollbackRevision", incumbent["revision"]), ("rollbackImage", incumbent["image"]),
                ("continuousCredentialRenewal", "not_checked")))
            or any(evidence.get(key) is not False for key in ("credentialUsable", "comparisonRead", "checkpointWrite"))
            or not matches(evidence.get("podUID"), UID)
            or type(evidence.get("generation")) is not int or evidence["generation"] < 1):
        raise ProvisionError("comparison binding requires the exact verified no-grant Worker stage")
    return candidate


def render(previous, worker_release, backends, *, name, image):
    """Add one immutable binding without changing peers or data authority.

    The caller must verify the predecessor, the OCI artifact and the release
    that will consume it. The old enrolled image stays admissible for rollback.
    """
    release = gate.load_declaration(worker_release)
    incumbent = release["worker"]["image"]
    if (not isinstance(name, str) or not DNS_NAME.fullmatch(name) or not name.startswith(SUFFIX)
            or len(name) == len(SUFFIX) or not matches(image, gate.IMAGE)
            or image in (incumbent, release["rollback"]["image"])):
        raise ProvisionError("comparison admission requires a distinct exact Worker image and binding")
    if type(backends) not in (list, tuple) or not 2 <= len(backends) <= 62:
        raise ProvisionError("comparison admission requires a reviewed diagnostic backend inventory")
    for binding, selector in backends:
        comparison.valid_backend(binding, selector, issuer.NAMESPACE)
    if len({binding["name"] for binding, _ in backends}) != len(backends):
        raise ProvisionError("comparison admission has duplicate backend identities")

    updated = deepcopy(previous)
    resources = comparison.resource_index(updated)
    if len(resources) != len(updated["items"]) or ("ConfigMap", name) in resources:
        raise ProvisionError("comparison admission requires a fresh immutable binding name")
    prior_name = comparison.mounted_binding(updated)
    prior = resources["ConfigMap", prior_name]
    binding_json = prior.get("data", {})
    if (prior_name == issuer.WORKER_V2_BINDINGS or not prior_name.startswith(issuer.WORKER_V2_BINDINGS + "-")
            or prior_name.startswith(SUFFIX) or prior.get("immutable") is not True or prior.get("binaryData")
            or binding_json.keys() != {"bindings.json"}):
        raise ProvisionError("comparison must start from the exact backend-admission binding")
    expected = issuer.binding_map(release)
    expected["bindings"].extend(binding for binding, _ in sorted(backends, key=lambda entry: entry[0]["name"]))
    if json.loads(binding_json["bindings.json"]) != expected:
        raise ProvisionError("comparison binding predecessor does not match the enrolled Worker and backend fleet")

    document = deepcopy(expected)
    document["bindings"][0].update(image=image, rollbackImage=incumbent)
    forward = deepcopy(prior)
    forward["metadata"]["name"] = name
    forward["data"]["bindings.json"] = json.dumps(document, separators=(",", ":"), sort_keys=True)
    updated["items"].append(forward)
    updated["items"].sort(key=lambda obj: (obj["apiVersion"], obj["kind"], obj["metadata"].get("namespace", ""),
                                          obj["metadata"]["name"]))
    deployment = resources["Deployment", issuer.WORKLOAD]
    volumes = deployment["spec"]["template"]["spec"]["volumes"]
    next(volume for volume in volumes if volume["name"] == "bindings")["configMap"]["name"] = name
    return updated


def verify_issuer_replacement(before, after, binding_name):
    if binding_name is None:
        if (after["bindingUIDs"] != before["bindingUIDs"] or after["activeBindingUID"] is not None
                or after["previousBindingDigest"] != before["activeBindingDigest"]
                or after["activeBindingDigest"] == before["activeBindingDigest"]):
            raise ProvisionError("Pod-bound release changed retained bindings or failed to rotate")
    elif (after["activeBindingUID"] in before["bindingUIDs"].values()
          or after["bindingUIDs"] != {**before["bindingUIDs"], binding_name: after["activeBindingUID"]}):
        raise ProvisionError("comparison binding changed the issuer lineage or immutable resources")
    if (any(after[key] != before[key] for key in ("deploymentUID", "originalBindingUID", "trustUID", "serviceUID"))
            or after["previousBindingUID"] != before["activeBindingUID"]
            or after["generation"] <= before["generation"] or after["podUID"] == before["podUID"]):
        raise ProvisionError("comparison binding changed the issuer lineage, trust, or serving boundary")


def observe_worker(provision, *, template, rollback_template, release, candidate, incumbent, helper, dns_nodes,
                   evidence, usable, require_stage_pod=True, clock=time.time, monotonic=time.monotonic,
                   sleep=time.sleep):
    def rollback():
        floor = checked_rollback(
            provision, "observation-worker", candidate,
            verify_template=lambda obj, _: stage.enrolled.verify_template(obj, template, inventory=True),
            verify_lkg_template=lambda obj, _: stage.enrolled.verify_template(obj, rollback_template),
        )
        if floor != (incumbent["revision"], incumbent["image"]):
            raise ProvisionError("comparison binding requires its admitted enrollment-only Worker rollback")

    def inventory_denied():
        stage.verify_no_inventory(provision, release["worker"]["accountUID"], dns_nodes)

    args = provision, template, release, candidate, helper
    before = stage.worker_snapshot(*args)
    live, runtime = before
    pod, uid = live[2][0]
    if require_stage_pod and (uid != evidence["podUID"] or live[1] != evidence["generation"]):
        raise ProvisionError("active Worker does not match the exact no-grant rollout evidence")
    if usable:
        # Wait for initial acquisition only. One fresh usable sample is enough;
        # no observation window extends across a certificate lifetime.
        deadline = monotonic() + 90
        while True:
            raw = stage.worker_metrics(provision, pod)
            metrics = stage.parse_passive_metrics(raw)
            sample = stage.verify_denied_snapshot(raw, int(clock()), expect_usable=metrics.get("credential_usable") == 1)
            if sample["credentialUsable"]:
                break
            if monotonic() >= deadline:
                raise ProvisionError("staged Worker did not acquire a currently usable credential")
            sleep(min(5, max(0, deadline - monotonic())))
    result = stage.observe_denied_current(*args, rollback, check_inventory_denied=inventory_denied,
                                         expect_usable=usable, clock=clock)
    if stage.worker_snapshot(*args) != before:
        raise ProvisionError("comparison Worker processes changed during the issuer verification")
    return {**result, "runtime": {name: list(state) for name, state in runtime.items()},
            "comparisonRead": False, "checkpointWrite": False, "continuousCredentialRenewal": "skipped"}


def check_issuer_floor(provision, live, previous, forward, predecessor):
    floor = checked_rollback(
        provision, issuer.standby.COMPONENT, live,
        verify_template=lambda obj, _: issuer.active_template(obj, None, **comparison.template_binding(forward)),
        verify_lkg_template=lambda obj, _: issuer.active_template(obj, None, **comparison.template_binding(previous)),
    )
    if floor != (predecessor["revision"], predecessor["image"]):
        raise ProvisionError("comparison issuer rollback differs from its exact predecessor")


def release_manifest(previous, predecessor, original, network, admission, declaration, backend_declaration=None):
    backends, helper = comparison.read_predecessor(predecessor["revision"], previous, original, network, admission)
    release = stage.binding.binding_release(original, admission)
    if backend_declaration is None:
        name = declaration["bindingName"]
        return name, render(previous, release, backends, name=name, image=declaration["workerImage"]), (), None

    # An added backend must not remove the existing comparison recipient or
    # widen its Worker privileges. Prove the active binding independently of
    # the commit selecting the next batch.
    indexed = comparison.resource_index(previous)
    origin = indexed["ConfigMap", declaration["bindingName"]]
    prior, active = comparison.binding_source(previous)
    worker = issuer.binding_map(release)["bindings"][0]
    worker = {**worker, "image": declaration["workerImage"], "rollbackImage": worker["image"]}
    for raw in (origin["data"]["bindings.json"], active):
        if json.loads(raw)["bindings"][0] != worker:
            raise ProvisionError("backend extension must preserve the admitted Worker and enrollment rollback")

    name, renewer, complete = comparison.load_declaration(backend_declaration)
    if name is None:
        anchor = predecessor["revision"]
        if prior is None:
            anchor = comparison.git_json(anchor, issuer.BASE / comparison.DECLARATION)["anchorRevision"]
        if backend_declaration["anchorRevision"] != anchor:
            raise ProvisionError("issuer snapshot must retain the exact original rollback anchor")
    if renewer != helper:
        raise ProvisionError("backend extension must preserve the admitted renewer image")
    rotation = backend_declaration.get("rotation")
    forward = comparison.add_backends(previous, network, binding_name=name, backends=complete, retained=backends,
                                      rotation=rotation)
    targets = ([comparison.validate_rotation(rotation, backends, complete)] if rotation else
               [entry for entry in complete if entry not in backends])
    return name, forward, targets, renewer


def verify_stage_inputs(revision, directory, read, *, installed, git_json=None):
    # The release monitor proves which Worker is installed. A later request
    # may advance attempt metadata without replacing that verified workload.
    for filename in ("resources.json", "enrollment-only.json", "comparison-stage.json", "intent.json"):
        path = directory / filename
        expected, current = (git_json or comparison.git_json)(revision, path), read(path)
        if installed and filename == "comparison-stage.json":
            if type(current.get("attempt")) is not int or type(expected.get("attempt")) is not int or current["attempt"] < expected["attempt"]:
                raise ProvisionError("staged Worker attempt regressed")
            current = {**current, "attempt": expected["attempt"]}
        if installed and filename == "intent.json" and current != expected:
            if (current.get("component") != "observation-worker" or current.get("expectedPreviousPresent") is not True
                    or current.get("rollback") != "previous-git-lkg" or current.get("generation", 0) <= expected["generation"]
                    or any(current.get(key) != revision for key in ("expectedPreviousManifestSha", "expectedPreviousConfigSha",
                                                                   "expectedPreviousOciRevision"))
                    or current.get("expectedPreviousImageDigest") != installed.split("@")[-1]):
                raise ProvisionError("newer Worker intent does not identify the installed release")
            continue
        if expected != current:
            raise ProvisionError("staged Observation Worker inputs changed after the declared rollout")


def installed_server(provision, workload, pod, binding, registry):
    """Bind the exact Pod and its controller to one terminal component receipt."""
    components = [entry["id"] for entry in registry["components"]
                  if all(entry.get("workload", {}).get(k) == binding[k]
                         for k in ("namespace", "kind", "name", "container"))]
    if len(components) != 1:
        raise ProvisionError("diagnostic server lacks a unique registered component")
    meta = workload["metadata"]
    revision = meta["annotations"]["fugue.pro/production-config-sha"]
    receipt = verified_artifact(provision, components[0], revision, binding["image"], binding=binding)
    proof = dict(name=binding["name"], generation=meta["generation"], revision=revision,
                 receiptDigest=receipt["receiptDigest"], planDigest=receipt["planDigest"])
    comparison.verify_rotation_release(proof, binding, workload, [pod], {"podUIDs": [pod["metadata"]["uid"]]})
    return proof


def ordinary_front(provision, target, backends, registry):
    """A single-container Front has no server identity. It still needs positive release evidence."""
    snapshot = serving.observe_admission_gap(provision, target)
    name = snapshot["daemonSet"]
    if snapshot["diagnosticRenewerPresent"] or any(
            b["uid"] == snapshot["daemonSetUID"] or b["name"] == name for b, _ in backends):
        raise ProvisionError("a diagnostic Front cannot be treated as unenrolled")
    pod = provision.get("pod", snapshot["pod"])
    workload = provision.get("daemonset", name)
    if (pod["metadata"]["uid"] != snapshot["podUID"]
            or pod["metadata"]["resourceVersion"] != snapshot["podResourceVersion"]
            or workload["metadata"]["uid"] != snapshot["daemonSetUID"]
            or workload["metadata"]["generation"] != snapshot["daemonSetGeneration"]):
        raise ProvisionError("unenrolled Front changed during verification")
    for obj in (pod, workload["spec"]["template"]):
        verify_token_free_front(obj["spec"], "default")
        if any(all(obj["metadata"]["labels"].get(k) == v for k, v in selector["matchLabels"].items())
               for _, selector in backends):
            raise ProvisionError("unenrolled Front overlaps a diagnostic selector")
    binding = dict(namespace=provision.config["namespace"], kind="DaemonSet", name=name,
                   container="edge-front", image=snapshot["image"])
    snapshot["release"] = installed_server(provision, workload, pod, binding, registry)
    return snapshot


def standby_dns_inventory(provision, backends, additions, helper, dns_nodes):
    """Account for every active Service while enrolling isolated DNS servers only.

    Comparison still requires full diagnostic admission via ready_fleet.
    """
    registry = json.loads(Path("deploy/releases/components.json").read_text())
    with serving.stable_reference(provision) as (primary, reference):
        targets, gaps = serving.resolve_targets(provision, primary, reference, backends, approved_dns_nodes=dns_nodes)
        if any(count or target.role != "front" for target, count in gaps):
            raise ProvisionError("ambiguous admission or missing serving DNS identity")
        ordinary = [ordinary_front(provision, target, backends, registry) for target, _ in gaps]
        fleet = serving.observe(provision, targets)
    pods = json.loads(provision.kube("get", "pods", "-o", "json"))
    services = json.loads(provision.kube("get", "services", "-o", "json"))
    slices = json.loads(provision.kube("get", "endpointslices", "-A", "-o", "json"))
    if any(x.get("metadata", {}).get("continue") for x in (pods, services, slices)):
        raise ProvisionError("incomplete DNS standby isolation inventory")
    isolated = {}
    for binding, _ in additions:
        if binding["role"] != "dns" or any(p.workload_uid == binding["uid"] for p in fleet["dns"]):
            raise ProvisionError("only isolated DNS servers may use standby admission")
        name = binding["name"]
        workload = provision.get("daemonset", name)
        owner = {"workload": name, "workloadUID": binding["uid"]}
        candidates = [p for p in pods["items"] if standby_dns.owned(p, owner)]
        if len(candidates) != 1:
            raise ProvisionError("standby DNS requires one exact Pod")
        pod = candidates[0]
        config = dict(namespace=binding["namespace"], workload=name, workloadUID=binding["uid"],
                      generation=workload["metadata"]["generation"], image=binding["image"], podUID=pod["metadata"]["uid"])
        isolated[name] = standby_dns.verify(config, workload, pods["items"], services["items"], slices["items"],
                                             diagnostic_renewer_image=helper)
        isolated[name]["release"] = installed_server(provision, workload, pod, binding, registry)
    return fleet, {"ordinaryFronts": ordinary, "isolatedDNS": isolated}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("render", "validate", "preflight", "verify"))
    parser.add_argument("--rollback-manifest", required=True)
    parser.add_argument("--stage-receipt")
    parser.add_argument("--stage-result")
    parser.add_argument("--before")
    parser.add_argument("--receipt")
    parser.add_argument("--revision")
    parser.add_argument("--extend-backends", action="store_true")
    args = parser.parse_args()

    def read(path):
        return json.loads(Path(path).read_text())

    try:
        base, worker_dir = issuer.BASE, Path("deploy/releases/observation-worker")
        previous, predecessor = read(args.rollback_manifest), issuer.standby_predecessor(read(base / "intent.json"))
        original = gate.load_declaration(read(base / "enrollment-observation.json"))
        network = issuer.load_network(read(base / "enrollment-network.json"))
        initial_admission = stage.binding.load_declaration(read(base / "worker-binding-v2.json"))
        if stage.binding.requires_continuous_renewal(initial_admission):
            raise ProvisionError("comparison issuer release must preserve the recorded renewal decision")
        declaration = load_declaration(read(base / DECLARATION))
        prior_name = comparison.mounted_binding(previous)
        backend_declaration = read(base / comparison.DECLARATION) if args.extend_backends else None
        name, forward, extended, server_helper = release_manifest(
            previous, predecessor, original, network, initial_admission, declaration, backend_declaration)
        if args.mode == "render":
            print(json.dumps(forward, separators=(",", ":")))
            return
        if forward != read(base / "resources.json"):
            raise ProvisionError("comparison issuer release exceeds the exact Worker binding change")
        enrolled_revision = initial_admission["workerRevision"]
        worker_resources = worker_dir / "resources.json"
        stage_config = worker_dir / "comparison-stage.json"
        revision = declaration["workerRevision"]
        verify_stage_inputs(revision, worker_dir, read,
                            installed=declaration["workerImage"] if args.extend_backends else None)
        helper = read(worker_dir / "enrollment-only.json")["issuerImage"]
        release, incumbent, rollback_template, template = stage.staging_inputs(
            comparison.git_json(original["worker"]["revision"], worker_resources),
            comparison.git_json(enrolled_revision, worker_resources), read(worker_resources), original, initial_admission, helper)
        dns_nodes = read(stage_config)["dnsNodes"]
        if args.mode == "validate":
            return
        evidence = read(args.stage_result)
        provision = issuer.EnrollmentProvision(read(worker_dir / "database.json"))
        receipt = (verified_artifact(provision, "observation-worker", revision, declaration["workerImage"])
                   if args.extend_backends else read(args.stage_receipt))
        candidate = staged_target(declaration, receipt, evidence, incumbent)
        worker_inputs = dict(template=template, rollback_template=rollback_template, release=release,
                             candidate=candidate, incumbent=incumbent, helper=helper, dns_nodes=dns_nodes,
                             evidence=evidence, require_stage_pod=not args.extend_backends)

        def issuer_snapshot(manifest, binding_name, workload):
            return comparison.hydrate_live(provision, previous, manifest, original, network, initial_admission,
                                           binding_name, workload)

        def backend_snapshot():
            if not extended:
                return None
            rotation = backend_declaration.get("rotation")
            if rotation:
                return comparison.observe_backends(provision, original, extended, server_helper, rotation=rotation)
            _, _, complete = comparison.load_declaration(backend_declaration)
            evidence = {}
            if all(binding["role"] == "dns" for binding, _ in extended):
                fleet, evidence = standby_dns_inventory(provision, complete, extended, server_helper, dns_nodes)
            else:
                _, fleet = serving.ready_fleet(provision, complete, approved_dns_nodes=dns_nodes)
            verified = comparison.observe_serving_backends(provision, original, complete, server_helper, fleet,
                                                          additions=extended)
            # EndpointSlice version pairs are tuples in memory and arrays in CI artifacts.
            # Use the same representation for both sides of the delivery check.
            return json.loads(json.dumps({"selected": fleet, "verified": verified, **evidence}))

        backends = backend_snapshot()
        if args.mode == "preflight":
            live = issuer_snapshot(previous, prior_name, predecessor)
            worker = observe_worker(provision, **worker_inputs, usable=args.extend_backends)
            if name is not None and provision.get("configmap", name, optional=True) is not None:
                raise ProvisionError("comparison binding exists outside the checked predecessor")
            if issuer_snapshot(previous, prior_name, predecessor) != live:
                raise ProvisionError("issuer changed while gathering the comparison admission baseline")
        else:
            before = read(args.before)
            if before.get("backends") != backends:
                raise ProvisionError("diagnostic backends changed during issuer delivery")
            delivered = issuer.standby.exact_component(read(args.receipt), args.revision)
            live = issuer_snapshot(forward, name, delivered)
            verify_issuer_replacement(before["issuer"], live, name)
            check_issuer_floor(provision, delivered, previous, forward, predecessor)
            worker = observe_worker(provision, **worker_inputs, usable=True)
            if any(worker[key] != before["worker"][key] for key in ("podUID", "generation", "revision", "runtime")):
                raise ProvisionError("issuer release changed the exact staged Worker process")
            if issuer_snapshot(forward, name, delivered) != live:
                raise ProvisionError("issuer changed after verifying current credential availability")
            check_issuer_floor(provision, delivered, previous, forward, predecessor)

        if extended and backend_snapshot() != backends:
            raise ProvisionError("diagnostic backends changed while verifying the issuer")
        result = {"issuer": live, "worker": worker, "passiveASNOwner": "api",
                  "continuousRenewalObservation": "skipped"}
        if extended:
            result["backends"] = backends
        print(json.dumps(result, sort_keys=True))
    except ProvisionError as exc:
        parser.exit(1, f"Passive ASN comparison issuer release stopped: {exc}\n")
    except (KeyError, TypeError, ValueError, OSError, AttributeError, StopIteration, subprocess.SubprocessError):
        parser.exit(1, "Passive ASN comparison issuer evidence is missing or malformed\n")


if __name__ == "__main__":
    main()
