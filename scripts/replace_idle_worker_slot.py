"""Free one idle fixed Worker slot for a verified declarative release."""
import argparse
import copy
import hashlib
import json
import signal
import subprocess
import sys
import time
from contextlib import closing
from pathlib import Path

from scripts import front_connection_witness as connection
from scripts.node_worker_handoff import require_drain_count, socket_target
from scripts import observe_front_candidate as front
from scripts import reconcile_front_probe_transport as kube
from scripts import retire_edge_workloads as retirement_policy
from scripts import retire_front_hostport as parking
from scripts import run_node_worker_handoff as handoff

ANNOTATION = "transport.fugue.dev/idle-worker-replacement"
INSTALLATION = "fugue.pro/idle-slot"
PORTS = ((18080, 18443), (28080, 28443))
require = handoff.require


def validate(c):
    retired = isinstance(c, dict) and "retirement" in c
    drained = isinstance(c, dict) and "drainedHandoff" in c
    unprepared = isinstance(c, dict) and "unpreparedInstallation" in c
    expired = isinstance(c, dict) and "expiredInstallation" in c
    unselected = isinstance(c, dict) and "unselectedInstallation" in c
    handoff.fields(c, "schema namespace group node nodeUID old peers active front probeIngress next host"
                   + (" retirement" if retired else "") + (" slot" if isinstance(c, dict) and "slot" in c else "")
                   + (" drainedHandoff" if drained else "")
                   + (" unpreparedInstallation" if unprepared else "")
                   + (" expiredInstallation" if expired else "")
                   + (" unselectedInstallation" if unselected else "")
                   + (" priorExclusions" if isinstance(c, dict) and "priorExclusions" in c else "")
                   + (" overlapPredecessor" if isinstance(c, dict) and "overlapPredecessor" in c else ""))
    require("overlapPredecessor" not in c or (c["overlapPredecessor"] is True and (retired or unprepared)),
            "overlap preparation requires a retired or never activated slot")
    vacant = retired and c["retirement"].get("vacant") is True
    handoff.fields(c["old"], "controller controllerUID generation templateDigest" + ("" if vacant else " podUID"))
    handoff.fields(c["active"], "podUID source imageDigest generation")
    handoff.fields(c["front"], "service uid generation address source imageDigest podUID")
    handoff.fields(c["probeIngress"], "service uid generation port")
    handoff.fields(c["next"], "component controller")
    require(c["schema"] == "fugue.idle-fixed-worker-replacement/v1" and
            all(handoff.matches(handoff.NAME, c[k]) for k in ("namespace", "group", "node")) and
            handoff.matches(handoff.NAME, c["old"]["controller"]) and
            handoff.matches(handoff.NAME, c["next"]["component"]) and c["next"]["component"].startswith("edge-worker-") and
            c["next"]["controller"] == "fugue-" + c["next"]["component"] and c["next"]["controller"] != c["old"]["controller"],
            "exact, distinct fixed Worker controllers required")
    if unprepared or expired or unselected:
        require(sum((unprepared, expired, unselected)) == 1, "conflicting installation history")
        proof = installation(c)
        pinned_record = unselected or unprepared and "caddyDigest" in proof
        handoff.fields(proof, "component declarationDigest source imageDigest releasePlanDigest" +
                       (" journalDigest archiveUID resultUID releaseDigest caddyDigest" if expired else "") +
                       (" process recordDigest recordUID releaseDigest caddyDigest" if pinned_record else ""))
        if pinned_record:
            require(all(handoff.matches(handoff.DIGEST, proof[k]) for k in ("process", "recordDigest", "releaseDigest", "caddyDigest"))
                    and handoff.matches(handoff.UID, proof["recordUID"]), "installation requires exact release and process")
        if expired:
            require(all(handoff.matches(handoff.DIGEST, proof[k]) for k in ("journalDigest", "releaseDigest", "caddyDigest"))
                    and all(handoff.matches(handoff.UID, proof[k]) for k in ("archiveUID", "resultUID")),
                    "expired preparation requires exact Guardian records and both images")
        require(not drained and not retired, "installation history conflicts with prior handoff")
        validate_installation(c, proof)
    if drained:
        require(not retired and "slot" in c, "drain evidence requires one explicit, still installed slot")
        proof = c["drainedHandoff"]
        isolated = "installation" in proof
        changed = "drainFrontUID" in proof
        handoff.fields(proof, "journalDigest archiveUID drainUID resultUID" + (" installation" if isolated else "")
                       + (" drainFrontUID" if changed else ""))
        if changed:
            require(isolated and handoff.matches(handoff.UID, proof["drainFrontUID"])
                    and proof["drainFrontUID"] != c["front"]["podUID"], "distinct original drain Front required")
        validate_history(proof)
        if isolated:
            handoff.fields(proof["installation"], "component declarationDigest source imageDigest releasePlanDigest")
            validate_installation(c, proof["installation"])
    elif vacant:
        proof = c["retirement"]
        handoff.fields(proof, "declarationDigest journalDigest archiveUID drainUID resultUID drainedOverlap vacant")
        handoff.fields(proof["drainedOverlap"], "podUID")
        validate_history(proof)
        require("slot" in c and not c.get("overlapPredecessor") and not c["peers"] and
                handoff.matches(handoff.DIGEST, proof["declarationDigest"]) and
                handoff.matches(handoff.UID, proof["drainedOverlap"]["podUID"]) and
                proof["drainedOverlap"]["podUID"] != c["active"]["podUID"],
                "only an empty group slot with a distinct, retained overlap may be bootstrapped")
    elif retired and "declarationDigest" in c["retirement"]:
        proof = c["retirement"]
        has_overlap = "drainedOverlap" in proof
        handoff.fields(proof, "declarationDigest journalDigest archiveUID drainUID resultUID" +
                       (" drainedOverlap" if has_overlap else ""))
        if has_overlap:
            overlap = proof["drainedOverlap"]
            handoff.fields(overlap, "podUID retiredJournalDigest retiredArchiveUID retiredResultUID")
            require("slot" in c and not c.get("overlapPredecessor") and
                    handoff.matches(handoff.DIGEST, overlap["retiredJournalDigest"]) and
                    overlap["retiredJournalDigest"] != proof["journalDigest"] and
                    all(handoff.matches(handoff.UID, overlap[k]) for k in ("podUID", "retiredArchiveUID", "retiredResultUID")) and
                    len({overlap["podUID"], c["old"]["podUID"], c["active"]["podUID"]}) == 3,
                    "drained overlap must be distinct from the parked and serving Workers")
        require(handoff.matches(handoff.DIGEST, proof["declarationDigest"]), "exact retirement declaration required")
        validate_history(proof)
    elif retired:
        handoff.fields(c["retirement"], "journalDigest receiptUID" +
                       (" controllerPeers" if "controllerPeers" in c["retirement"] else ""))
        require(handoff.matches(handoff.DIGEST, c["retirement"]["journalDigest"]) and
                handoff.matches(handoff.UID, c["retirement"]["receiptUID"]), "exact Guardian retirement receipt required")
        controller_peers = c["retirement"].get("controllerPeers", {})
        require(isinstance(controller_peers, dict) and set(controller_peers) <= set(c["peers"]) and
                all(handoff.matches(handoff.UID, uid) for uid in controller_peers.values()),
                "shared retired controller must pin every retained peer")
    require(c.get("slot", "a") in ("a", "b") and ("slot" not in c or retired or drained or installation(c) is not None),
            "an explicit slot requires retirement or verified drain evidence")
    require(c["probeIngress"]["port"] == 15443 and isinstance(c["peers"], dict)
            and all(handoff.matches(handoff.NAME, node) for node in c["peers"]) and c["node"] not in c["peers"],
            "independent probe and exact peer roster required")
    if "priorExclusions" in c:
        prior = c["priorExclusions"]
        require(not retired and isinstance(prior, list) and prior and all(handoff.matches(handoff.NAME, node) for node in prior)
                and len(set(prior)) == len(prior) and c["node"] not in prior and not set(prior).intersection(c["peers"]),
                "prior Worker exclusions must be distinct from all live members")
    for uid in (c["nodeUID"], c["old"]["controllerUID"], c["active"]["podUID"],
                *([] if vacant else [c["old"]["podUID"]]),
                c["front"]["uid"], c["front"]["podUID"], c["probeIngress"]["uid"], *c["peers"].values()):
        require(handoff.matches(handoff.UID, uid), "exact object UID required")
    return c


def validate_installation(c, proof):
    require(not c["peers"] and "priorExclusions" not in c and
            "slot" in c and handoff.matches(handoff.NAME, proof["component"]) and
            proof["component"].startswith("edge-worker-") and c["old"]["controller"] == "fugue-" + proof["component"] and
            c["old"]["generation"] == 1 and handoff.matches(handoff.SHA, proof["source"]) and
            all(handoff.matches(handoff.DIGEST, proof[k]) for k in ("declarationDigest", "imageDigest", "releasePlanDigest")),
            "idle Worker must be the unchanged first installation of an isolated controller")


def installation(c):
    return c.get("unpreparedInstallation", c.get("expiredInstallation", c.get("unselectedInstallation")))


def isolated_predecessor(c):
    # A drained Worker still belongs to its original node-scoped install.
    # Only never-selected installations use pre-cutover preparation checks.
    return c.get("drainedHandoff", {}).get("installation") or installation(c)


def slot_ports(slot):
    require(slot in ("a", "b"), "unknown fixed Worker slot")
    return PORTS[0 if slot == "a" else 1]


def validate_history(proof):
    require(handoff.matches(handoff.DIGEST, proof["journalDigest"])
            and all(handoff.matches(handoff.UID, proof[key]) for key in ("archiveUID", "drainUID", "resultUID")),
            "exact verified handoff records required")


def guardian_record(c, cluster, digest, name, kind, field, uid):
    resource = cluster.get("configmap", "fugue-node-worker-" + name + "-" + digest[7:39])
    meta = resource["metadata"]
    labels = meta["labels"]
    require(meta["namespace"] == c["namespace"] and meta["uid"] == uid and meta.get("resourceVersion") and
            not meta.get("deletionTimestamp") and resource.get("immutable") is True and not resource.get("binaryData") and
            labels.get("app.kubernetes.io/managed-by") == "fugue-release-guardian" and
            labels.get("fugue.pro/authority-kind") == kind and labels.get("fugue.pro/group") == c["group"] and
            set(resource["data"]) == {field}, "missing or foreign immutable handoff evidence")
    return json.loads(resource["data"][field])


def guardian_outcome(c, cluster, digest, archive_uid, result_uid):
    journal = guardian_record(c, cluster, digest, "archive", "node-worker-archive", "journal.json", archive_uid)
    result = guardian_record(c, cluster, digest, "result", "node-worker-result", "result.json", result_uid)
    require(journal["schema"] == "edge-node-worker-advance/v1" and journal["digest"] == digest and
            journal["recipient"]["node"] == c["node"] and journal["recipient"]["group"] == c["group"] and
            journal["node_uid"] == c["nodeUID"] and journal["service_uid"] == c["front"]["uid"] and
            journal["probe_service_uid"] == c["probeIngress"]["uid"] and
            result["schema"] == "edge-node-worker-result/v1" and result["journal_digest"] == digest,
            "handoff evidence differs from the declared node and ingress")
    return journal, result


def handoff_records(c, cluster, digest, archive_uid, result_uid):
    journal, result = guardian_outcome(c, cluster, digest, archive_uid, result_uid)
    require(result["outcome"] == "verified" and
            result["activation"]["generation"] == journal["expected"]["generation"] + 1,
            "handoff archive or verified result differs from the declared node and ingress")
    return journal, result


def drained_records(c, cluster, proof):
    digest = proof["journalDigest"]
    journal, result = handoff_records(c, cluster, digest, proof["archiveUID"], proof["resultUID"])
    drain = guardian_record(c, cluster, digest, "front-drained", "node-worker-front-drain", "drain.json", proof["drainUID"])
    activation = result["activation"]
    require(drain["schema"] == "edge-node-worker-front-drain/v1" and drain["journal_digest"] == digest and
            drain["front_uid"] == journal["recipient"]["pod_uid"] and drain["generation"] == activation["generation"],
            "completed drain does not match the verified activation")
    require_drain_count(result, drain)
    return journal, activation


def require_prior_worker(c, journal, uid, template):
    prior = journal["expected"]
    edge = handoff.one([v for v in template["spec"]["containers"] if v["name"] == "edge"], "retired Worker")
    require(journal["predecessor_worker_uid"] == uid and prior["active_slot"] == c.get("slot", "a") and
            prior["worker_source_commit"] == template["metadata"]["annotations"]["fugue.pro/source-commit"] and
            edge["image"].endswith("@" + prior["worker_image_digest"]), "archive does not bind the retired Worker")


def require_handoff_history(c, ds, cluster, proof, *, overlap=None):
    journal, activation = drained_records(c, cluster, proof)
    active = c["active"]
    require(journal["candidate_worker_uid"] == active["podUID"] and activation["generation"] == active["generation"] and
            activation["worker_source_commit"] == active["source"] and activation["worker_image_digest"] == active["imageDigest"],
            "verified activation and completed drain do not match the serving Worker")
    if "installation" in proof:
        installed = proof["installation"]
        require(journal["expected"]["worker_source_commit"] == installed["source"] and
                journal["expected"]["worker_image_digest"] == installed["imageDigest"],
                "handoff does not bind the pinned isolated installation")
    if overlap is None:
        require("drainedOverlap" not in proof, "missing retained overlap process")
        require_prior_worker(c, journal, c["old"]["podUID"], ds["spec"]["template"])
    else:
        # The fixed listener was retired before the overlap was installed.
        # Its release is not the process the Front just drained.
        history = proof["drainedOverlap"]
        if proof.get("vacant"):
            require_prior_worker(c, journal, history["podUID"], overlap)
            return journal, activation
        previous, retired = handoff_records(c, cluster, history["retiredJournalDigest"],
                                            history["retiredArchiveUID"], history["retiredResultUID"])
        require_prior_worker(c, previous, c["old"]["podUID"], ds["spec"]["template"])
        require(retired["activation"]["generation"] < journal["expected"]["generation"] and
                previous.get("fixed_rotation") is True and not previous.get("overlap_predecessor"),
                "parked fixed listener was not superseded before the overlap")
        require_prior_worker(c, journal, history["podUID"], overlap)
    return journal, activation


def verify_retained_overlap(c, ds, cluster, pod, active_process):
    proof = c["retirement"]
    labels = pod["metadata"]["labels"]
    require(pod["metadata"]["uid"] == proof["drainedOverlap"]["podUID"] and pod["spec"]["nodeName"] == c["node"] and
            labels.get("fugue.io/edge-group-id") == c["group"] and labels.get("fugue.io/edge-slot") == c["slot"] and
            not pod["spec"].get("hostNetwork") and hostports(pod["spec"]) == (38080, 38443),
            "overlap listener identity or location changed")
    journal, activation = require_handoff_history(c, ds, cluster, proof, overlap=pod)
    require(journal.get("fixed_transport") is True and journal.get("overlap_predecessor") is True and
            not journal.get("fixed_rotation") and journal["recipient"]["pod_uid"] == c["front"]["podUID"] and
            activation["active_slot"] == ("b" if c["slot"] == "a" else "a") and
            journal["predecessor_process"] == handoff.worker_process(pod) and journal["candidate_process"] == active_process,
            "overlap or serving process changed since the verified drain")
    prior = journal["expected"]
    handoff.pin_image(pod, "edge", prior["worker_source_commit"], prior["worker_image_digest"])


def verify_static_pair(c, cluster, journal):
    pods = cluster.list("pods", "-n", cluster.ns, "--field-selector", "spec.nodeName=" + c["node"])
    pod = handoff.one([p for p in pods if handoff.obj_uid(p) == c["front"]["podUID"]], "pinned Front")
    server = handoff.one([item for item in pod["spec"]["containers"] if item["name"] == "edge-front"], "pinned Front")
    env = {e["name"]: e.get("value") for e in server["env"]}
    prior, candidate = journal["expected"], journal["candidate"]
    pins = [{"slot": prior["active_slot"], "source": prior["worker_source_commit"], "image": prior["worker_image_digest"]},
            {"slot": candidate["Slot"], "source": candidate["WorkerSourceCommit"], "image": candidate["WorkerImageDigest"]}]
    expected = {"schema": "fugue.worker-transport-fixed/v1", "node": c["node"], "group": c["group"],
                "retained": sorted(pins, key=lambda pin: pin["slot"])}
    require(handoff.obj_uid(pod) == c["front"]["podUID"] and
            json.loads(env["FUGUE_EDGE_FRONT_WORKER_TRANSPORT"]) == expected, "static Worker pins changed")
    for slot in ("a", "b"):
        prefix = "FUGUE_EDGE_FRONT_SLOT_" + slot.upper()
        require(tuple(int(env[prefix + suffix]) for suffix in ("_HTTP_PORT", "_HTTPS_PORT")) == slot_ports(slot)
                and not any(env.get(prefix + suffix) for suffix in ("_HTTP_ADDR", "_HTTPS_ADDR")),
                "fixed Worker ports changed")


def verify_front_rotation(c, journal, activation):
    # A fixed Front can rotate after the Worker drain. Both processes must
    # still serve the exact archived activation on the same physical port.
    # Neither Service selection nor equal generation alone proves this.
    live = handoff.ActiveCluster(c)
    pods = live.pods(node=c["node"])
    fronts = [p for p in pods if p["metadata"]["labels"].get("fugue.io/edge-group-id") == c["group"]
              and any(i["name"] == "edge-front" for i in p["spec"]["containers"])]
    previous = journal["recipient"]["pod_uid"]
    current = c["front"]["podUID"]
    require(journal.get("fixed_rotation") is True and previous != current and len(fronts) == 2
            and {handoff.obj_uid(p) for p in fronts} == {previous, current}, "retained Front pair changed")
    target = socket_target(c["front"]["address"], slot_ports(activation["active_slot"])[1])
    for pod in fronts:
        require(handoff.process(pod, "edge-front")["ready"], "retained Front is not ready")
        if handoff.obj_uid(pod) == previous:
            require(front.node_worker_recipient(c, pod) == journal["recipient"], "original drain recipient changed")
        else:
            handoff.pin_image(pod, "edge-front", c["front"]["source"], c["front"]["imageDigest"])
        require(front.state(live.profile, pod) == activation
                and handoff.peer_serving_identity(c["namespace"], pod, physical=True).get("https_target") == target,
                "retained Front activation or physical destination changed")


def verify_drained_handoff(c, ds, cluster, pod, active_process):
    # A completed handoff proves a past drain, never current idleness. Both
    # processes must still match it, then the live socket checks must pass.
    journal, activation = require_handoff_history(c, ds, cluster, c["drainedHandoff"])
    # A static fixed Front already binds both physical ports. It may
    # release the prior process after a verified drain only when the exact
    # original single-node installation is still independently proven.
    pinned = "installation" in c["drainedHandoff"] and not journal.get("fixed_rotation")
    if pinned:
        verify_static_pair(c, cluster, journal)
    proof = c["drainedHandoff"]
    if "drainFrontUID" in proof:
        require(proof["drainFrontUID"] == journal["recipient"]["pod_uid"], "drain Front differs from archive")
        verify_front_rotation(c, journal, activation)
    require(journal.get("fixed_transport") is True and (journal.get("fixed_rotation") is True or pinned)
            and not journal.get("overlap_predecessor")
            and journal["recipient"]["pod_uid"] == proof.get("drainFrontUID", c["front"]["podUID"])
            and activation["active_slot"] == ("b" if c["slot"] == "a" else "a")
            and journal["candidate_process"] == active_process, "serving process changed since the fixed handoff")
    if pod is None:
        return
    labels = pod["metadata"]["labels"]
    require(labels.get("fugue.io/edge-slot") == c["slot"] and labels.get("fugue.io/edge-group-id") == c["group"]
            and owns_fixed_ports(pod["spec"], c["slot"])
            and journal["predecessor_process"] == handoff.worker_process(pod),
            "drained process, group or slot changed after handoff")
    prior = journal["expected"]
    handoff.pin_image(pod, "edge", prior["worker_source_commit"], prior["worker_image_digest"])


def require_parked_workload(c, ds, declaration):
    old, slot, node = c["old"], c.get("slot", "a"), c["node"]
    policy = retirement_policy.validate(declaration)
    require(retirement_policy.digest(policy) == c["retirement"]["declarationDigest"] and
            policy["namespace"] == c["namespace"] and
            any(w["kind"] == "DaemonSet" and w["name"] == old["controller"] for w in policy["workloads"]) and
            {c["front"]["service"], c["probeIngress"]["service"]} <= set(policy["protectedServices"]),
            "retirement policy does not cover this controller and ingress pair")
    meta, spec, status = ds["metadata"], ds["spec"], ds["status"]
    template = spec["template"]
    labels, pod = template["metadata"]["labels"], template["spec"]
    require(ds["kind"] == "DaemonSet" and retirement_policy.workload_already_retired(ds) and
            retirement_policy.identity(ds)["uid"] == old["controllerUID"] and meta["name"] == old["controller"] and
            meta["namespace"] == c["namespace"] and meta["generation"] == status.get("observedGeneration") == old["generation"] and
            all(status.get(k) == 0 for k in ("desiredNumberScheduled", "currentNumberScheduled", "numberReady", "numberMisscheduled")) and
            spec["updateStrategy"] == {"type": "OnDelete"} and kube.digest(template) == old["templateDigest"] and
            owns_fixed_ports(pod, slot) and
            labels.get("fugue.io/edge-group-id") == c["group"] and labels.get("fugue.io/edge-slot") == slot,
            "retired workload is not the exact empty controller")
    if c["retirement"].get("vacant"):
        require("fugue.io/edge-node" not in labels and not pod.get("affinity") and not c["peers"],
                "vacant workload must be a retired shared controller")
    else:
        require(labels.get("fugue.io/edge-node") == node and pod.get("affinity") == parking.node_affinity(node, "In"),
                "retired workload is not the exact node-local controller")


def require_retired(c, ds, receipt):
    old, retirement, node = c["old"], c["retirement"], c["node"]
    meta, spec, status = ds["metadata"], ds["spec"], ds["status"]
    digest = retirement["journalDigest"]
    name = "fugue-node-worker-retired-" + digest[7:39]
    rm = receipt["metadata"]
    require(rm.get("name") == name and rm.get("namespace") == c["namespace"] and rm.get("uid") == retirement["receiptUID"] and
            rm.get("resourceVersion") and not rm.get("deletionTimestamp") and
            rm.get("labels", {}).get("app.kubernetes.io/managed-by") == "fugue-release-guardian" and
            rm.get("labels", {}).get("fugue.pro/group") == c["group"] and
            rm.get("labels", {}).get("fugue.pro/authority-kind") == "node-worker-retired" and
            receipt.get("immutable") is True and not receipt.get("binaryData") and set(receipt.get("data", {})) == {"retired.json"},
            "inactive slot lacks its exact immutable Guardian receipt")
    raw = receipt["data"]["retired.json"]
    decision = json.loads(raw)
    node_key = hashlib.sha256(node.encode()).hexdigest()[:20]
    require(decision.get("node") == node and decision.get("worker_uid") == old["podUID"] and
            decision.get("plan") == {"schema": "edge-node-worker-retirement/v1", "journal_digest": digest,
                                     "daemonset": old["controller"], "daemonset_uid": old["controllerUID"],
                                     "generation": old["generation"] - 1} and
            meta.get("annotations", {}).get("fugue.pro/worker-retired-" + node_key) == raw and
            decision.get("outcome") in ("empty", "deadline"),
            "retirement receipt does not bind the old controller, worker and node")
    template = spec["template"]
    original = handoff.remove_target_exclusion(template, node)
    shared = "controllerPeers" in retirement
    survivors = len(retirement.get("controllerPeers", {}))
    slot = c.get("slot", "a")
    original_spec = original["spec"]
    scope = (not original_spec.get("nodeSelector", {}).get("kubernetes.io/hostname") if shared else
             original_spec.get("nodeSelector", {}).get("kubernetes.io/hostname") == node and
             original_spec.get("affinity") == parking.node_affinity(node, "In"))
    require(meta.get("uid") == old["controllerUID"] and meta.get("name") == old["controller"] and
            meta.get("namespace") == c["namespace"] and not meta.get("deletionTimestamp") and
            meta.get("generation") == status.get("observedGeneration") == old["generation"] and
            all(status.get(k, 0) == survivors for k in ("desiredNumberScheduled", "currentNumberScheduled", "numberReady")) and
            status.get("numberMisscheduled", 0) == 0 and scope and
            spec["updateStrategy"] == {"type": "OnDelete"} and kube.digest(template) == old["templateDigest"] and
            not template["spec"].get("hostNetwork") and hostports(template["spec"]) == slot_ports(slot) and
            template["metadata"]["labels"].get("fugue.io/edge-slot") == slot and
            template["metadata"]["labels"].get("fugue.io/edge-group-id") == c["group"],
            "retired controller no longer matches its exact single-node exclusion")


def installation_bytes(c, proof):
    component = proof["component"]
    if not component.startswith("edge-worker-fleet-"):
        path = Path("deploy/releases") / component / "idle-slot.json"
        require(path.is_file() and not path.is_symlink(), "original installation declaration missing")
        return path.read_bytes()
    # Generated installations have no Git path. Recover the original bytes
    # from the immutable forward record and bind them to the exact plan.
    cluster = parking.Cluster(c)
    pointer = cluster.get("configmap", "fugue-release-monitor-" + component)
    state = json.loads(pointer["data"]["state.json"])
    record = cluster.get("configmap", pointer["data"]["recordName"])
    data = record["data"]
    summary = json.loads(data["record.json"])
    plan = json.loads(data["release-plan.json"])
    release = handoff.one([r for r in plan["releases"] if r["component"] == component], "installed release")
    ds = handoff.one([r for r in json.loads(data["forward.json"])["items"] if r["kind"] == "DaemonSet"], "installed Worker")
    raw = ds["metadata"]["annotations"][INSTALLATION].encode()
    require(record.get("immutable") is True and not record["metadata"].get("deletionTimestamp")
            and not state.get("rollbackStatus") and state["consecutiveFailures"] == 0
            and state["component"] == summary["component"] == component
            and state["recordDigest"] == summary["recordDigest"]
            and summary["configSha"] == proof["source"]
            and plan["planDigest"] == summary["releasePlanDigest"] == proof["releasePlanDigest"]
            and ds["metadata"]["name"] == c["old"]["controller"]
            and release["workerTarget"]["idleSlotDigest"] == handoff.sha(raw),
            "generated Worker no longer matches its verified installation")
    return raw


def previous_installation(c, proof):
    previous = json.loads(installation_bytes(c, proof))
    # Only an archived, verified handoff may have changed activation since
    # this installation. The v1 declaration omitted the original A slot.
    pinned = ["namespace", "node", "group", "nodeUID"]
    if "drainedHandoff" not in c:
        pinned.extend(["active", "front", "probeIngress", "slot", "overlapPredecessor"])
    require(kube.digest(previous) == proof["declarationDigest"] and
            previous["next"] == {"component": proof["component"], "controller": c["old"]["controller"]} and
            previous.get("slot", "a") == c["slot"] and all(previous.get(k) == c.get(k) for k in pinned),
            "installed predecessor was not admitted against this exact serving identity")
    return previous


def worker_component(c, registry):
    worker = handoff.one([entry["worker"] for entry in registry["groups"] if entry["groupId"] == c["group"]], "Worker group")
    transition = worker["transition"]["edgeGroupAB"]
    require(transition["groupId"] == c["group"] and worker["workload"]["namespace"] == c["namespace"]
            and worker["concurrency"] == "fugue-production-" + worker["id"] and worker["id"] != c["next"]["component"],
            "Worker group release lease differs from the declared target")
    proof = isolated_predecessor(c)
    if proof is not None:
        previous_installation(c, proof)
    elif "retirement" not in c or c["retirement"].get("vacant"):
        key = "workerAName" if c.get("slot", "a") == "a" else "workerBName"
        require(transition[key] == c["old"]["controller"], "old controller differs from the group slot declaration")
    return worker["id"]


def parked_patch(c, ds):
    meta, spec, old = ds["metadata"], ds["spec"], c["old"]
    require(meta["uid"] == old["controllerUID"] and meta["name"] == old["controller"] and
            not meta.get("deletionTimestamp") and spec["updateStrategy"] == {"type": "OnDelete"},
            "old Worker must be the exact OnDelete controller")
    template = copy.deepcopy(spec["template"])
    pod_spec = template["spec"]
    require(owns_fixed_ports(pod_spec, c.get("slot", "a")),
            "old Worker no longer owns the declared slot ports")
    annotations = meta.get("annotations", {})
    prior = c.get("priorExclusions", [])
    key = ANNOTATION + "-" + hashlib.sha256(c["node"].encode()).hexdigest()[:20] if prior else ANNOTATION
    recorded = annotations.get(key)
    affinity = parking.exclusion_affinity([*prior, c["node"]])
    baseline = parking.exclusion_affinity(prior) if prior else None
    proof = isolated_predecessor(c)
    if proof is not None:
        baseline = parking.node_affinity(c["node"], "In")
        labels = template["metadata"]["labels"]
        require(meta["namespace"] == c["namespace"] and
                annotations.get("fugue.pro/production-config-sha") == proof["source"] and
                annotations.get("fugue.pro/release-plan-digest") == proof["releasePlanDigest"] and
                pod_spec["nodeSelector"].get("kubernetes.io/hostname") == c["node"] and
                labels.get("fugue.io/edge-group-id") == c["group"] and labels.get("fugue.io/edge-slot") == c["slot"] and
                labels.get("app.kubernetes.io/component") == proof["component"],
                "single-node installation changed")
    if recorded is not None:
        require(recorded == kube.digest(c) and meta["generation"] == old["generation"] + 1 and pod_spec.get("affinity") == affinity,
                "existing node exclusion was not made by this declaration")
        if baseline:
            pod_spec["affinity"] = baseline
        else:
            pod_spec.pop("affinity")
    else:
        require(meta["generation"] == old["generation"] and pod_spec.get("affinity") == baseline,
                "shared Worker generation or affinity changed")
    require(kube.digest(template) == old["templateDigest"], "shared Worker template changed")
    if recorded is not None:
        return []
    return [
        {"op": "test", "path": "/metadata/uid", "value": meta["uid"]},
        {"op": "test", "path": "/metadata/resourceVersion", "value": meta["resourceVersion"]},
        {"op": "test", "path": "/spec", "value": spec},
        {"op": "add", "path": "/metadata/annotations", "value": dict(annotations, **{key: kube.digest(c)})},
        {"op": "add", "path": "/spec/template/spec/affinity", "value": affinity},
    ]


def hostports(spec):
    return tuple(sorted(p["hostPort"] for x in spec["containers"] + spec.get("initContainers", [])
                        for p in x.get("ports", []) if p.get("hostPort")))


def owns_fixed_ports(spec, slot):
    if spec.get("hostNetwork") or hostports(spec) != slot_ports(slot):
        return False
    return all(p.get("protocol", "TCP") == "TCP" and p.get("containerPort", p["hostPort"]) == p["hostPort"]
               for container in spec["containers"] + spec.get("initContainers", [])
               for p in container.get("ports", []) if p.get("hostPort"))


def endpoint_targets_worker(endpoint_slices, uid, address):
    return any((ep.get("targetRef") or {}).get("uid") == uid or address in (ep.get("addresses") or [])
               for s in endpoint_slices for ep in (s.get("endpoints") or []))


def require_empty_tcp(raw, slot, *, unprepared=False):
    ports = slot_ports(slot)
    listeners = set()
    require(raw.count("local_address") == 2, "IPv4 and IPv6 socket tables are required")
    for line in raw.splitlines():
        fields = line.split()
        if not fields or fields[0] == "sl":
            continue
        require(len(fields) >= 4 and ":" in fields[1], "invalid slot socket inventory")
        port = int(fields[1].rsplit(":", 1)[1], 16)
        if port in ports:
            require(not unprepared, "never prepared Worker has a listener or connection")
            require(fields[3] in ("0A", "06"), "idle Worker still has an established or in-flight connection")
            if fields[3] == "0A":
                listeners.add(port)
    require(unprepared or listeners == set(ports), "missing fixed Worker listeners")


def require_unprepared(c, pod, state, preparation, bindings, cluster=None, tool=None):
    # A fixed candidate installed after the last activation never owned a
    # listener. A previous handoff's drain is not evidence about this Pod.
    proof = c["unpreparedInstallation"]
    uid = pod["metadata"]["uid"]
    installed = front.timestamp(pod["metadata"]["creationTimestamp"])
    require(state["generation"] == c["active"]["generation"] and state["active_slot"] != c["slot"] and
            front.timestamp(state["updated_at"]) < installed and
            preparation["schema"] == "edge-worker-publication-preparation/v1" and
            preparation["previous"]["generation"] + 1 == state["generation"] and
            preparation["previous"]["edge_group_id"] == c["group"] and preparation["target_slot"] == state["active_slot"] and
            all(preparation[k] == state[k] for k in ("worker_source_commit", "worker_image_digest", "bundle_generation")) and
            front.timestamp(preparation["expires_at"]) < installed,
            "installation may have been prepared or activated")
    require(bindings["schema"] == "fugue.worker-fixed-bindings/v1" and isinstance(bindings["journals"], list)
            and any(j["candidate_worker_uid"] == c["active"]["podUID"] and j["expected"] == preparation["previous"]
                    and j["recipient"]["pod_uid"] == c["front"]["podUID"] for j in bindings["journals"])
            and all(uid not in (j["candidate_worker_uid"], j["predecessor_worker_uid"]) for j in bindings["journals"]),
            "fixed handoff history changed or references the idle Worker")
    edge = handoff.one([x for x in pod["spec"]["containers"] if x["name"] == "edge"], "idle edge")
    require([e.get("value") for e in edge["env"] if e["name"] == "FUGUE_EDGE_REQUIRE_LISTENER_PREPARATION"] == ["true"],
            "listener preparation not mandatory")
    if "caddyDigest" in proof:
        require_unbound(c, pod, state, bindings, proof, proof["process"])
        require_installation_record(c, proof, cluster, tool)
    else:
        for name in ("edge", "caddy"):
            handoff.pin_image(pod, name, proof["source"], proof["imageDigest"])


def expired_journal(c, state, preparation, cluster):
    # Expiry alone cannot prove that cutover did not happen.
    proof = c["expiredInstallation"]
    journal, result = guardian_outcome(c, cluster, proof["journalDigest"], proof["archiveUID"], proof["resultUID"])
    require(result["outcome"] == "expired_without_cutover" and result["activation"] == journal["expected"] == state
            and state["generation"] == c["active"]["generation"] and state["active_slot"] != c["slot"]
            and journal["recipient"]["pod_uid"] == c["front"]["podUID"]
            and journal["predecessor_worker_uid"] == c["active"]["podUID"]
            and journal["fixed_transport"] is True and journal["fixed_rotation"] is True,
            "Guardian did not archive a no-cutover result for this serving selection")
    require(journal["candidate_worker_uid"] == c["old"]["podUID"]
            and journal["candidate_component"] == proof["component"]
            and journal["release_digest"] == proof["releaseDigest"]
            and journal["candidate"] == handoff.candidate_wire(dict(proof, slot=c["slot"],
                                                                    bundleGeneration=preparation["bundle_generation"])),
            "expired candidate changed")
    require(preparation["schema"] == "edge-worker-publication-preparation/v1"
            and preparation["previous"] == state and preparation["target_slot"] == c["slot"]
            and preparation["worker_source_commit"] == proof["source"]
            and preparation["worker_image_digest"] == proof["imageDigest"]
            and front.timestamp(journal["created_at"]) <= front.timestamp(preparation["created_at"])
            < front.timestamp(preparation["expires_at"]) < front.now(), "preparation is still live or differs from the archive")
    return journal


def require_expired(c, pod, state, preparation, bindings, cluster):
    proof = c["expiredInstallation"]
    journal = expired_journal(c, state, preparation, cluster)
    installed = front.timestamp(pod["metadata"]["creationTimestamp"])
    require(front.timestamp(state["updated_at"]) < installed <= front.timestamp(journal["created_at"]),
            "expired preparation predates this installation")
    require_unbound(c, pod, state, bindings, proof, journal["candidate_process"])


def require_unselected(c, pod, state, preparation, bindings, cluster, tool):
    # A following installation can inherit an expired preparation file from
    # the previous Pod. That record accounts only for the old file. Bind the
    # new process to its own verified release and check it never took traffic.
    proof = c["unselectedInstallation"]
    previous = previous_installation(c, proof)
    require("expiredInstallation" in previous and previous["old"]["podUID"] != c["old"]["podUID"],
            "missing independent previous preparation evidence")
    expired_journal(previous, state, preparation, cluster)
    installed = front.timestamp(pod["metadata"]["creationTimestamp"])
    require(front.timestamp(preparation["expires_at"]) < installed and
            front.timestamp(state["updated_at"]) < installed and
            proof["source"] != preparation["worker_source_commit"] and proof["imageDigest"] != preparation["worker_image_digest"],
            "preparation could belong to the installed Worker")
    require_unbound(c, pod, state, bindings, proof, proof["process"])
    require_installation_record(c, proof, cluster, tool)


def require_installation_record(c, proof, cluster, tool):
    record = cluster.get("configmap", "fugue-release-record-" + proof["component"] + "-" + proof["recordDigest"][7:23])
    meta = record["metadata"]
    require(meta["uid"] == proof["recordUID"] and meta["namespace"] == c["namespace"] and
            not meta.get("deletionTimestamp") and record.get("immutable") is True and not record.get("binaryData"),
            "installed Worker release record changed")
    raw = installation_bytes(c, proof)
    witness = {key: proof[key] for key in ("component", "source", "imageDigest", "releasePlanDigest", "releaseDigest", "recordDigest")}
    witness.update(controllerUID=c["old"]["controllerUID"], idleSlotDigest=handoff.sha(raw), data=record["data"])
    subprocess.run([str(tool), "verify-idle-installation"], input=front.canonical(witness), text=True, check=True, timeout=12)
    # A separately pinned proxy is admissible only when it is also in the
    # verified, immutable manifest of this exact Worker installation.
    manifest = json.loads(record["data"]["forward.json"])
    ds = handoff.one([r for r in manifest["items"] if r["kind"] == "DaemonSet"], "installed Worker")
    containers = ds["spec"]["template"]["spec"]["containers"]
    proxy = handoff.one([r for r in containers if r["name"] == "caddy"], "installed proxy")
    require(ds["metadata"]["name"] == c["old"]["controller"] and
            proxy["image"].endswith("@" + proof["caddyDigest"]), "proxy differs from verified release")


def require_unbound(c, pod, state, bindings, proof, process):
    uid = pod["metadata"]["uid"]
    require(uid == c["old"]["podUID"] and handoff.worker_process(pod) == process, "idle Worker process changed")
    handoff.pin_image(pod, "edge", proof["source"], proof["imageDigest"])
    handoff.pin_image(pod, "caddy", proof["source"], proof["caddyDigest"])
    require(bindings["schema"] == "fugue.worker-fixed-bindings/v1" and isinstance(bindings["journals"], list)
            and any(j["candidate_worker_uid"] == c["active"]["podUID"] and
                    j["expected"]["generation"] + 1 == state["generation"] and
                    j["recipient"]["pod_uid"] == c["front"]["podUID"] for j in bindings["journals"])
            and all(uid not in (j["candidate_worker_uid"], j["predecessor_worker_uid"]) for j in bindings["journals"]),
            "expired Worker is bound or the serving rotation was lost")


def verify_idle(c, pod, tool, state=None, cluster=None):
    meta = pod["metadata"]
    require(meta["uid"] == c["old"]["podUID"] and not meta.get("deletionTimestamp") and
            pod["spec"]["nodeName"] == c["node"] and meta["namespace"] == c["namespace"], "idle Worker identity changed")
    unprepared = "unpreparedInstallation" in c
    if installation(c) is not None:
        def observation(suffix):
            return front.read("-n", c["namespace"], "exec", meta["name"], "-c", "edge", "--",
                              "cat", handoff.STATE + suffix, activation_exec=True)
        require(observation("") == state, "idle Worker sees a different activation")
        preparation, bindings = observation(".prepared"), observation(".worker-bindings")
        if unprepared:
            require_unprepared(c, pod, state, preparation, bindings, cluster, tool)
        elif "unselectedInstallation" in c:
            require_unselected(c, pod, state, preparation, bindings, cluster, tool)
        else:
            require_expired(c, pod, state, preparation, bindings, cluster)
    proxy = handoff.one([status for status in pod["status"]["containerStatuses"] if status["name"] == "caddy"], "idle proxy")
    if "terminated" in proxy["state"]:
        require("drainedHandoff" not in c and "expiredInstallation" not in c and "unselectedInstallation" not in c, "idle process is no longer running")
        subprocess.run([str(tool), "verify-retired-worker", c["namespace"], c["node"], meta["uid"], meta["resourceVersion"]],
                       input=front.canonical(pod), text=True, check=True, timeout=12)
        return
    require("running" in proxy["state"], "idle proxy state is unknown")
    raw = front.read_text("-n", c["namespace"], "exec", meta["name"], "-c", "caddy", "--",
                          "cat", "/proc/net/tcp", "/proc/net/tcp6", activation_exec=True, timeout=12)
    require(len(raw) < 2 << 20, "old Worker socket inventory exceeds limit")
    require_empty_tcp(raw, c.get("slot", "a"), unprepared=unprepared)


def ready_scope(c, forward):
    ds = handoff.one([item for item in forward["items"] if item["kind"] == "DaemonSet"], "single-node release manifest")
    if len(forward["items"]) != 1:
        policy = handoff.one([item for item in forward["items"] if item is not ds], "fixed Worker ingress policy")
        selector = ds["spec"]["selector"]
        scope = selector["matchLabels"]
        require(policy.get("apiVersion") == "networking.k8s.io/v1" and policy["kind"] == "NetworkPolicy" and
                policy["metadata"]["name"] == c["next"]["controller"] and policy["metadata"]["namespace"] == c["namespace"] and
                set(selector) == {"matchLabels"} and policy["spec"]["podSelector"] == selector and
                scope.get("app.kubernetes.io/component") == c["next"]["component"] and
                scope.get("fugue.io/edge-slot") == c.get("slot", "a") and scope.get("fugue.io/edge-group-id") == c["group"] and
                set(policy["spec"]) == {"podSelector", "policyTypes", "ingress"} and policy["spec"]["policyTypes"] == ["Ingress"],
                "network policy must isolate only the declared fixed Worker")
        allowed_ports = {*slot_ports(c.get("slot", "a")), 7832}
        for rule in policy["spec"]["ingress"]:
            require(set(rule) == {"ports", "from"} and rule["from"] and rule["ports"] and
                    all(set(peer) == {"podSelector"} and peer["podSelector"].get("matchLabels", {}).get("app.kubernetes.io/component")
                        for peer in rule["from"]) and
                    all(set(port) == {"port", "protocol"} and port["protocol"] == "TCP" and port["port"] in allowed_ports
                        for port in rule["ports"]), "unexpected source or port in fixed Worker ingress")
    meta, spec = ds["metadata"], ds["spec"]
    template = spec["template"]
    labels = template["metadata"]["labels"]
    pod = template["spec"]
    slot = c.get("slot", "a")
    require(ds["kind"] == "DaemonSet" and meta["name"] == c["next"]["controller"] and meta["namespace"] == c["namespace"] and
            spec["updateStrategy"] == {"type": "OnDelete"} and owns_fixed_ports(pod, slot) and
            not pod.get("nodeName") and pod["nodeSelector"]["kubernetes.io/hostname"] == c["node"] and
            pod.get("affinity") == parking.node_affinity(c["node"], "In") and
            labels["fugue.io/edge-node"] == c["node"] and labels["fugue.io/edge-group-id"] == c["group"] and
            labels["fugue.io/edge-slot"] == slot and spec["selector"]["matchLabels"]["fugue.io/edge-node"] == c["node"],
            f"verified release would not stay in the freed single-node {slot.upper()} slot")
    return labels


def check_ingress(c, k, live):
    node = front.read("get", "node", c["node"], "-o", "json")
    require(node["metadata"]["uid"] == c["nodeUID"] and node["metadata"]["labels"]["kubernetes.io/hostname"] == c["node"],
            "replacement node changed")
    handoff.require_worker_release_node(c, node)
    mode = k.get("configmap", "fugue-authority-node-mode-" + c["group"])
    require(mode.get("immutable") is True, "the legacy group writer is not fenced")
    k.no_worker_transaction()
    public = live.read_service(dict(c["front"], node=c["node"]))
    selected, _ = live.service_front(public, c["node"])
    live.require_probe_ingress(c["probeIngress"], public, selected)
    require(selected["metadata"]["uid"] == c["front"]["podUID"], "selected Front changed")
    handoff.pin_image(selected, "edge-front", c["front"]["source"], c["front"]["imageDigest"])
    state = front.state(live.profile, selected)
    active = c["active"]
    active_slot = "b" if c.get("slot", "a") == "a" else "a"
    require(state["active_slot"] == active_slot and state["generation"] == active["generation"] and
            state["worker_source_commit"] == active["source"] and state["worker_image_digest"] == active["imageDigest"],
            "the replacement slot is not the declared inactive slot")
    port = handoff.serving_predecessor(c, selected, state)
    worker = live.worker_at(live.pods(node=c["node"]), port)
    require(worker["metadata"]["uid"] == active["podUID"], "serving Worker Pod changed")
    if c.get("overlapPredecessor"):
        labels = worker["metadata"]["labels"]
        require(labels.get("fugue.io/edge-slot") == active_slot and labels.get("fugue.io/edge-group-id") == c["group"]
                and hostports(worker["spec"]) == (38080, 38443) and handoff.process(worker, "caddy")["ready"],
                "overlap process does not own the active group, slot and listeners")
    handoff.pin_image(worker, "edge", active["source"], active["imageDigest"])
    return selected, state, handoff.worker_process(worker)


def release(c, execution, run, record, tool):
    require(json.loads((execution / "execution-plan.json").read_text())["component"] == c["next"]["component"],
            "idle Worker declaration is not bound to this execution")
    labels = ready_scope(c, json.loads((execution / "forward.json").read_text()))
    old = c["old"]
    slot = c.get("slot", "a")
    active_slot = "b" if slot == "a" else "a"
    retired = c.get("retirement")
    k = parking.Cluster(dict(c, legacy=old["controller"]))
    live = handoff.ActiveCluster(c)

    def inventory(active_process):
        ds = k.get("daemonset", old["controller"])
        if retired and "declarationDigest" in retired:
            declaration = json.loads(Path("deploy/environments/production/edge-workload-retire/config.json").read_text())
            require_parked_workload(c, ds, declaration)
            if "drainedOverlap" in retired:
                overlap = live.worker_at(live.pods(node=c["node"]), 38443)
                verify_retained_overlap(c, ds, k, overlap, active_process)
            else:
                require_handoff_history(c, ds, k, retired)
            patch = []
        elif retired:
            name = "fugue-node-worker-retired-" + retired["journalDigest"][7:39]
            require_retired(c, ds, k.get("configmap", name))
            patch = []
        else:
            patch = parked_patch(c, ds)
        selector = ds["spec"]["selector"]
        require(set(selector) == {"matchLabels"} and selector["matchLabels"], "old Worker selector changed")
        pods = [p for p in live.pods(selector["matchLabels"]) if parking.owner(p, old["controller"], old["controllerUID"])]
        target = [p for p in pods if p["spec"]["nodeName"] == c["node"]]
        if retired and retired.get("vacant"):
            require(not pods, "vacant fixed slot controller unexpectedly owns a Pod")
        require(len(target) <= 1 and (not patch or len(target) == 1) and
                all(p["metadata"]["uid"] == old["podUID"] for p in target), "old Worker pod changed")
        peers = {p["spec"]["nodeName"]: (p["metadata"]["uid"], handoff.worker_process(p))
                 for p in pods if p["spec"]["nodeName"] != c["node"]}
        expected = retired.get("controllerPeers", {}) if retired else c["peers"]
        require(len(pods) == len(peers) + len(target) and {n: p[0] for n, p in peers.items()} == expected, "old Worker peer roster changed")
        if patch:
            status = ds["status"]
            require(status.get("observedGeneration") == ds["metadata"]["generation"] and status.get("numberMisscheduled") == 0
                    and status.get("desiredNumberScheduled") == status.get("currentNumberScheduled") == len(pods),
                    "old Worker controller inventory is incomplete")
        if "drainedHandoff" in c and (patch or not target):
            verify_drained_handoff(c, ds, k, target[0] if target else None, active_process)
        return ds, patch, target, peers

    def retired_peers():
        # A retired isolated controller has no peers of its own. Pin the
        # existing peer processes independently from its empty selector.
        peers = {}
        for node, uid in c["peers"].items():
            pod = handoff.one([p for p in live.pods(node=node) if handoff.obj_uid(p) == uid], "peer Worker")
            peers[node] = (uid, handoff.worker_process(pod))
        return peers

    def no_direct_ingress(pod):
        identities = [labels, pod["metadata"]["labels"]] if pod else [labels]
        for s in k.list("services", "-A"):
            selector = s["spec"].get("selector")
            if s["metadata"]["namespace"] == c["namespace"] and selector:
                require(not any(all(identity.get(key) == val for key, val in selector.items()) for identity in identities),
                        "a Service directly selects the idle Worker")
        if pod:
            require(not endpoint_targets_worker(k.list("endpointslices", "-A"), old["podUID"], pod["status"]["podIP"]),
                    "an EndpointSlice directly selects the old Worker")

    def unchanged(previous):
        selected, state, process = check_ingress(c, k, live)
        require((state, process) == previous, "serving Worker activation or process changed during replacement")
        return selected

    def same_authority(held, path):
        proof = held.proof(path)
        require(proof["edge"] == c["node"] and proof["group"] == c["group"], "held connection lost the pinned node authority")

    group = c["group"]
    component = worker_component(c, json.loads(Path("deploy/releases/edge-groups.json").read_text()))
    with handoff.rearm_leases(k, component, group) as locks:
        selected, state, process = check_ingress(c, k, live)
        path, address = "/healthz", c["front"]["address"]
        with closing(connection.HeldTLS(address, c["host"])) as held:
            same_authority(held, path)
            fact = connection.fact(live.profile, selected, held)
            port = handoff.predecessor_port(c, active_slot)
            require(fact["slot"] == active_slot and fact["target"] == socket_target(address, port),
                    "public connection does not reach the pinned serving Worker")
            front.stable_proof_pair(address, c["probeIngress"]["port"], c["host"], path, c["node"], group)
            _, patch, target, peers = inventory(process)
            if retired:
                require(not target, "retired controller still owns a Pod")
                controller_peers = peers
                peers = retired_peers()
            no_direct_ingress(target[0] if target else None)
            if patch:
                require(k.get("daemonset", c["next"]["controller"], optional=True) is None, "new Worker exists before its predecessor is parked")
                require(not parked_patch(c, k.write_exclusion(patch, dry=True)), "dry-run exclusion changed outside the declared node")
                verify_idle(c, target[0], tool, state, k)
                time.sleep(3)
                fresh = unchanged((state, process))
                _, patch2, current, peer_now = inventory(process)
                require(patch2 and peer_now == peers and handoff.obj_uid(current[0]) == handoff.obj_uid(target[0]) and
                        current[0]["metadata"]["resourceVersion"] == target[0]["metadata"]["resourceVersion"], "idle Worker inventory changed")
                no_direct_ingress(current[0])
                verify_idle(c, current[0], tool, state, k)
                require(connection.fact(live.profile, fresh, held) == fact, "held connection changed before parking idle Worker")
                unchanged((state, process))
                for lock in locks:
                    k.held(lock, renew=True)
                record("prepared", peers=peers, old_uid=old["podUID"], held=fact)
                require(not parked_patch(c, k.write_exclusion(patch2)), "parked Worker controller did not match")
            end = time.monotonic() + 80
            while True:
                ds, pending, local, peer_now = inventory(process)
                require(not pending and (retired_peers() if retired else peer_now) == peers
                        and (not retired or peer_now == controller_peers),
                        "peer process or target exclusion changed")
                if not local and ds["status"].get("observedGeneration") == ds["metadata"]["generation"] and ds["status"]["desiredNumberScheduled"] == len(peer_now):
                    break
                require(time.monotonic() < end, "idle Worker did not stop on the declared node")
                time.sleep(3)
            record(f"old-{slot}-parked")
            current_front = unchanged((state, process))
            if retired or "drainedHandoff" in c or installation(c) is not None:
                port_holders = [p for p in live.pods(node=c["node"])
                                if p["status"]["phase"] not in ("Succeeded", "Failed") and
                                set(hostports(p["spec"])).intersection(slot_ports(slot))]
                prior_uid = old.get("podUID") or retired["drainedOverlap"]["podUID"]
                require(not port_holders and not endpoint_targets_worker(k.list("endpointslices", "-A"), prior_uid, None),
                        "retired Worker still owns an endpoint or the fixed slot ports")
                require(connection.fact(live.profile, current_front, held) == fact, "serving connection changed before release")
                require(not inventory(process)[2], "parked controller regained a Pod")
            for lock in locks:
                k.held(lock, renew=True)
            def renew():
                for lock in locks:
                    k.held(lock, renew=True)
                same_authority(held, path)

            rc = run(renew)
            require(rc == 0, "declarative release did not verify; serving Worker remains selected and old slot parked")
            end_pod = unchanged((state, process))
            same_authority(held, path)
            observed_peers = inventory(process)[3]
            require(connection.fact(live.profile, end_pod, held) == fact and
                    (retired_peers() if retired else observed_peers) == peers
                    and (not retired or observed_peers == controller_peers),
                    "serving connection or peer process changed during Worker release")
            installed = live.worker_at(live.pods(node=c["node"]), slot_ports(slot)[1])
            controller = k.get("daemonset", c["next"]["controller"])
            require(parking.owner(installed, c["next"]["controller"], handoff.obj_uid(controller)) and
                    controller["status"]["desiredNumberScheduled"] == 1, "new Worker is not the one declared replacement")
            record("verified", new_uid=handoff.obj_uid(installed))


def main():
    if sys.argv[1:] == ["--preflight"]:
        c = validate(json.load(sys.stdin))
        worker_component(c, json.loads(Path("deploy/releases/edge-groups.json").read_text()))
        cluster = parking.Cluster(dict(c, legacy=c["old"]["controller"]))
        live = handoff.ActiveCluster(c)
        _, _, process = check_ingress(c, cluster, live)
        if c.get("retirement", {}).get("vacant"):
            ds = cluster.get("daemonset", c["old"]["controller"])
            declaration = json.loads(Path("deploy/environments/production/edge-workload-retire/config.json").read_text())
            require_parked_workload(c, ds, declaration)
            pods = live.pods(node=c["node"])
            require(not any(set(hostports(p["spec"])).intersection(slot_ports(c["slot"])) for p in pods
                            if p["status"]["phase"] not in ("Succeeded", "Failed")), "fixed ports are occupied")
            verify_retained_overlap(c, ds, cluster, live.worker_at(pods, 38443), process)
        if "drainedHandoff" in c:
            ds = cluster.get("daemonset", c["old"]["controller"])
            patch = parked_patch(c, ds)
            pod = None
            if patch:
                pod = live.worker_at(live.pods(node=c["node"]), slot_ports(c["slot"])[1])
                require(handoff.obj_uid(pod) == c["old"]["podUID"] and
                        parking.owner(pod, c["old"]["controller"], c["old"]["controllerUID"]),
                        "drained predecessor changed before preparation")
            verify_drained_handoff(c, ds, cluster, pod, process)
        return
    parser = argparse.ArgumentParser()
    for arg in ("config", "execution", "tool", "result", "evidence"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    require(not args.config.is_symlink() and args.config.is_file(), "expected a regular idle Worker declaration")
    raw = args.config.read_bytes()
    c = validate(json.loads(raw))
    plan = json.loads((args.execution / "release-plan.json").read_text())
    release_target = handoff.one([r for r in plan["releases"] if r["component"] == c["next"]["component"]], "planned Worker")
    require(release_target.get("workerTarget") == {"scope": "node", "group": c["group"], "node": c["node"],
            "nodeUID": c["nodeUID"], "slot": c.get("slot", "a"), "idleSlotDigest": "sha256:" + hashlib.sha256(raw).hexdigest()},
            "idle Worker declaration differs from the bound release plan")
    evidence = {"schema": c["schema"], "declaration": kube.digest(c)}

    def record(phase, **data):
        evidence.update(result=phase, **data)
        args.evidence.write_text(front.canonical(evidence) + "\n")

    def run(renew):
        with args.result.open("wb") as output, subprocess.Popen([str(args.tool), "execute", str(args.execution)], stdout=output) as p:
            try:
                while True:
                    try:
                        return p.wait(timeout=25)
                    except subprocess.TimeoutExpired:
                        renew()
            finally:
                if p.poll() is None:
                    p.terminate()
                    try:
                        p.wait(timeout=20)
                    except subprocess.TimeoutExpired:
                        p.kill()

    def interrupted(*_):
        raise RuntimeError("replacement interrupted; retain serving Worker and exact parked state")

    signal.signal(signal.SIGTERM, interrupted)
    record("started")
    release(c, args.execution, run, record, args.tool)


if __name__ == "__main__":
    main()
