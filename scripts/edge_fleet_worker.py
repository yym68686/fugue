"""Compile a node-local installation or a Guardian handoff from verified component history."""
import copy
import hashlib
import io
import json
import os
from pathlib import Path
import re
import subprocess
from urllib.request import Request, urlopen
import zipfile

from scripts import edge_fleet_front as fronts
from scripts import edge_fleet_gateway as gateway
from scripts import edge_fleet_release as release
from scripts import http3_worker_access as access
from scripts import reconcile_front_probe_transport as transport
from scripts import replace_idle_worker_slot as idle
from scripts import retire_front_hostport as parking
from scripts.edge_fleet import (COMPONENT, GROUP, NODE, PORTS, SLOT, accepts, bounded, container, environment,
                                fixed_workers, front, handoff, one, release_of, require,
                                worker_discovery, worker_on)
from scripts.edge_fleet_ingress import owner
from scripts.node_worker_handoff import current_grant

GROUPS = Path("deploy/releases/edge-groups.json")
RETIREMENT = Path("deploy/environments/production/edge-workload-retire/config.json")
GUARDIAN = Path("deploy/releases/guardian/resources.json")


def natural(v):
    return environment(v["tcp"], "edge-front").get("FUGUE_EDGE_FRONT_WORKER_DRAIN_MODE") == "natural"


def retained_drain(v):
    cm = release.read_config(v["namespace"], parking.retained_worker_guard(v["group"], v["node"]))
    if not cm:
        return None
    journal = json.loads(cm["data"]["journal.json"])
    require(journal["node_uid"] == v["nodeUID"] and journal["recipient"]["group"] == v["group"]
            and journal["recipient"]["node"] == v["node"], "different physical node owns the retained Worker")
    require(journal["recipient"]["pod_uid"] == handoff.obj_uid(v["tcp"])
            and journal["expected"]["generation"] + 1 == v["active"]["generation"]
            and journal["candidate_worker_uid"] == handoff.obj_uid(v["worker"]),
            "retained drain no longer matches the serving selection")
    observed = {"journal": journal["digest"], "since": journal["created_at"],
                "generation": v["active"]["generation"], "natural": natural(v)}
    if not observed["natural"]:
        recipient = journal["recipient"]
        name = front.node_worker_drain_name(v["group"], v["node"])
        obj = release.read_config(v["namespace"], name)
        grant = handoff.drain_projection(obj or None, v["namespace"], recipient)
        grant = current_grant(grant, journal, v["active"], handoff.obj_uid(v["tcp"]))
        if not grant:
            return observed
        observed.update(start=grant["start"], deadline=grant["deadline"], healthyAt=grant["healthy_at"])
    metrics = handoff.read_drain_metrics(v["tcp"])
    if metrics.get("last_generation") != observed["generation"]:
        return observed
    if not observed["natural"]:
        require(metrics.get("last_deadline_seconds") == int(front.timestamp(observed["deadline"]).timestamp()),
                "Front and Guardian disagree on the drain deadline")
    require(metrics["last_completed"] in (0, 1) and not (metrics["last_completed"] and metrics["last_remaining"])
            and not (observed["natural"] and metrics["last_forced"]), "inconsistent Front counters")
    return {**observed, "sampleAt": front.now().isoformat(), "remaining": metrics["last_remaining"],
            "forced": metrics["last_forced"], "completed": metrics["last_completed"] == 1}


def ingress(v):
    public = fronts.service_id(v["serving"])
    probe = fronts.probe_state(v)
    require(probe["follows"], "probe must select the serving Front")
    return {"namespace": v["namespace"], "node": v["node"], "nodeUID": v["nodeUID"], "group": v["group"],
            "front": {"service": public["name"], "uid": public["uid"], "generation": public["generation"],
                      "address": v["address"], "source": v["versions"]["front"]["revision"],
                      "imageDigest": v["versions"]["front"]["digest"]},
            "probeIngress": {"service": probe["name"], "uid": probe["uid"], "generation": probe["generation"],
                             "port": 15443}}


def head(v, cluster):
    pointer = cluster.get("configmap", "fugue-node-worker-index-" + v["group"])
    meta = pointer["metadata"]
    labels = meta["labels"]
    index = json.loads(pointer["data"]["index.json"])
    require(meta.get("uid") and meta.get("resourceVersion") and not meta.get("deletionTimestamp")
            and meta["namespace"] == v["namespace"] and labels["fugue.pro/group"] == v["group"]
            and labels["fugue.pro/authority-kind"] == "node-worker-index"
            and labels["fugue.pro/authority-store"] == "true"
            and labels["app.kubernetes.io/managed-by"] == "fugue-release-guardian"
            and index["schema"] == "edge-node-worker-index/v1" and index["group"] == v["group"],
            "foreign Guardian index")
    entry = index["nodes"].get(v["nodeUID"])
    if not entry or entry["generation"] != v["active"]["generation"]:
        return None
    digest = entry["journal_digest"]
    require(handoff.matches(handoff.DIGEST, digest), "invalid Guardian index head")
    ids = {"journalDigest": digest}
    for kind, key in (("archive", "archiveUID"), ("result", "resultUID"), ("front-drained", "drainUID")):
        record = cluster.get("configmap", "fugue-node-worker-" + kind + "-" + digest[7:39], optional=True)
        if not record:
            return None
        ids[key] = handoff.obj_uid(record)
    # The mutable index is only a locator. Reuse the same immutable receipt checks as parking.
    cfg = ingress(v)
    journal, activation = idle.drained_records(cfg, cluster, ids)
    require(activation == v["active"] and journal["candidate_worker_uid"] == handoff.obj_uid(v["worker"])
            and journal["candidate_process"] == handoff.worker_process(v["worker"])
            and journal["recipient"]["pod_uid"] == handoff.obj_uid(v["tcp"]),
            "drain proof does not bind this serving process")
    return ids, journal


def slot_state(policy, v, *, history):
    slot = "b" if v["active"]["active_slot"] == "a" else "a"
    matches = fixed_workers(v["local"], slot)
    pod = one(matches, "inactive fixed Worker") if matches else None
    info = {"slot": slot, "present": bool(pod), "compatible": False}
    if pod:
        require(pod["metadata"]["labels"][GROUP] == v["group"] and pod["metadata"]["labels"][NODE] == v["node"]
                and idle.owns_fixed_ports(pod["spec"], slot), "foreign Worker on inactive ports")
        version = release_of(pod, "edge", policy)
        info.update(podUID=handoff.obj_uid(pod), version=version, process=handoff.worker_process(pod),
                    compatible=accepts(policy, "worker", version, group=v["group"]) and worker_discovery(
                        environment(pod, "edge"), v["workload"], v["namespace"])
                    and gateway.matches(gateway.assignment(policy,v), pod["spec"]))
    if not history or info["compatible"]:
        return info
    evidence = head(v, parking.Cluster(v))
    if not evidence:
        return {**info, "waiting": "drain_receipt_missing"}
    ids, journal = evidence
    if not pod and journal.get("overlap_predecessor"):
        pod = handoff.ActiveCluster(v).worker_at(v["local"], 38443)
        info["overlap"] = handoff.obj_uid(pod)
    # An installation after activation may never have owned a socket.
    # The archive closes the last rotation only. It cannot clear this Pod.
    if (info["present"] and journal["expected"]["active_slot"] == slot
            and journal["predecessor_worker_uid"] != info["podUID"]
            and front.timestamp(pod["metadata"]["creationTimestamp"]) > front.timestamp(v["active"]["updated_at"])):
        return {**info, "drain": ids, "checkUnprepared": True}
    if (not pod or journal["predecessor_worker_uid"] != handoff.obj_uid(pod)
            or journal["predecessor_process"] != handoff.worker_process(pod)
            or journal["expected"]["active_slot"] != slot):
        return {**info, "waiting": "predecessor_changed"}
    return {**info, "drain": ids}


def guard_for(policy, v, info, template_release, record, tool):
    slot, proof = info["slot"], info["drain"]
    identity = [v["nodeUID"], slot, proof["journalDigest"], policy["target"]]
    if info.get("checkUnprepared"):
        identity.append(info["podUID"])
    suffix = transport.digest(identity)[7:27]
    component = "edge-worker-fleet-" + suffix
    cfg = {**ingress(v), "schema": "fugue.idle-fixed-worker-replacement/v1", "slot": slot, "peers": {},
           "host": policy["probe"]["host"], "next": {"component": component, "controller": "fugue-" + component},
           "active": {"podUID": handoff.obj_uid(v["worker"]), "source": v["active"]["worker_source_commit"],
                      "imageDigest": v["active"]["worker_image_digest"], "generation": v["active"]["generation"]}}
    cfg["front"]["podUID"] = handoff.obj_uid(v["tcp"])
    cluster = parking.Cluster(cfg)
    groups = json.loads(GROUPS.read_text())
    if info["present"]:
        pod = worker_on(v["local"], slot)
        controller = owner(pod)["name"]
    else:
        group = one((g for g in groups["groups"] if g["groupId"] == v["group"]), "Worker group")
        controller = group["worker"]["transition"]["edgeGroupAB"]["worker" + slot.upper() + "Name"]
    ds = cluster.get("daemonset", controller)
    meta = ds["metadata"]
    cfg["old"] = {"controller": controller, "controllerUID": meta["uid"], "generation": meta["generation"],
                  "templateDigest": transport.digest(ds["spec"]["template"])}
    if info["present"]:
        require(owner(pod)["uid"] == meta["uid"] and handoff.obj_uid(pod) == info["podUID"], "changed idle listener")
        cfg["old"]["podUID"] = info["podUID"]
        ann = pod["metadata"]["annotations"]
        installation = {"component": template_release["component"], "source": info["version"]["revision"],
                        "imageDigest": info["version"]["digest"], "releasePlanDigest": ann["fugue.pro/release-plan-digest"]}
        raw = idle.installation_bytes(cfg, installation)
        require(handoff.sha(raw) == template_release["workerTarget"]["idleSlotDigest"], "idle installation drift")
        installation["declarationDigest"] = transport.digest(json.loads(raw))
        if info.get("checkUnprepared"):
            proxy = handoff.process(pod, "caddy")
            cfg["unpreparedInstallation"] = {**installation, **record, "process": info["process"],
                                             "caddyDigest": proxy["image"].split("@")[-1]}
            idle.verify_idle(cfg, pod, tool, v["active"], cluster)
        else:
            cfg["drainedHandoff"] = {**proof, "installation": installation}
            idle.verify_drained_handoff(cfg, ds, cluster, pod, handoff.worker_process(v["worker"]))
        idle.parked_patch(cfg, ds)
    else:
        declaration = json.loads(RETIREMENT.read_text())
        cfg["retirement"] = {**proof, "vacant": True, "drainedOverlap": {"podUID": info["overlap"]},
                             "declarationDigest": idle.retirement_policy.digest(declaration)}
        idle.require_parked_workload(cfg, ds, declaration)
        overlap = handoff.ActiveCluster(v).worker_at(v["local"], 38443)
        idle.verify_retained_overlap(cfg, ds, cluster, overlap, handoff.worker_process(v["worker"]))
    idle.validate(cfg)
    idle.worker_component(cfg, groups)
    return cfg


def isolated_health(previous, name):
    """Historical receipts can predate isolation and use the runner's network."""
    health = copy.deepcopy(previous["health"])
    for check in health:
        require(check["name"] == previous["workload"]["name"], "foreign health check")
        check["name"] = name
        if check["type"] != "pod-http" or "sourceWorkload" in check:
            continue
        registry = json.loads(Path("deploy/releases/components.json").read_bytes())
        api = one((entry["workload"] for entry in registry["components"] if entry["id"] == "api"),
                  "Worker health observer")
        require(api["kind"] == "Deployment" and api["namespace"] == previous["workload"]["namespace"],
                "Worker health observer must be a local Deployment")
        check.update(sourceWorkload=api["name"], sourceContainer=api["container"])
    return health


def render(v, cfg, previous, forward, *, receiver=None):
    """Keep the enrolled workload contract and move only slot-owned fields."""
    manifest = copy.deepcopy(forward)
    resources = manifest["items"]
    ds = one((o for o in resources if o["kind"] == "DaemonSet"), "fixed Worker template")
    network = one((o for o in resources if o["kind"] == "NetworkPolicy"), "fixed Worker ingress")
    template = ds["spec"]["template"]
    pod = template["spec"]
    labels = template["metadata"]["labels"]
    slot, prior = cfg["slot"], labels[SLOT]
    target, name = cfg["next"]["component"], cfg["next"]["controller"]
    require(len(resources) == 2 and labels[GROUP] == v["group"] and labels[NODE] == v["node"]
            and labels[COMPONENT] == previous["component"] and idle.owns_fixed_ports(pod, prior)
            and ds["spec"]["selector"] == network["spec"]["podSelector"]
            and previous["workload"]["name"] == ds["metadata"]["name"] == network["metadata"]["name"]
            and pod["automountServiceAccountToken"] is False and not pod.get("hostNetwork"),
            "unsupported Worker template or policy scope")
    old_ports, new_ports = PORTS[prior], PORTS[slot]
    ports = dict(zip(old_ports, new_ports))
    for obj in resources:
        meta = obj["metadata"]
        meta["name"] = name
        if "labels" in meta:
            meta["labels"].update({COMPONENT: target, SLOT: slot})
    for obj in [*resources, template]:
        annotations = obj["metadata"].get("annotations", {})
        for key in ("artifact-image", "artifact-receipt-digest", "oci-revision", "source-commit",
                    "production-config-sha", "release-plan-digest"):
            annotations.pop("fugue.pro/" + key, None)
    ds["metadata"].setdefault("annotations", {})[idle.INSTALLATION] = front.canonical(cfg) + "\n"
    labels.update({COMPONENT: target, SLOT: slot})
    ds["spec"]["selector"]["matchLabels"].update({COMPONENT: target, SLOT: slot})
    network["spec"]["podSelector"] = copy.deepcopy(ds["spec"]["selector"])
    root = "/var/lib/fugue/edge-owned/" + v["group"] + "/"
    if prior != slot:
        for volume, suffix in (("worker-state", ""), ("caddy-data", "-caddy")):
            path = one((o for o in pod["volumes"] if o["name"] == volume), volume)["hostPath"]
            require(path["path"] == root + "fixed-" + prior + suffix, "missing slot has no isolated storage template")
            path["path"] = root + "fixed-" + slot + suffix
    for p in container(template, "caddy")["ports"]:
        if p.get("hostPort"):
            p["containerPort"] = p["hostPort"] = ports[p["hostPort"]]
    edge = container(template, "edge")
    env = environment(template, "edge")
    require(env.get("FUGUE_EDGE_CADDY_TLS_MODE") == "shared-only"
            and env.get("FUGUE_EDGE_REQUIRE_LISTENER_PREPARATION") == "true", "Worker must await signed preparation")
    fronts.set_env(edge, {"FUGUE_EDGE_CADDY_HTTP_LISTEN_ADDR": ":" + str(new_ports[0]),
                          "FUGUE_EDGE_CADDY_LISTEN_ADDR": ":" + str(new_ports[1]),
                          "FUGUE_EDGE_CADDY_HTTP3_EXTERNAL_INGRESS": "true",
                          "FUGUE_EDGE_CADDY_HTTP3_ADVERTISE_PORT": "443",
                          "FUGUE_EDGE_CADDY_HTTP3_READY_URL": f"http://{v['workload']}-health.{v['namespace']}.svc:7834/readyz"})
    gateway.configure(pod, receiver)
    targets = copy.deepcopy(previous["artifactTargets"])
    primary = edge["image"]
    for entry in targets:
        require(entry["name"] == previous["workload"]["name"] and entry["namespace"] == cfg["namespace"],
                "foreign Worker artifact target")
        containers = pod["containers"] if entry["containerType"] == "container" else pod["initContainers"]
        process = one((c for c in containers if c["name"] == entry["container"]), "artifact target")
        require(process["image"] == primary, "artifact target did not share the verified Worker image")
        entry["name"] = name
        process["image"] = "fugue-artifact://" + target
    require(edge["image"] == "fugue-artifact://" + target
            and not any(c["image"] == primary for c in pod["containers"] + pod.get("initContainers", [])),
            "incomplete Worker artifact target set")
    rules = network["spec"]["ingress"]
    for rule in rules:
        for p in rule["ports"]:
            p["port"] = ports.get(p["port"], p["port"])
    for source, allowed in ((v["tcp"], new_ports), (fronts.standby_front(v), new_ports),
                            (v["listener"], new_ports[1:])):
        if not source:
            continue
        selected = source["metadata"]["labels"]
        scope = {k: selected[k] for k in (COMPONENT, NODE, GROUP)}
        require(scope[NODE] == v["node"] and scope[GROUP] == v["group"], "foreign Worker ingress source")
        if not release.ingress.allows_front(network["spec"], selected, allowed):
            rules.append({"from": [{"podSelector": {"matchLabels": scope}}],
                          "ports": [{"protocol": "TCP", "port": p} for p in allowed]})
    idle.ready_scope(cfg, manifest)
    workload = {**previous["workload"], "name": name, "fieldManager": name}
    return workload, isolated_health(previous, name), manifest, targets


def require_distinct(v, candidate):
    active = v["versions"]["worker"]
    require(candidate["revision"] != active["revision"] and candidate["digest"] != active["digest"],
            "Guardian requires a distinct Worker source and image")


def declaration(policy, v, info, tool):
    require_distinct(v, policy["target"])
    template = worker_on(v["local"], info["slot"]) if info["present"] else v["worker"]
    version = release_of(template, "edge", policy)
    release.require_upgrade(policy, version)
    release.require_upgrade(policy, v["versions"]["worker"])
    prior, forward, record = verified_worker(policy, template, tool)
    cfg = guard_for(policy, v, info, prior, record, tool)
    workload, health, manifest, targets = render(v, cfg, prior, forward, receiver=gateway.assignment(policy,v))
    return release.component_files(policy, v, cfg["next"]["component"], workload, health, manifest, cfg,
                                   None, None, targets=targets)


def verified_worker(policy, pod, tool, *, plan_digest=None):
    version = release_of(pod, "edge", policy)
    ann = pod["metadata"]["annotations"]
    ns = policy["namespace"]
    plan_digest = plan_digest or ann["fugue.pro/release-plan-digest"]
    prior, forward = release.predecessor(ns, pod, version, plan_digest=plan_digest)
    component = prior["component"]
    pointer = release.read_config(ns, "fugue-release-monitor-" + component)
    record = release.read_config(ns, pointer["data"]["recordName"])
    data = record["data"]
    require(json.loads(data["forward.json"]) == forward and record.get("immutable") is True,
            "Worker release changed during verification")
    witness = {"component": component, "source": version["revision"], "imageDigest": version["digest"],
               "controllerUID": owner(pod)["uid"], "releasePlanDigest": plan_digest,
               "releaseDigest": ann["fugue.pro/artifact-receipt-digest"],
               "idleSlotDigest": prior["workerTarget"]["idleSlotDigest"],
               "recordDigest": json.loads(pointer["data"]["state.json"])["recordDigest"], "data": data}
    subprocess.run([str(tool), "verify-idle-installation"], input=front.canonical(witness),
                   text=True, check=True, timeout=20)
    return prior, forward, {"recordUID": record["metadata"]["uid"], "recordDigest": witness["recordDigest"],
                            "releaseDigest": witness["releaseDigest"]}


def canary(actor, group, namespace):
    resources = json.loads(GUARDIAN.read_text())["items"]
    prober = one((o for o in resources if o["kind"] == "Deployment" and o["metadata"]["namespace"] == namespace
                  and o["metadata"]["name"] == actor["proberDeployment"]), "declared prober")
    raw = environment(prober["spec"]["template"], "release-guardian")["FUGUE_RELEASE_GUARDIAN_CANDIDATE_CANARY"]
    rows = [row.split(",") for row in raw.split(";")]
    row = one((r for r in rows if r[0] == group), "group canary")
    require(len(row) == 9, "unexpected Guardian candidate route")
    return {"host": row[3], "path": row[4], "bodyDigest": row[5]}


def publication(v, host, pinned=None):
    # The public Front already authenticates the current route publication.
    # Guardian verifies both Workers against that floor and the same live proof.
    proof = front.proof(v["address"], host, "/")
    require(proof["edge"] == v["node"] and proof["group"] == v["group"], "foreign serving publication")
    version = proof["version"]
    if pinned and pinned != version:
        require(handoff.publication_advanced(pinned, version), "active publication regressed")
    return pinned or version


def handoff_config(policy, v, info, tool, *, pinned=None):
    require(info["compatible"] and bounded(v["tcp"]) and v["binding"], "fixed rotation and bounded drain required")
    require_distinct(v, info["version"])
    candidate = worker_on(v["local"], info["slot"])
    require(handoff.obj_uid(candidate) == info["podUID"] and handoff.worker_process(candidate) == info["process"],
            "candidate process changed")
    members = {v["active"]["active_slot"]: v["worker"], info["slot"]: candidate}
    access.require_paths(access.inventory(v["namespace"]), [], members, v["tcp"]["metadata"]["labels"],
                         v["listener"]["metadata"]["labels"])
    prior, _, _ = verified_worker(policy, candidate, tool)
    release.require_upgrade({"target": info["version"]}, v["versions"]["worker"])
    version = publication(v, policy["probe"]["host"], pinned)
    actor = policy["rollout"]["guardian"]
    cfg = {**ingress(v), "schema": "fugue.node-worker-handoff/v1", "guardian": actor, "expected": v["active"],
           "probe": canary(actor, v["group"], v["namespace"]), "verifyDrain": True,
           "fixedRotation": True, "evidenceProtocol": "independent_canary_v1",
           "candidate": {"component": prior["component"], "daemonSet": owner(candidate)["name"], "slot": info["slot"],
                         "source": info["version"]["revision"], "imageDigest": info["version"]["digest"],
                         "bundleGeneration": version,
                         "releaseDigest": candidate["metadata"]["annotations"]["fugue.pro/artifact-receipt-digest"]}}
    diagnostic = fronts.diagnostic(v["tcp"])
    if diagnostic:
        cfg["frontDiagnostic"] = diagnostic
    return handoff.validate(cfg)


def submission_reserved(namespace, group, commit):
    # Guardian binds one independent journal per group and source commit.
    # Presence can only defer a new write. It cannot prove any outcome.
    key = hashlib.sha256((group + "\n" + commit).encode()).hexdigest()[:32]
    return bool(release.read_config(namespace, "fugue-node-worker-submit-" + key))


def read_failed_handoff(ref, attempt):
    """Read the original failed main attempt. Do not forward credentials to blob storage."""
    run, number = attempt["run"], attempt["runAttempt"]
    require(all(re.fullmatch(r"[1-9][0-9]{0,18}", value) for value in (run, number)), "invalid CI identity")
    base = f"https://api.github.com/repos/{os.environ['GITHUB_REPOSITORY']}/actions/"

    def get(path):
        request = Request(base + path)
        request.add_unredirected_header("Authorization", "Bearer " + os.environ["GITHUB_TOKEN"])
        with urlopen(request, timeout=20) as response:
            data = response.read((2 << 20) + 1)
        require(len(data) <= 2 << 20, "oversized Fleet evidence")
        return data

    job = json.loads(get(f"runs/{run}/attempts/{number}"))
    require(job["id"] == int(run) and job["run_attempt"] == int(number)
            and job["path"] == ".github/workflows/ci.yml" and job["event"] in ("push", "schedule")
            and job["head_branch"] == "main" and job["head_sha"] == attempt["commit"]
            and job["status"] == "completed" and job["conclusion"] == "failure", "unbound or unsettled CI attempt")
    path = f"artifacts/{ref['artifactID']}"
    artifact = json.loads(get(path))
    require(artifact["id"] == ref["artifactID"] and artifact["name"] == f"edge-fleet-result-{run}-{number}"
            and artifact["workflow_run"]["id"] == int(run) and artifact["workflow_run"]["head_sha"] == job["head_sha"]
            and not artifact["expired"] and artifact["digest"] == ref["artifactDigest"], "unbound Fleet evidence")
    raw = get(path + "/zip")
    require(release.digest(raw) == ref["artifactDigest"], "Fleet archive digest changed")
    return raw


def require_unsubmitted(raw, attempt, state_uid, generation):
    """A not-found read alone cannot resolve a lost submission response."""
    cfg = attempt["config"]
    uid = cfg["nodeUID"]
    require(zipfile.is_zipfile(io.BytesIO(raw)), "invalid Fleet archive")
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        def read(name):
            name += ".json"
            require(archive.namelist().count(name) == 1 and archive.getinfo(name).file_size <= 1 << 20,
                    "missing or ambiguous handoff evidence")
            return json.loads(archive.read(name))
        delivery, result, evidence = read("dispatch"), read("result"), read("guardian")
        require(read("handoff") == cfg and delivery["stateUID"] == state_uid
                and delivery["key"] == {k: cfg[k] for k in ("group", "node", "nodeUID")}
                and delivery["attempt"] == {k: v for k, v in attempt.items() if k not in ("phase", "detail", "at")}
                and result["attempts"][uid] == attempt and attempt["phase"] == "blocked"
                and result["generation"] < generation, "failed delivery does not match the pending Fleet operation")
    # The immutable v2 file records qualification before sealing and the
    # submitted digest before claim. Reject unknown milestones and fields.
    evidence.pop("observation_error", None)
    require(evidence == {
        "schema": "fugue.node-worker-handoff-evidence/v2", "source_commit": attempt["commit"],
        "declaration_digest": attempt["input"], "evidence_protocol": "independent_canary_v1",
        "guardian": handoff.NO_SUBMISSION, "observation": "querying_submission"},
        "archive does not prove a stop before qualification and claim")


def require_handoff_identity(journal, attempt):
    cfg = attempt["config"]
    require(journal["service_uid"] == cfg["front"]["uid"] and journal["probe_service_uid"] == cfg["probeIngress"]["uid"]
            and journal["expected"] == cfg["expected"] and journal.get("fixed_rotation") is True
            and journal["candidate_component"] == cfg["candidate"]["component"]
            and journal["release_digest"] == cfg["candidate"]["releaseDigest"]
            and journal["candidate"] == handoff.candidate_wire(cfg["candidate"])
            and journal["predecessor_worker_uid"] == attempt["before"]["workerUID"]
            and journal["predecessor_process"] == attempt["before"]["workerProcess"]
            and journal["candidate_worker_uid"] == attempt["candidate"]["podUID"]
            and journal["candidate_process"] == attempt["candidate"]["process"], "unrelated Guardian handoff")


def outcome(v, attempt, *, recovery=None, state_uid=None, generation=None):
    """Recover an uncertain claim by reading its exact Guardian operation only."""
    cfg = attempt["config"]
    require(transport.digest(cfg) == attempt["input"], "Worker declaration digest changed")
    cluster = handoff.ActiveCluster(cfg)
    guardian = cluster.deployment_actor(cfg["guardian"], "release-guardian")
    raw = cluster.exec_guardian(guardian, "node-worker-status", b"", cfg["group"], attempt["commit"], attempt["input"])
    status = json.loads(raw)
    if (status == handoff.NO_SUBMISSION and recovery and recovery["declaration"] == attempt["input"]
            and attempt["commit"] != os.environ["GITHUB_SHA"] and state_uid):
        require(not submission_reserved(cfg["namespace"], cfg["group"], attempt["commit"]),
                "prior Worker submission has a reservation")
        require_unsubmitted(read_failed_handoff(recovery, attempt), attempt, state_uid, generation)
        return "unsubmitted"
    if status["phase"] not in ("claimed", "archived"):
        return None
    journal, plan, result = status["journal"], status["plan"], status.get("result") or {}
    digest = status["journal_digest"]
    require(handoff.matches(handoff.DIGEST, digest) and plan["journal_digest"] == digest == journal["digest"]
            and plan["source_commit"] == attempt["commit"] and plan["declaration_digest"] == attempt["input"]
            and plan["probe_protocol"] == cfg["evidenceProtocol"] and plan["scope"] == "node_local_keep_predecessor"
            and not plan.get("retirement") and journal["node_uid"] == v["nodeUID"]
            and journal["recipient"]["node"] == v["node"] and journal["recipient"]["group"] == v["group"]
            and journal["recipient"]["pod_uid"] == handoff.obj_uid(v["tcp"])
            and attempt.get("submittedJournal", digest) == digest, "unrelated Guardian operation")
    require_handoff_identity(journal, attempt)
    if status["phase"] == "archived" and result.get("outcome") == "expired_without_cutover":
        require(result["journal_digest"] == digest and result["activation"] == v["active"] == journal["expected"]
                and journal["predecessor_worker_uid"] == handoff.obj_uid(v["worker"])
                and journal["predecessor_process"] == handoff.worker_process(v["worker"])
                and not status.get("front_drain") and not result.get("witness") and not result.get("drain_start"),
                "expired handoff does not prove the original Worker is still serving")
        attempt.update(journal=digest)
        return "expired_without_cutover"
    if result.get("outcome") != "verified":
        return None
    require(result["journal_digest"] == digest and result["activation"] == v["active"]
            and v["active"]["generation"] == cfg["expected"]["generation"] + 1
            and journal["candidate_worker_uid"] == handoff.obj_uid(v["worker"])
            and journal["candidate_process"] == handoff.worker_process(v["worker"]),
            "Guardian result and serving Worker disagree")
    drain = status.get("front_drain")
    if drain:
        require(drain["journal_digest"] == digest and drain["front_uid"] == handoff.obj_uid(v["tcp"])
                and drain["generation"] == v["active"]["generation"], "drain belongs to another activation")
        idle.require_drain_count(result, drain, natural=cfg.get("drainMode") == "natural")
    elif status["phase"] == "archived":
        return None
    attempt.update(journal=digest, drain="complete" if drain else "retained")
    return "verified"
