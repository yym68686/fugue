"""Reconcile a bounded node upgrade. Called only by the locked native publisher."""
import argparse
import json
import os
import re
from pathlib import Path
import subprocess
import time

from scripts import check_http3_ingress as ingress
from scripts import edge_fleet_release as release
from scripts import edge_fleet_front as fronts
from scripts import edge_fleet_retirement as retirement
from scripts import edge_fleet_worker as workers
from scripts import edge_fleet_access as paths
from scripts import reconcile_front_probe_transport as transport
from scripts import edge_fleet_plan as planner
from scripts import edge_fleet_host as hosts
from scripts import edge_host_checkpoint as checkpoints
from scripts import edge_fleet_gateway_access as private_access
from scripts import edge_fleet_gateway as gateway
from scripts.edge_fleet_plan import ACTIONS, COMPONENT_ACTIONS, SELECTORS
from scripts.edge_fleet import (ANNOUNCEMENT, COMPONENT, FleetInventory, withdrawn_service, POLICY, WIRE, capabilities, eligibility, front, handoff,
                                node_key, node_view, observed_features, participation, ready_for, release_of, require, selected,
                                validate, worker_on)
from scripts.edge_fleet_worker import retained_drain as remaining
from scripts.edge_fleet_ingress import listener_budget, listener_pins, memory_mib

from scripts.edge_fleet_release import STATE, LABELS, SCHEMA, probe_public
from scripts import edge_host_ssh

INPUTS = [str(POLICY), str(hosts.HOSTS), str(private_access.ACCESS), str(private_access.PAIRING),
          str(edge_host_ssh.CONFIG), str(edge_host_ssh.RUNTIME), "scripts/stage_managed_ssh_fronts.py",
          "scripts/observe_managed_ssh_front.py", "scripts/reconcile_managed_ssh_runtime.py",
          "scripts/edge_gateway_pair.py", "scripts/edge_host_*.py",
          "internal/api/internal/nodeinstaller/edge_host_exit.py", WIRE, "scripts/edge_fleet*.py", "scripts/reconcile_edge_fleet.py",
          "cmd/fugue-edge-fleet-probe", "cmd/fugue-declarative-release", "internal/declarativerelease",
          "scripts/check_http3_ingress.py", "scripts/http3_worker_access.py", "scripts/replace_idle_worker_slot.py",
          "scripts/check_unselected_front_roll.py", "scripts/run_node_worker_handoff.py", "scripts/retire_front_hostport.py",
          "scripts/observe_front_candidate.py", "scripts/reconcile_front_probe_transport.py", "scripts/edge_node_participation.py",
          "scripts/verify_front_rollout_images.py", "scripts/verify_registry_image.py", "scripts/check_unselected_dns_roll.py",
          "scripts/replace_front_executor.py", "scripts/node_worker_handoff.py", "scripts/observe_diagnostic_front.py",
          "scripts/front_activation_witness.py", "scripts/front_connection_witness.py", "scripts/read_front_conntrack.py",
          "scripts/observe_front_node_conntrack.py", "scripts/verify_diagnostic_candidate.py", "scripts/stage_front_serving_transport.py",
          "scripts/handoff_front_serving_transport.py", "scripts/prepare_passive_asn_server_diagnostics.py",
          "scripts/prepare_observation_worker_diagnostic_wiring.py", "scripts/retire_edge_workloads.py",
          "scripts/reconcile_passive_asn_front_policy.py", "scripts/passive_asn_backend_policy.py",
          "deploy/releases/observation-identity", "deploy/releases/edge-groups.json",
          "deploy/releases/edge-worker-*/idle-slot.json", "deploy/environments/production/edge-workload-retire/config.json",
          "deploy/releases/guardian/resources.json", "internal/releaseguardian", "internal/edgegroupfront",
          "go.mod", "go.sum"]
STALE_WITNESS_SECONDS = 1800


def utc():
    return front.now().isoformat(timespec="seconds")


def list_items(*args):
    result = ingress.kubectl("get", *args, "-o", "json")
    require(not result.get("metadata", {}).get("continue"), "incomplete Kubernetes inventory")
    return result["items"]


def services(ns):
    return list_items("services", "-n", ns), list_items("endpointslices", "-n", ns)


def view_of(policy, node, svcs, endpoints):
    name, ns = node["metadata"]["name"], policy["namespace"]
    pods = list_items("pods", "-n", ns, "--field-selector", "spec.nodeName=" + name)
    svc = participation.node_service(svcs, name)
    require(svc, "node has no serving Front")
    tcp = selected(svc, pods, endpoints)
    active = front.state({"namespace": ns, "activationPath": handoff.STATE, "group": node_key(node)["group"]}, tcp)
    return node_view(policy, node, svcs, endpoints, pods, active, observe_listener=True)


def current(policy, key):
    node = ingress.kubectl("get", "node", key["node"], "-o", "json")
    require(node_key(node) == key and not eligibility(node), "node admission changed")
    svcs, endpoints = services(policy["namespace"])
    v = view_of(policy, node, svcs, endpoints)
    return v, capabilities(policy, v, svcs, endpoints)


def require_handoff_window(policy, cfg):
    """Explicit handoffs share the planner's receiver and withdrawal checks."""
    if not gateway.assignment(policy, cfg):
        return
    require(cfg["namespace"] == policy["namespace"], "wrong gateway namespace")
    key = {k: cfg[k] for k in ("node", "nodeUID", "group")}
    view, _ = current(policy, key)
    window = private_access.receiver_window(policy, view, "handoff_worker")
    if not planner.gateway_ready(window):
        raise ValueError(window["state"])
    require(cfg.get("fixedRotation") is True and
            cfg.get("evidenceProtocol") == "independent_canary_v1" and cfg["expected"] == view["active"],
            "gateway handoff requires the active fixed Worker and independent proof")
    candidate = cfg["candidate"]
    slot = workers.slot_state(policy, view, history=False)
    require(slot["present"] and slot["compatible"] and slot["slot"] == candidate["slot"] and
            slot["version"] == {"revision": candidate["source"], "digest": candidate["imageDigest"]},
            "candidate lacks the verified gateway identity")


def listener_status(v, path):
    name = v["listener"]["metadata"]["name"]
    return front.read_text("get", "--raw", f"/api/v1/namespaces/{v['namespace']}/pods/{name}:7834/proxy/{path}")


def memory_ready(v):
    summary = ingress.kubectl("get", "--raw", f"/api/v1/nodes/{v['node']}/proxy/stats/summary?only_cpu_and_memory=true")
    node = summary["node"]
    memory = node["memory"]
    age = (front.now() - front.timestamp(memory["time"])).total_seconds()
    require(node["nodeName"] == v["node"] and -30 <= age <= 120, "stale node memory sample")
    # The old Pod stays ready during rollout. Leave the kubelet's eviction
    # headroom intact even at the replacement container's full limit.
    return memory["availableBytes"] >= (100 + memory_mib(listener_budget(v)[0]["limits"]["memory"])) * 2**20


def listener_check(policy, v, caps):
    if v["listener"] and release.ahead_of_policy(policy, v["versions"]["http3"]):
        return {"ahead": True}
    announcing = bool(v["listener"] and (caps["discoveryWorker"] or v.get("discoveryEnabled")))
    sessions = {}
    if v["listener"] and not announcing:
        sessions = ingress.listener_sessions(listener_status(v, "metrics"))
    check = {"ahead": False, "announcing": announcing, "sessions": sessions}
    if not announcing and not any(sessions.values()):
        check["headroom"] = memory_ready(v)
    return check


def status(v, caps):
    return {**node_key(v["inventory"]), "versions": v["versions"],
            "observedFeatures": observed_features(v, caps), "activation": v["active"]["generation"],
            "selection": transport.digest(listener_pins(v))}


def public_state(policy, v, old, facts, probe):
    witness = old.get("witness")
    if (not witness or old.get("next") == "wait_for_public_witness"
            or old.get("selection") != facts["selection"] or old.get("activation") != facts["activation"]
            or old.get("capabilities") != facts["capabilities"] or old.get("reason") == "announcement_pending"
            or not 0 <= (front.now() - front.timestamp(witness["at"])).total_seconds() < STALE_WITNESS_SECONDS):
        witness = probe_public(policy, v, probe)
    return witness


def observe(policy, v, caps, old, probe):
    facts = {**status(v, caps), "capabilities": caps, "rolloutDeclared": "rollout" in policy,
             "listenerUnready": bool(v.get("listenerUnready"))}
    if facts["listenerUnready"] or not caps["workerAuthorities"]:
        return facts
    facts["listenerReady"] = ready_for(json.loads(listener_status(v, "readyz")), v, v["active"])
    if not facts["listenerReady"]:
        return facts
    witness = public_state(policy, v, old, facts, probe)
    facts.update(witness=witness, observedFeatures=observed_features(v, caps, witness), guard=remaining(v))
    if facts["rolloutDeclared"]:
        facts["probe"] = fronts.probe_state(v)
        pod = fronts.standby_front(v) if facts["probe"]["follows"] else None
        facts["staticStandby"] = caps["fixedRotation"] and fronts.static_standby(pod)
        if not all(caps.values()) or not facts["probe"]["follows"] or facts["staticStandby"]:
            if pod and (planner.needs_front(caps) or facts["staticStandby"]):
                facts["standby"] = fronts.candidate(policy, v, pod)
            facts["idleSlot"] = workers.slot_state(policy, v, history=not facts["guard"] and not caps["discoveryWorker"])
    return facts


def decide(policy, v, caps, old, probe):
    facts = observe(policy, v, caps, old, probe)
    _, action = planner.candidate(facts)
    if action == "release_listener":
        facts["listenerCheck"] = listener_check(policy, v, caps)
    elif action in ("release_front", "handoff_worker"):
        pod = fronts.standby_front(v)
        facts["sessions"] = fronts.sessions(v, pod) if pod else 0
        if (facts["sessions"] and caps["fixedRotation"] and not facts["guard"] and fronts.ready(pod)
                and fronts.bounded(pod) and policy["rollout"].get("frontDrainSeconds")):
            facts["frontDrain"], facts["frontDue"] = retirement.observe(
                policy, v, pod, old.get("frontDrain"), before(v), facts["sessions"])
        if action == "handoff_worker" and not facts["sessions"]:
            facts["path"] = paths.missing(v, facts["idleSlot"]["slot"])
    elif action in SELECTORS:
        selected = v["tcp"] if action == "follow_probe" else fronts.standby_front(v)
        facts["admission"] = fronts.pending_admission(selected)
    elif action == "check_listener_egress":
        facts["path"] = paths.missing(v, v["active"]["active_slot"])
    if action in ("handoff_worker", "release_worker"):
        window = private_access.receiver_window(policy, v, action)
        if window:
            facts["gatewaySender"] = window
    return {**facts, **planner.plan(facts)}


def decision_identity(row):
    fields = ("nodeUID", "group", "reason", "next", "selection", "activation", "versions", "capabilities",
              "observedFeatures", "probe", "idleSlot", "standby", "admission", "path", "frontDrain", "gatewaySender")
    return [row.get(k) for k in fields] + [(row.get("guard") or {}).get("journal")]


def changed(old, row):
    # Reusing an observation does not manufacture freshness or an extra CAS.
    if {k: v for k, v in old.items() if k not in ("changedAt", "observedAt")} == row:
        return old
    now = front.now().isoformat()
    since = old.get("changedAt") if decision_identity(old) == decision_identity(row) else None
    return {**row, "changedAt": since or now, "observedAt": now}


def inspect(policy, node, svcs, endpoints, old, probe):
    key = node_key(node)
    wait = eligibility(node)
    if wait:
        return {**key, "reason": wait, "next": "wait_for_admission"}, None
    service = participation.node_service(svcs, key["node"])
    if not service:
        return {**key, "reason": "no_serving_front", "next": "wait_for_enrollment"}, None
    if withdrawn_service(service, node):
        return {**key, "reason": "dedicated_host_handoff", "next": "wait_for_admission"}, None
    v = view_of(policy, node, svcs, endpoints)
    caps = capabilities(policy, v, svcs, endpoints)
    return decide(policy, v, caps, old, probe), v


def load_state(policy, cm, event, commit, engine):
    digest = release.digest(POLICY.read_bytes())
    attempts = {}
    drains = {}
    rotation = []
    if cm:
        require(cm["metadata"]["labels"] == LABELS and "state.json" in cm["data"], "foreign fleet status")
        old = json.loads(cm["data"]["state.json"])
        require(old["schema"] == SCHEMA and old["generation"] <= policy["generation"], "fleet policy rollback")
        # Changing compatibility cannot settle a write whose result is unknown.
        # A blocked preflight made no write and can use a new policy.
        for uid, attempt in old["attempts"].items():
            if attempt["phase"] in ("applying", "blocked", "external_pending"):
                attempts[uid] = attempt
            elif attempt["phase"] == "prepare_blocked" and "predecessor" in attempt:
                attempts[uid] = attempt["predecessor"]
        # A new runner or image policy must not restart every grace period.
        # Only the exact process, ingress identities and probe routes can reuse it.
        drains = {uid: {"frontDrain": row["frontDrain"]} for uid, row in old["nodes"].items() if row.get("frontDrain")}
        if old["generation"] == policy["generation"]:
            require(old["policyDigest"] == digest, "policy bytes changed without generation advance")
            # Fairness belongs to this campaign. Only pending writes and
            # protected drains survive a change of the requested objective.
            rotation = planner.rotation(old)
            if old["engineDigest"] == engine:
                return {**old, "rotation": rotation}
    if event != "push":
        return None
    return {"schema": SCHEMA, "generation": policy["generation"], "policyDigest": digest,
            "desiredFeatures": policy["features"], "target": policy["target"],
            "engineDigest": engine, "commit": commit, "nodes": drains, "attempts": attempts, "rotation": rotation}


def store(ns, state, old):
    data = {"state.json": front.canonical(state)}
    if old and data == old["data"]:
        return old
    meta = {"name": STATE, "namespace": ns, "labels": LABELS}
    if old:
        meta.update({k: old["metadata"][k] for k in ("uid", "resourceVersion")})
    obj = {"apiVersion": "v1", "kind": "ConfigMap", "metadata": meta, "data": data}
    require(len(data["state.json"]) < 1 << 20, "fleet status exceeds ConfigMap limits")
    saved = transport.kubectl("replace" if old else "create", "-f", "-", "-o", "json", body=front.canonical(obj))
    require(saved["data"] == data and saved["metadata"]["labels"] == LABELS, "fleet status CAS failed")
    return saved


def ensure_current(tool, phase):
    from deploy.native.attempt import require_attempt
    commit = require_attempt()
    require(release.command(["git", "rev-parse", "HEAD"]) == commit
            and not release.command(["git", "status", "--porcelain", "--untracked-files=no"]), "unclean release checkout")
    release.command(["git", "fetch", "--no-tags", "origin", "main"])
    release.command(["git", "merge-base", "--is-ancestor", commit, "origin/main"])
    changed = release.command(["git", "diff", "--name-only", "HEAD", "origin/main", "--", *INPUTS]).splitlines()
    if changed:
        require(phase in ("plan", "continue-plan", "extra-plan"), "release plan inputs advanced before execution")
        return None, changed
    lane = release.command([tool, "fleet-lane"])
    files = release.command(["git", "ls-files", "-s", "--", *INPUTS])
    return release.digest((lane + "\n" + files).encode()), []


def write(path, doc):
    path.write_text(front.canonical(doc) + "\n")


def superseded_plan(work, changed_inputs, *, worker_main=None):
    # Release Query accepts a zero-write receipt only as the sole step
    # artifact. The checkout belongs to this attempt, even if the active
    # policy and engine were installed by an earlier main revision.
    detail = {"schema": "fugue.edge-fleet-superseded/v1", "commit": os.environ["FUGUE_FLEET_COMMIT"],
              "changedInputs": changed_inputs, "writes": 0, "next": "use the current main workflow"}
    if worker_main:
        detail.update(main=worker_main, action="release_worker")
    write(work / "superseded.json", detail)
    print(front.canonical(detail), flush=True)


def report(work, state, stage):
    write(work / (stage + ".json"), state)
    with open(os.environ["FUGUE_FLEET_SUMMARY"], "a") as summary:
        print(f"### Edge fleet {state['generation']} · {stage}\n", file=summary)
        print("| Node | Rotation / authorities / Alt-Svc | Observed | Next | Activation |\n|---|---|---|---|---|", file=summary)
        for row in state["nodes"].values():
            versions = row.get("observedFeatures", {})
            shown = " / ".join(str(versions.get(k, "–")) for k in ("fixedWorkerRotation", "http3WorkerAuthorities", "verifiedAltSvc"))
            print(f"| {row['node']} | {shown} | {row['reason']} | {row['next']} | {row.get('activation', '')} |", file=summary)
            print(front.canonical(row), flush=True)


def error_detail(exc):
    if isinstance(exc, subprocess.CalledProcessError):
        return f"{Path(exc.cmd[0]).name} exited {exc.returncode}"
    return (type(exc).__name__ + ": " + str(exc))[:300]


def before(v):
    """Include process identity even when Kubernetes keeps the same Pod UID."""
    pins = {"serving": fronts.service_id(v["serving"]), "frontUID": handoff.obj_uid(v["tcp"]),
            "frontProcess": transport.digest(handoff.process(v["tcp"], "edge-front")),
            "workerUID": handoff.obj_uid(v["worker"]), "workerProcess": handoff.worker_process(v["worker"]),
            "activation": transport.digest(v["active"]), "listener": None}
    if v["listener"]:
        process = handoff.process(v["listener"], "http3")
        # Readiness can change while the very same process regains access.
        process.pop("ready")
        pins["listener"] = {"podUID": handoff.obj_uid(v["listener"]), "service": handoff.obj_uid(v["udp"]),
                            "process": transport.digest(process)}
    return pins


def unchanged(v, attempt):
    allowed = {"release_listener": {"listener"}, "select_front": {"serving", "frontUID", "frontProcess"},
               "handoff_worker": {"workerUID", "workerProcess", "activation"}}
    now = before(v)
    return all(now[k] == value for k, value in attempt["before"].items()
               if k not in allowed.get(attempt["action"], ()))


def fingerprint(row):
    # Timestamps, samples and fluctuating drain counts do not re-arm a failed preparation.
    fields = ("nodeUID", "group", "selection", "activation", "versions", "next", "probe", "idleSlot", "standby", "path", "frontDrain")
    relevant = {k: row.get(k) for k in fields}
    if "gatewaySender" in row:
        relevant["gatewaySender"] = row["gatewaySender"]
    relevant["journal"] = (row.get("guard") or {}).get("journal")
    return transport.digest(relevant)


def release_observed(policy, v, row, attempt, tool):
    action = attempt.get("action", "release_listener")
    if action == "release_listener":
        if not row["capabilities"]["workerAuthorities"] or "witness" not in row:
            return False
        pod, version = v["listener"], v["versions"]["http3"]
        if attempt.get("before", {}).get("listener") and handoff.obj_uid(v["udp"]) != attempt["before"]["listener"]["service"]:
            return False
    elif action == "release_front":
        pod = fronts.standby_front(v)
        if not pod or not fronts.ready(pod) or not fronts.process_probes(pod):
            return False
        info = fronts.candidate(policy, v, pod)
        version = info["version"]
        if not info["compatible"] or handoff.ActiveCluster(v).native(pod, "--worker-fixed-rotation") != v["active"]:
            return False
    else:
        require(action == "release_worker", "unknown component action")
        pod = worker_on(v["local"], attempt["slot"])
        version = release_of(pod, "edge", policy)
    if version != attempt["target"] or ("component" in attempt and pod["metadata"]["labels"][COMPONENT] != attempt["component"]):
        return False
    if action == "release_worker":
        workers.verified_worker(policy, pod, tool, plan_digest=attempt["plan"])
    else:
        release.predecessor(policy["namespace"], pod, version, plan_digest=attempt.get("plan"))
    return True


def preparation_hold(attempt):
    wait = "wait_for_public_witness" if attempt.get("awaitPublicWitness") else "wait_for_changed_inputs"
    return {"reason": "prepare_blocked", "next": wait, "detail": attempt["detail"]}


def resume(policy, v, row, attempt, tool=None, *, state_uid=None):
    if not attempt or not v or attempt["phase"] == "verified":
        return row
    if attempt["phase"] == "prepare_blocked":
        if attempt.get("fingerprint") == fingerprint(row):
            if attempt.get("awaitPublicWitness") and "predecessor" not in attempt and row["next"] == "handoff_worker":
                witness = row.get("witness")
                if witness and front.timestamp(witness["at"]) > front.timestamp(attempt["at"]):
                    return row
            return {**row, **preparation_hold(attempt)}
        attempt = attempt.get("predecessor")
        if not attempt:
            return row
    if attempt["phase"] == "external_pending":
        # A missing finish job can only request another public read. The
        # original write and its short-lived compensation authority expire.
        started = attempt.get("review", {}).get("at", attempt["at"])
        if (front.now() - front.timestamp(started)).total_seconds() < 1800:
            return {**row, "reason": "external_pending", "next": "wait_for_external_proof"}
        if attempt.get("localDigest") and not attempt.get("review") and unchanged(v, attempt):
            fronts.verify_selection(v, attempt)
            return {**row, "reason": "external_stale", "next": "review_selector"}
        return {**row, "reason": "unresolved_attempt", "next": "reconcile_release_record"}
    action = attempt.get("action", "release_listener")
    if action in SELECTORS and attempt["phase"] == "blocked" and attempt.get("recovery") == "unchanged":
        # Recovery compared the exact live Service with the archived baseline.
        # Only an explicit reference to that baseline can start a new preflight.
        # A failed replacement gets a fresh baseline and cannot reuse this grant.
        baseline = policy.get("rollout", {}).get("resumeUnchangedSelector")
        if (baseline and baseline == attempt["baseline"] and row["next"] == action
                and fingerprint(row) == attempt["fingerprint"] and before(v) == attempt["before"]
                and fronts.selection(policy, v, action) == attempt["config"]):
            return {**row, "priorBaseline": baseline}
    if action not in SELECTORS and ("before" not in attempt or unchanged(v, attempt)):
        if action == "handoff_worker":
            recovery = policy.get("rollout", {}).get("resumeUnsubmitted")
            outcome = workers.outcome(v, attempt, recovery=recovery, state_uid=state_uid,
                                      generation=policy["generation"])
            if outcome == "unsubmitted":
                require(before(v) == attempt["before"] and row.get("idleSlot") == attempt["candidate"]
                        and row["next"] == "handoff_worker" and not row.get("guard"),
                        "unsubmitted Worker handoff changed before recovery")
                return {**row, "priorInput": attempt["input"],
                        "priorPublication": attempt["config"]["candidate"]["bundleGeneration"]}
            if outcome == "expired_without_cutover":
                # Expiry resolves the old operation only. A new declaration must
                # name that exact archive and pass the normal live preflight.
                digest = attempt["journal"]
                if digest not in policy.get("rollout", {}).get("resumeExpired", ()) or attempt["commit"] == os.environ["FUGUE_FLEET_COMMIT"]:
                    return {**row, "reason": outcome, "next": "wait_for_policy", "journal": digest}
                require(before(v) == attempt["before"] and row.get("idleSlot") == attempt["candidate"]
                        and row["next"] == "handoff_worker" and not row.get("guard"),
                        "expired Worker handoff changed before recovery")
                return {**row, "priorJournal": digest, "priorInput": attempt["input"]}
            proven = outcome == "verified"
        elif action == retirement.ACTION:
            proven = retirement.observed(policy, v, attempt["config"])
        elif action == paths.ACTION:
            proven = paths.observed(v, row, attempt)
        else:
            proven = release_observed(policy, v, row, attempt, tool)
        if proven:
            attempt.update(phase="verified", observedAt=utc())
            return row
    return {**row, "reason": "unresolved_attempt", "next": "reconcile_release_record"}


def component_inputs(policy, v, row, tool):
    action = row["next"]
    if action == "release_listener":
        return release.declaration(policy, v)
    if action == "release_front":
        return fronts.declaration(policy, v, row.get("guard"))
    require(action == "release_worker", "unsupported release")
    return workers.declaration(policy, v, row["idleSlot"], tool)


def component_plan(policy, v, row, args, *, prepared=None):
    action, work = row["next"], args.work
    component, directory, files = component_inputs(policy, v, row, args.tool)
    release.persist(directory, files)
    if action == "release_listener":
        release.check_listener(directory, v)
    if not prepared:
        writer = release.prepare(policy, component, directory, work, args.tool)
        require(writer == ("fixed-worker" if action == "release_worker" else "direct"), "wrong component writer")
    plan = json.loads((work / "plan.json").read_text())
    pin = {"component": component, "input": directory.name, "plan": plan["planDigest"],
           "target": {k: policy["target"][k] for k in ("revision", "digest")},
           "execution": release.digest((work / "execution" / "execution-plan.json").read_bytes())}
    if action == "release_worker":
        pin["slot"] = row["idleSlot"]["slot"]
    require(all((work / "declaration" / name).read_bytes() == raw for name, raw in files.items())
            and json.loads((work / "execution" / "release-plan.json").read_text()) == plan,
            "execution differs from the prepared declaration")
    if prepared:
        require(all(prepared.get(k) == value for k, value in pin.items()), "release changed after preparation")
    if action == "release_front":
        fronts.check_standby(directory, component, policy, work, images=not prepared)
    if action == "release_worker" and prepared:
        release.command(["git", "fetch", "--no-tags", "origin", "main"])
        release.command([args.tool, "verify-worker-inputs", work / "plan.json", component,
                         release.command(["git", "rev-parse", "FETCH_HEAD"])])
    return pin


def prepare(policy, v, row, args):
    action, work = row["next"], args.work
    attempt = {"action": action, "before": before(v), "fingerprint": fingerprint(row),
               "commit": os.environ["FUGUE_FLEET_COMMIT"], "run": os.environ["FUGUE_FLEET_RUN"],
               "runAttempt": os.environ["FUGUE_FLEET_ATTEMPT"]}
    if action in COMPONENT_ACTIONS:
        attempt.update(component_plan(policy, v, row, args))
    elif action == retirement.ACTION:
        config = retirement.plan(policy, v, row["frontDrain"])
        retirement.submit(config["request"], preview=True)
        attempt.update(config=config, input=transport.digest(config))
    elif action == paths.ACTION:
        config = paths.declaration(policy, v, row["path"], args.tool)
        paths.create(config, preview=True)
        write(work / "grant.json", config)
        attempt.update(config=config, input=transport.digest(config), path=row["path"],
                       listener=v["listener"]["metadata"]["name"])
    elif action in SELECTORS:
        config = fronts.selection(policy, v, action)
        write(work / "selector.json", config)
        evidence = fronts.replacement.prepare_with_transport_retry(config)
        if "priorBaseline" in row:
            require(evidence["digest"] != row["priorBaseline"], "unchanged selector requires fresh observations")
            attempt["priorBaseline"] = row["priorBaseline"]
        write(work / "baseline.json", evidence)
        attempt.update(config=config, input=transport.digest(config), baseline=evidence["digest"],
                       candidateUID=evidence["candidate_uid"], oldUID=evidence["old_uid"],
                       selected=fronts.selection_witness(config, evidence))
    else:
        require(action == "handoff_worker", "unknown transition")
        config = workers.handoff_config(policy, v, row["idleSlot"], args.tool)
        write(work / "handoff.json", config)
        handoff.validate_declaration(work / "handoff.json")
        attempt.update(config=config, input=transport.digest(config), candidate=row["idleSlot"])
        if "priorInput" in row:
            require(attempt["input"] != row["priorInput"], "unchanged Worker declaration")
            attempt["priorInput"] = row["priorInput"]
            if "priorJournal" in row:
                attempt["priorJournal"] = row["priorJournal"]
            else:
                require(handoff.publication_advanced(row["priorPublication"], config["candidate"]["bundleGeneration"]),
                        "unsubmitted handoff requires a newer publication")
    return attempt


def emit(name):
    with open(os.environ["FUGUE_FLEET_OUTPUT"], "a") as out:
        print(name + "=true", file=out)


def stop_reason(state):
    if any(a["phase"] != "verified" for a in state["attempts"].values()):
        return "await_receipt"
    for row in state["nodes"].values():
        if row["reason"] == "observation_failed":
            return "observation_failed"
        if row.get("guard") or row.get("frontDrain") or row.get("next") == "wait_for_guardian_archive":
            return "await_drain"
    return ""


def continuation(state, uid, elapsed):
    # Reserve 25 of 30 minutes for Guardian, verification and archive.
    if not 0 <= elapsed < 300:
        return "budget_exhausted"
    reason = stop_reason(state)
    if reason:
        return reason
    attempt = state["attempts"].get(uid, {})
    rows = state["nodes"]
    if attempt.get("phase") != "verified" or uid not in rows:
        return "await_receipt"
    # Complete the network path of the *same idle process* in this turn.
    # It has no public selector. Other nodes keep their place in the queue.
    if attempt.get("action") == "release_worker":
        row = rows[uid]
        gap = row.get("path") or {}
        idle = row.get("idleSlot") or {}
        if (row["next"] == paths.ACTION and gap.get("reason") == "listener_egress_missing"
                and idle.get("compatible") is True and idle.get("present") is True
                and idle.get("version") == attempt.get("target") and attempt.get("target") is not None
                and idle.get("slot") == attempt.get("slot")
                and all(gap.get(k) and gap[k] == idle.get(k) for k in ("slot", "podUID", "process"))):
            return "continue"
        return "no_bound_grant"
    if attempt.get("action") not in ("release_listener", paths.ACTION) or rows[uid]["next"] != "handoff_worker":
        return "no_bound_handoff"
    # Stricter than the normal oldest-first selection. Yield to *any*
    # other actionable node even if this node would win a timestamp tie.
    ready = [key for key, row in rows.items() if row["next"] in ACTIONS or row["next"] == "review_selector"]
    return "continue" if ready == [uid] else "yield_to_other_node"


def can_continue(state, uid, elapsed):
    return continuation(state, uid, elapsed) == "continue"


def independent_turn(state, owner):
    """One other idle-slot preparation. No selectors, handoff, retirement or recursive follow-up."""
    if stop_reason(state):
        return None
    rows = state["nodes"]
    uid = planner.schedule(rows, state["rotation"])["selected"]
    if not uid or uid == owner or rows[uid]["next"] not in ("release_worker", paths.ACTION):
        return None
    row = rows[uid]
    if row["next"] == paths.ACTION:
        gap, idle = row.get("path") or {}, row.get("idleSlot") or {}
        if (gap.get("reason") != "listener_egress_missing" or not idle.get("compatible") or not idle.get("present") or
                not all(gap.get(k) and gap[k] == idle.get(k) for k in ("slot", "podUID", "process"))):
            return None
    return {k: row[k] for k in ("nodeUID", "node", "group", "next")}


def next_round(state, uid, cm, args):
    age = int(round_age())
    reason = continuation(state, uid, age)
    decision = {"observedAt": utc(), "elapsedSeconds": age, "withinJobLimitSeconds": 300,
                "reason": reason, "owner": uid}
    if args.phase == "execute" and reason == "continue":
        emit("advance")
    elif args.phase == "extra-execute":
        decision["reason"] = "turn_limit"
    elif target := independent_turn(state, uid):
        decision.update(target=target, stateUID=cm["metadata"]["uid"], resourceVersion=cm["metadata"]["resourceVersion"],
                        run=os.environ["FUGUE_FLEET_RUN"], runAttempt=os.environ["FUGUE_FLEET_ATTEMPT"],
                        commit=os.environ["FUGUE_FLEET_COMMIT"])
        emit("extra")
    write(args.work / "budget.json", decision)


def extra_target(parent, state, cm):
    """Compare the previous job's immutable receipt with the current CAS state, never retry a stale plan."""
    if (parent / "continuation" / "budget.json").exists():
        parent = parent / "continuation"
    archived = json.loads((parent / "result.json").read_text())
    ticket = json.loads((parent / "budget.json").read_text())
    owner = ticket["owner"]
    for field, env in (("run", "FUGUE_FLEET_RUN"), ("runAttempt", "FUGUE_FLEET_ATTEMPT"), ("commit", "FUGUE_FLEET_COMMIT")):
        require(ticket[field] == os.environ[env] == archived["attempts"][owner][field], "foreign Fleet predecessor")
    require(ticket["target"] == independent_turn(archived, owner) and archived["attempts"][owner]["phase"] == "verified"
            and archived["attempts"][owner].get("observedAt"), "unverified Fleet predecessor")
    if (not cm or cm["metadata"]["uid"] != ticket["stateUID"] or
            cm["metadata"]["resourceVersion"] != ticket["resourceVersion"] or state != archived):
        return None
    return ticket["target"]


def round_age():
    return time.time() - int(os.environ["FLEET_STARTED"])


def preparation_failed(state, uid, row, exc):
    """Hold identical inputs, retaining the unresolved operation for revalidation."""
    detail = error_detail(exc)
    blocked = {"action": row["next"], "phase": "prepare_blocked", "at": utc(),
               "fingerprint": fingerprint(row), "detail": detail}
    prior = state["attempts"].get(uid, {})
    predecessor = prior.get("predecessor", prior)
    if predecessor.get("phase") in ("applying", "blocked"):
        blocked["predecessor"] = predecessor
    elif (isinstance(exc, handoff.PublicationTimeout) and row["next"] == "handoff_worker"
          and prior.get("fingerprint") != blocked["fingerprint"]):
        # Only the first missing read can be requalified. A second failure
        # on these inputs needs a structural change, even with new samples.
        blocked["awaitPublicWitness"] = True
    state["attempts"][uid] = blocked
    row.update(preparation_hold(blocked), changedAt=blocked["at"])


def plan(policy, state, cm, args, *, push_base=None, previous=None, extra=None):
    ns, work = policy["namespace"], args.work
    inventory = FleetInventory(*services(ns))
    nodes = list_items("nodes", "-l", "fugue.io/role.edge=true")
    rows, views = {}, {}
    for node in sorted(nodes, key=lambda n: n["metadata"]["name"]):
        key = node_key(node)
        uid = key["nodeUID"]
        prior = state["nodes"].get(uid, {})
        attempt = state["attempts"].get(uid)
        try:
            svcs, endpoints = inventory.for_node(node)
            row, v = inspect(policy, node, svcs, endpoints, prior, args.probe)
            row = resume(policy, v, row, attempt, args.tool, state_uid=cm["metadata"]["uid"] if cm else None)
            if row["next"] == "handoff_worker" and workers.submission_reserved(ns, key["group"], os.environ["FUGUE_FLEET_COMMIT"]):
                row = {**row, "reason": "submission_reserved", "next": "wait_for_new_commit"}
            views[uid] = v
        except (ValueError, KeyError, OSError, subprocess.SubprocessError, TypeError) as exc:
            row = {**key, "reason": "observation_failed", "next": "check_evidence", "detail": error_detail(exc)}
        rows[uid] = changed(prior, row)
    if previous and previous["action"] == "release_worker":
        uid = previous["key"]["nodeUID"]
        if rows.get(uid, {}).get("path") != state["nodes"][uid].get("path"):
            return
    state["rotation"] = planner.retained(planner.rotation(state), rows)
    state["nodes"] = rows
    selection = planner.schedule(rows, state["rotation"])
    if previous:
        owner = previous["key"]["nodeUID"]
        if not can_continue(state, owner, round_age()):
            return
        selection.update(selected=owner, reason="verified_continuation")
    if extra:
        if independent_turn(state, None) != extra or not 0 <= round_age() < 300:
            write(work / "stop.json", {"reason": "eligibility_changed", "observedAt": utc()})
            return
        selection["reason"] = "independent_turn"
    uid = selection["selected"]
    if uid and rows[uid]["next"] == "release_worker":
        # Generated Worker installations require the current main commit,
        # even when a newer change is outside the Fleet engine inputs.
        # ensure_current fetched main for this observation. The writer
        # fetches it independently just before the execution fence.
        head = release.command(["git", "rev-parse", "FETCH_HEAD"])
        if head != os.environ["FUGUE_FLEET_COMMIT"]:
            superseded_plan(work, ["refs/heads/main"], worker_main=head)
            print("A newer main commit superseded the Worker installation before preparation.")
            return
    # An obsolete installation must have exactly one zero-write receipt.
    # Host inventory and dispatch belong to the accepted plan only.
    if push_base is not None:
        require(not previous and not extra and re.fullmatch("[0-9a-f]{40}", push_base),
                "host and gateway declarations require the initial push predecessor")
        report_nodes = {n["metadata"]["uid"]: n for n in nodes}
        for dns_node in list_items("nodes", "-l", "fugue.io/role.dns=true"):
            report_nodes.setdefault(dns_node["metadata"]["uid"], dns_node)
        host_report = hosts.snapshot(report_nodes.values(), ns, list_items, utc(), os.environ["FUGUE_FLEET_COMMIT"])
        gateway_plan = private_access.prepare(policy, state, views, args.tool, base=push_base,
                                              head=os.environ["FUGUE_FLEET_COMMIT"], list_items=list_items)
        changing_host = not gateway_plan and hosts.changed(push_base)
        from scripts.edge_host_enrollment import CONFIG as enrollment_path, HOST_ADMIN
        admin = (os.environ.get("FUGUE_HOST_DECLARATION") == str(enrollment_path) and
                 json.loads(enrollment_path.read_bytes())["action"] in HOST_ADMIN)
        if changing_host or admin:
            intent = hosts.transition(json.loads(hosts.HOSTS.read_bytes()))
            if intent["action"] in hosts.TRAFFIC | hosts.STANDALONE:
                from scripts.edge_host_bindings import witness
                witness(host_report, intent, json.loads(private_access.PAIRING.read_bytes()), ns, list_items)
            if intent["action"] in hosts.STANDALONE:
                checkpoint = checkpoints.retained(ns, intent, os.environ["FUGUE_FLEET_REPOSITORY"])
                if checkpoint is not None:
                    host_report["checkpoint"] = checkpoint
        checkpoints.report_history(host_report, ns, os.environ.get("FUGUE_FLEET_REPOSITORY"), list_items)
        write(work / "host-inventory.json", host_report)
        ssh_plan = edge_host_ssh.plan(push_base, os.environ["FUGUE_FLEET_COMMIT"], ns, list_items)
        if ssh_plan:
            require(not changing_host and not gateway_plan, "independent SSH assignment required")
            store(ns, state, cm)
            report(work, state, "observations")
            write(work / "cluster-ssh-plan.json", ssh_plan)
            emit("dispatch")
            return
        if gateway_plan:
            report(work, state, "observations")
            write(work / "gateway-plan.json", gateway_plan)
            emit("dispatch")
            return
        # Signed host operations run only after this inventory has been archived.
        # Do not rotate a Worker under a host command in the same main push.
        if changing_host or os.environ.get("FUGUE_HOST_DECLARATION"):
            report(work, state, "observations")
            return
    write(work / "schedule.json", selection)
    report(work, state, "observations")
    cm = store(ns, state, cm)
    if not uid:
        require(not any(row["reason"] in ("unresolved_attempt", "observation_failed", "prepare_blocked")
                        for row in rows.values()), "incomplete fleet verification, see node observations")
        return
    v, row = views[uid], rows[uid]
    if row["next"] == "review_selector":
        attempt = state["attempts"][uid]
        attempt["review"] = {"run": os.environ["FUGUE_FLEET_RUN"], "runAttempt": os.environ["FUGUE_FLEET_ATTEMPT"],
                             "commit": os.environ["FUGUE_FLEET_COMMIT"], "at": utc()}
        cm = store(ns, state, cm)
        write(work / "selector.json", attempt["config"])
        write(work / "dispatch.json", {"key": node_key(v["inventory"]), "attempt": attempt,
                                      "stateUID": cm["metadata"]["uid"], "reviewOnly": True})
        emit("selector")
        return
    try:
        attempt = prepare(policy, v, row, args)
    except Exception as exc:
        if not previous:
            state["rotation"] = planner.after_turn(state["rotation"], row)
        preparation_failed(state, uid, row, exc)
        store(ns, state, cm)
        report(work, state, "result")
        raise
    delivery = {"key": node_key(v["inventory"]), "attempt": attempt,
                "stateUID": cm["metadata"]["uid"], "resourceVersion": cm["metadata"]["resourceVersion"]}
    if extra:
        delivery["independent"] = extra
    if previous:
        require(previous["key"] == delivery["key"] and attempt["action"] == row["next"],
                "continuation changed node or action")
        delivery["previous"] = previous
    write(work / "dispatch.json", delivery)
    emit("dispatch")
    if attempt["action"] in SELECTORS:
        emit("selector")


def verified_previous(state, cm, work):
    first = json.loads((work / "dispatch.json").read_text())
    saved = json.loads((work / "result.json").read_text())
    key = first["key"]
    uid = key["nodeUID"]
    receipt = saved["attempts"][uid]
    require("previous" not in first and not first.get("reviewOnly") and cm["metadata"]["uid"] == first["stateUID"]
            and receipt == state["attempts"][uid] and receipt.get("observedAt")
            and receipt["commit"] == os.environ["FUGUE_FLEET_COMMIT"] and receipt["run"] == os.environ["FUGUE_FLEET_RUN"]
            and receipt["runAttempt"] == os.environ["FUGUE_FLEET_ATTEMPT"]
            and all(receipt.get(k) == value for k, value in first["attempt"].items())
            and saved["engineDigest"] == state["engineDigest"] and saved["policyDigest"] == state["policyDigest"],
            "first dispatch is not the verified predecessor of this continuation")
    return {"key": key, "action": receipt["action"], "input": receipt["input"], "observedAt": receipt["observedAt"]}


def recheck(policy, state, cm, args, delivery):
    key, attempt = delivery["key"], delivery["attempt"]
    uid = key["nodeUID"]
    action = attempt["action"]
    require(cm and cm["metadata"]["uid"] == delivery["stateUID"]
            and cm["metadata"]["resourceVersion"] == delivery["resourceVersion"]
            and state["nodes"][uid]["next"] == action and action in ACTIONS
            and attempt["commit"] == os.environ["FUGUE_FLEET_COMMIT"] and attempt["run"] == os.environ["FUGUE_FLEET_RUN"]
            and attempt["runAttempt"] == os.environ["FUGUE_FLEET_ATTEMPT"], "fleet decision was superseded")
    v, caps = current(policy, key)
    prior = state["nodes"][uid] if action == retirement.ACTION else {}
    # Always re-probe the live public path even if the retirement clock is retained.
    row = decide(policy, v, caps, {"frontDrain": prior.get("frontDrain")}, args.probe)
    require(row["next"] == action and fingerprint(row) == attempt["fingerprint"] and before(v) == attempt["before"],
            "live release inputs changed")
    if action in COMPONENT_ACTIONS:
        component_plan(policy, v, row, args, prepared=attempt)
    elif action == retirement.ACTION:
        config = retirement.plan(policy, v, row["frontDrain"])
        require(attempt["config"] == config and attempt["input"] == transport.digest(config),
                "retiring Front or deadline changed")
    elif action == paths.ACTION:
        config = paths.declaration(policy, v, row["path"], args.tool)
        require(config == attempt["config"] == json.loads((args.work / "grant.json").read_text())
                and transport.digest(config) == attempt["input"] and row["path"] == attempt["path"]
                and v["listener"]["metadata"]["name"] == attempt["listener"], "listener grant changed")
    elif action in SELECTORS:
        config = fronts.selection(policy, v, action)
        evidence = json.loads((args.work / "baseline.json").read_text())
        require(config == attempt["config"] == json.loads((args.work / "selector.json").read_text())
                and transport.digest(config) == attempt["input"] and evidence["digest"] == attempt["baseline"],
                "selector input changed")
        fronts.replacement.validate_evidence(config, evidence)
    else:
        require(not workers.submission_reserved(policy["namespace"], key["group"], attempt["commit"]),
                "Guardian submission already reserved for this group and commit")
        planned = state["nodes"][uid]
        if "priorInput" in planned:
            saved = state["attempts"][uid]
            recovered = resume(policy, v, row, saved, args.tool, state_uid=cm["metadata"]["uid"])
            require(recovered.get("priorInput") == attempt.get("priorInput") == planned["priorInput"]
                    and recovered.get("priorJournal") == attempt.get("priorJournal") == planned.get("priorJournal")
                    and recovered.get("priorPublication") == planned.get("priorPublication")
                    and attempt["input"] != planned["priorInput"], "prior Worker evidence changed")
            if "priorPublication" in recovered:
                require(handoff.publication_advanced(recovered["priorPublication"],
                                                     attempt["config"]["candidate"]["bundleGeneration"]),
                        "recovery publication did not advance")
        config = workers.handoff_config(policy, v, row["idleSlot"], args.tool,
                                        pinned=attempt["config"]["candidate"]["bundleGeneration"])
        require(config == attempt["config"] == handoff.validate_declaration(args.work / "handoff.json")
                and transport.digest(config) == attempt["input"], "handoff input changed")
    return attempt


def dispatch(policy, attempt, args):
    action, work = attempt["action"], args.work
    if action == retirement.ACTION:
        attempt["retirement"] = retirement.execute(policy, attempt["config"], attempt["before"])
        return
    if action in SELECTORS:
        release.command(["python3", "-B", "-m", "scripts.replace_front_executor", "apply", work / "selector.json",
                         "--evidence", work / "baseline.json", "--result", work / "local.json"], timeout=540)
        receipt = json.loads((work / "local.json").read_text())
        require(receipt["result"] == "verified" and receipt["both_executors_retained"] is True
                and receipt["declaration_digest"] == attempt["input"]
                and receipt["generation"] == attempt["config"]["generation"], "unverified local selector change")
        attempt.update(phase="external_pending", localDigest=transport.digest(receipt))
        return
    if action == paths.ACTION:
        attempt["grantUID"] = paths.create(attempt["config"], preview=False)
        paths.wait_ready(attempt)
        return
    require(action in COMPONENT_ACTIONS, "component dispatch requires a component action")
    if action == "release_worker":
        release.command(["python3", "-B", "-m", "scripts.replace_idle_worker_slot", work / "declaration" / "idle-slot.json",
                         work / "execution", args.tool, work / "terminal.json", work / "worker.json"], timeout=1200)
        result = json.loads((work / "terminal.json").read_text())
    else:
        result = release.execute(work, args.tool)
    require(result["status"] == "verified" and result["component"] == attempt["component"]
            and result["configSha"] == attempt["target"]["revision"], "verified a different release")


def observe_dispatch(policy, key, action, probe):
    # Only the read may repeat. Discard partial protocol evidence and reload
    # the live selection before the second (and last) observation.
    after, caps = current(policy, key)
    try:
        row = decide(policy, after, caps, {}, probe)
    except release.PublicProbeDeadline as exc:
        print(f"{exc}. Rechecking the current receiver once.")
    else:
        if action != paths.ACTION or row["reason"] != "announcement_pending":
            return after, row
        time.sleep(6)  # One Worker sampling interval after the grant.
    after, caps = current(policy, key)
    return after, decide(policy, after, caps, {}, probe)


def apply(policy, state, cm, args):
    ns, work = policy["namespace"], args.work
    delivery = json.loads((work / "dispatch.json").read_text())
    key = delivery["key"]
    uid = key["nodeUID"]
    if args.phase == "continue-execute":
        require(delivery.get("previous") == verified_previous(state, cm, work.parent)
                and delivery["previous"]["key"] == key and delivery["attempt"]["action"] == state["nodes"][uid]["next"],
                "continuation does not match the verified first step")
        if not can_continue(state, uid, round_age()):
            return
    else:
        require("previous" not in delivery, "continuation must verify the first step")
    if args.phase == "extra-execute":
        require(delivery["attempt"]["action"] in ("release_worker", paths.ACTION)
                and delivery.get("independent") == {**key, "next": delivery["attempt"]["action"]}
                and not stop_reason(state) and not delivery.get("previous"),
                "independent turn lost its predecessor")
    attempt = recheck(policy, state, cm, args, delivery)
    if args.phase == "continue-execute" and not can_continue(state, uid, round_age()):
        return
    if args.phase == "extra-execute":
        require(0 <= round_age() < 300, "independent turn exceeded preparation budget")
    applying = False

    def begin_write(journal=None):
        nonlocal cm, applying
        if journal is not None:
            workers.require_handoff_identity(journal, attempt)
            require(journal["node_uid"] == uid and journal["recipient"]["node"] == key["node"]
                    and journal["recipient"]["group"] == key["group"]
                    and journal["recipient"]["pod_uid"] == attempt["before"]["frontUID"], "Front recipient changed")
            attempt["submittedJournal"] = journal["digest"]
        if args.phase in ("execute", "extra-execute"):
            state["rotation"] = planner.after_turn(state["rotation"], state["nodes"][uid])
        attempt.update(phase="applying", at=utc())
        state["attempts"][uid] = attempt
        cm = store(ns, state, cm)
        applying = True

    try:
        if attempt["action"] == "handoff_worker":
            handoff.run_independent(attempt["config"], work / "guardian.json", before_claim=begin_write)
            require(applying, "Guardian handoff did not cross the Fleet write fence")
        else:
            begin_write()
            dispatch(policy, attempt, args)
        if attempt["phase"] == "external_pending":
            state["nodes"][uid].update(reason="external_pending", next="wait_for_external_proof", changedAt=utc())
            return
        after, row = observe_dispatch(policy, key, attempt["action"], args.probe)
        row = resume(policy, after, row, attempt, args.tool)
        require(attempt["phase"] == "verified", "writer result lacks current consumer or release evidence")
        state["nodes"][uid] = changed(state["nodes"][uid], row)
    except Exception as exc:
        if not applying:
            # A failed CAS can itself have lost its response. Do not issue
            # another store. The next read will resolve the durable version.
            if "phase" not in attempt:
                preparation_failed(state, uid, state["nodes"][uid], exc)
                store(ns, state, cm)
                report(work, state, "result")
            raise
        attempt.update(phase="blocked", detail=error_detail(exc))
        state["nodes"][uid].update(reason="unresolved_attempt", next="reconcile_release_record", changedAt=utc())
        raise
    finally:
        if applying:
            cm = store(ns, state, cm)
            report(work, state, "result")
    next_round(state, uid, cm, args)


def finish(policy, state, cm, args):
    """Only this run's archived selector may be confirmed or compensated."""
    work = args.work
    delivery = json.loads((work / "dispatch.json").read_text())
    key, planned = delivery["key"], delivery["attempt"]
    uid = key["nodeUID"]
    attempt = state["attempts"].get(uid)
    review = delivery.get("reviewOnly") is True
    execution = planned["review"] if review else planned
    require(cm["metadata"]["uid"] == delivery["stateUID"] and attempt
            and planned["action"] in SELECTORS and all(attempt.get(k) == val for k, val in planned.items())
            and execution["run"] == os.environ["FUGUE_FLEET_RUN"] and execution["runAttempt"] == os.environ["FUGUE_FLEET_ATTEMPT"]
            and execution["commit"] == os.environ["FUGUE_FLEET_COMMIT"] and attempt["phase"] in ("applying", "blocked", "external_pending")
            and review == ("review" in attempt),
            "selector was not dispatched by this run")
    config = fronts.replacement.validate(attempt["config"])
    require(transport.digest(config) == attempt["input"], "selector declaration changed")
    if not review:
        evidence = json.loads((work / "baseline.json").read_text())
        require(evidence["digest"] == attempt["baseline"] and fronts.selection_witness(config, evidence) == attempt["selected"],
                "different compensation baseline")
        fronts.replacement.validate_evidence(config, evidence, minutes=30)
    try:
        require(attempt["phase"] == "external_pending" and attempt.get("localDigest")
                and os.environ.get("EXTERNAL_RESULT") == "success", "independent route probe did not complete")
        receipt = json.loads((work / "external.json").read_text())
        fronts.verify_external(config, receipt, execution["at"] if review else attempt["at"])
        v, caps = current(policy, key)
        require(unchanged(v, attempt), "Worker activation or another serving path changed")
        fronts.verify_selection(v, attempt)
        row = decide(policy, v, caps, {}, args.probe)
        require("witness" in row and caps["fixedRotation"], "missing post-selection route evidence")
        attempt.update(phase="verified", observedAt=utc(), externalDigest=transport.digest(receipt))
        state["nodes"][uid] = changed(state["nodes"][uid], row)
    except Exception as exc:
        attempt.update(phase="blocked", detail=error_detail(exc))
        state["nodes"][uid].update(reason="unresolved_attempt", next="reconcile_release_record", changedAt=utc())
        if review:
            raise
        # The shared replacement writer refuses compensation on a different
        # generation, Pod, or route. Keep an unresolved attempt if it refuses.
        fronts.parking.Cluster(config["observation"]).no_worker_transaction()
        result = fronts.replacement.recover(config, evidence)
        write(work / "recovery.json", result)
        attempt["recovery"] = result["result"]
        raise
    finally:
        store(policy["namespace"], state, cm)
        report(work, state, "result")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("plan", "execute", "continue-plan", "continue-execute", "extra-plan", "extra-execute", "finish"))
    parser.add_argument("work", type=Path)
    parser.add_argument("tool", type=Path)
    parser.add_argument("probe", type=Path)
    args = parser.parse_args()
    if args.phase in ("plan", "continue-plan", "extra-plan"):
        args.work.mkdir(mode=0o700)
    engine, superseded = ensure_current(args.tool, args.phase)
    if superseded:
        superseded_plan(args.work, superseded)
        message = f"Newer inputs on main superseded Fleet {args.phase} before observation. This step made no production writes."
        print(message)
        if os.getenv("FUGUE_FLEET_SUMMARY"):
            with open(os.environ["FUGUE_FLEET_SUMMARY"], "a") as summary:
                print(f"### Edge fleet plan superseded\n\n{message}\n", file=summary)
        return
    policy = validate(json.loads(POLICY.read_text()))
    cm = release.read_config(policy["namespace"], STATE)
    state = load_state(policy, cm, os.environ["FUGUE_FLEET_EVENT"], os.environ["FUGUE_FLEET_COMMIT"], engine)
    if state is None:
        require(args.phase == "plan", "the prepared policy is no longer active")
        print("Waiting for a validated main push to activate the current fleet policy and reconciler")
        return
    if args.phase == "plan":
        # Only the initial main push has an authorization boundary for
        # declarations. Scheduled and continuation plans observe Fleet only.
        base = os.environ["FLEET_BASE_SHA"] if os.environ["FUGUE_FLEET_EVENT"] == "push" else None
        plan(policy, state, cm, args, push_base=base)
    elif args.phase == "extra-plan":
        target = extra_target(args.work.parent / "parent", state, cm)
        if not target:
            write(args.work / "stop.json", {"reason": "predecessor_changed", "observedAt": utc()})
            return
        plan(policy, state, cm, args, extra=target)
    elif args.phase == "continue-plan":
        previous = verified_previous(state, cm, args.work.parent)
        if can_continue(state, previous["key"]["nodeUID"], round_age()):
            plan(policy, state, cm, args, previous=previous)
    elif args.phase == "finish":
        finish(policy, state, cm, args)
    elif args.phase == "execute" and (args.work / "cluster-ssh-plan.json").is_file():
        edge_host_ssh.apply(json.loads((args.work / "cluster-ssh-plan.json").read_bytes()),
                            os.environ["FUGUE_FLEET_COMMIT"], policy["namespace"], list_items,
                            lambda doc: write(args.work / "cluster-ssh-result.json", doc))
    elif args.phase == "execute" and (args.work / "gateway-plan.json").is_file():
        require(os.environ["FUGUE_FLEET_EVENT"] == "push", "gateway requires a main push")
        private_access.publish(policy, state, args, json.loads((args.work / "gateway-plan.json").read_bytes()),
                               head=os.environ["FUGUE_FLEET_COMMIT"], current=current, decide=decide, list_items=list_items, write=write)
    else:
        apply(policy, state, cm, args)


if __name__ == "__main__":
    main()
