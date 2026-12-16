"""Reconcile one bounded transition per run. Called only by the production ci.yml lane."""
import argparse
import json
import os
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
from scripts import retire_front_hostport as parking
from scripts.edge_fleet import (ANNOUNCEMENT, COMPONENT, POLICY, capabilities, eligibility, front, handoff,
                                node_key, node_view, observed_features, participation, ready_for, release_of, require, selected,
                                validate, worker_on)
from scripts.edge_fleet_ingress import listener_budget, listener_pins, memory_mib

STATE = "fugue-edge-fleet"
LABELS = {"app.kubernetes.io/managed-by": STATE}
SCHEMA = "fugue.edge-fleet-status/v1"
INPUTS = [str(POLICY), "scripts/edge_fleet*.py", "scripts/reconcile_edge_fleet.py",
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
COMPONENT_ACTIONS = {"release_listener", "release_front", "release_worker"}
SELECTORS = {"select_front", "follow_probe"}
ACTIONS = COMPONENT_ACTIONS | SELECTORS | {"handoff_worker", paths.ACTION, retirement.ACTION}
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


def listener_status(v, path):
    name = v["listener"]["metadata"]["name"]
    return front.read_text("get", "--raw", f"/api/v1/namespaces/{v['namespace']}/pods/{name}:7834/proxy/{path}")


def remaining(v):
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
    metrics = handoff.read_drain_metrics(v["tcp"])
    require(metrics.get("last_generation") == v["active"]["generation"], "drain metrics refer to another activation")
    return {"journal": journal["digest"], "since": journal["created_at"], "remaining": metrics["last_remaining"],
            "forced": metrics["last_forced"], "completed": metrics["last_completed"] == 1,
            "generation": v["active"]["generation"]}


def probe_public(policy, v, probe):
    host = policy["probe"]
    args = [probe, v["address"], host["host"], host["path"], v["node"], v["group"]]
    h2, h3 = [json.loads(release.command([*args, protocol], timeout=20)) for protocol in ("h2", "h3")]
    require(h2["proof"] == h3["proof"] and h2["body"] == h3["body"] and h3["altSvc"] == ""
            and h2["altSvc"] in ("", ANNOUNCEMENT), "public route or application mismatch")
    return {"at": utc(), "host": host["host"], "proof": h2["proof"], "body": h2["body"], "altSvc": h2["altSvc"]}


def memory_ready(v):
    summary = ingress.kubectl("get", "--raw", f"/api/v1/nodes/{v['node']}/proxy/stats/summary?only_cpu_and_memory=true")
    node = summary["node"]
    memory = node["memory"]
    age = (front.now() - front.timestamp(memory["time"])).total_seconds()
    require(node["nodeName"] == v["node"] and -30 <= age <= 120, "stale node memory sample")
    # The old Pod stays ready during rollout. Leave the kubelet's eviction
    # headroom intact even at the replacement container's full limit.
    return memory["availableBytes"] >= (100 + memory_mib(listener_budget(v)[0]["limits"]["memory"])) * 2**20


def listener_wait(v, caps):
    if v["listener"]:
        if caps["discoveryWorker"] or v.get("discoveryEnabled"):
            return "announcement_active", {"next": "withdraw_discovery_and_drain"}
        sessions = ingress.listener_sessions(listener_status(v, "metrics"))
        if any(sessions.values()):
            return "quic_draining", {"sessions": sessions, "next": "wait_for_quic_idle"}
    if not memory_ready(v):
        return "memory_pressure", {"next": "wait_for_rollout_headroom"}
    return "", {}


def status(v, caps):
    return {**node_key(v["inventory"]), "versions": v["versions"], "capabilities": caps,
            "observedFeatures": observed_features(v, caps), "activation": v["active"]["generation"],
            "selection": transport.digest(listener_pins(v))}


def public_state(policy, v, old, facts, probe):
    witness = old.get("witness")
    if (not witness or old.get("selection") != facts["selection"] or old.get("activation") != facts["activation"]
            or old.get("capabilities") != facts["capabilities"] or old.get("reason") == "announcement_pending"
            or not 0 <= (front.now() - front.timestamp(witness["at"])).total_seconds() < STALE_WITNESS_SECONDS):
        witness = probe_public(policy, v, probe)
    return witness


def listener_action(policy, v, caps, facts):
    if v["listener"] and release.ahead_of_policy(policy, v["versions"]["http3"]):
        return {**facts, "reason": "listener_ahead_of_policy", "next": "await_policy"}
    reason, detail = listener_wait(v, caps)
    if reason:
        return {**facts, "reason": reason, **detail}
    reason = "listener_binding_outdated" if caps["workerAuthorities"] else "listener_outdated"
    return {**facts, "reason": reason, "next": "release_listener"}


def transport_action(caps, probe, standby, slot, guard):
    """Order by the evidence needed by the next writer, not the age of each Pod."""
    if not probe["follows"]:
        if guard:
            return "worker_retained", "wait_for_guardian_archive"
        if not caps["fixedRotation"]:
            return "probe_diverged", "check_probe_baseline"
        return "probe_outdated", "follow_probe"
    if slot["present"] and standby and not standby["compatible"]:
        # A retained drain may coexist only with a completely isolated rollout.
        if not guard or (guard.get("natural") and not guard.get("completed")):
            return "standby_outdated", "release_front"
    if guard:
        return "worker_retained", "wait_for_guardian_archive"
    # A drain receipt binds the original serving Front. Reclaim the idle
    # slot before changing that selector, even on a static v1 pair.
    if not caps["discoveryWorker"] and not slot["compatible"]:
        if slot.get("waiting"):
            return slot["waiting"], "check_worker_history"
        if not slot["present"] and not slot.get("overlap"):
            return "fixed_slot_missing", "check_worker_topology"
        if not slot.get("drain"):
            return "drain_receipt_missing", "check_worker_history"
        return "worker_outdated" if slot["present"] else "fixed_slot_vacant", "release_worker"
    if not caps["fixedRotation"]:
        if not slot["present"]:
            return "fixed_slot_missing", "check_worker_topology"
        if not standby:
            return "standby_missing", "wait_for_enrollment"
        if not standby["ready"]:
            return "standby_not_ready", "observe_standby"
        return "standby_ready", "select_front"
    if not caps["followsActivation"]:
        return "listener_binding_outdated", "release_listener"
    if not caps["discoveryWorker"]:
        return "worker_ready", "handoff_worker"
    return "verified", "observe"


def decide(policy, v, caps, old, probe):
    facts = status(v, caps)
    if v.get("listenerUnready"):
        # Only a proven, missing authorization may advance an unready listener.
        require(all(caps.values()), "unready listener is not a verified fixed transport")
        gap = paths.missing(v, v["active"]["active_slot"])
        require(gap and gap["reason"] == "listener_egress_missing", "listener unavailable with no repairable egress gap")
        return paths.decision(facts, gap)
    if not caps["workerAuthorities"]:
        return listener_action(policy, v, caps, facts)
    if not ready_for(json.loads(listener_status(v, "readyz")), v, v["active"]):
        return {**facts, "reason": "listener_not_ready", "next": "observe_listener"}
    witness = public_state(policy, v, old, facts, probe)
    facts.update(witness=witness, observedFeatures=observed_features(v, caps, witness))
    if "rollout" in policy:
        probe_info = fronts.probe_state(v)
        facts["probe"] = probe_info
        pod = fronts.standby_front(v) if probe_info["follows"] else None
        # After the selectors move, the previous Front may still be serving
        # established sockets. Finish retiring a static pair before rotation.
        retire_static = caps["fixedRotation"] and fronts.static_standby(pod)
        if not all(caps.values()) or not probe_info["follows"] or retire_static:
            guard = remaining(v)
            if guard:
                guard["natural"] = workers.natural(v)
                facts["guard"] = guard
            standby = None
            if pod and (not caps["fixedRotation"] or retire_static):
                standby = fronts.candidate(policy, v, pod)
                facts["standby"] = standby
            slot = workers.slot_state(policy, v, history=not guard and not caps["discoveryWorker"])
            facts["idleSlot"] = slot
            reason, action = transport_action(caps, probe_info, standby, slot, guard)
            # A v2 predecessor can retain sockets too. Its Worker grant only
            # covers sockets tracked on the selected Front.
            if pod and action in ("release_front", "handoff_worker"):
                count = fronts.sessions(v, pod)
                if count:
                    waiting = {**facts, "reason": "front_draining", "sessions": count, "next": "wait_for_front_idle"}
                    if (caps["fixedRotation"] and not guard and fronts.ready(pod)
                            and fronts.bounded(pod) and policy["rollout"].get("frontDrainSeconds")):
                        drain, due = retirement.observe(policy, v, pod, old.get("frontDrain"), before(v), count)
                        waiting["frontDrain"] = drain
                        if due:
                            waiting.update(reason="front_deadline_reached", next=retirement.ACTION)
                    return waiting
            if action in SELECTORS:
                pending = fronts.pending_admission(v["tcp"] if action == "follow_probe" else pod)
                if pending:
                    return {**facts, "reason": "diagnostic_image_pending", "next": "wait_for_issuer_rotation",
                            "admission": pending}
            if action == "release_listener":
                return listener_action(policy, v, caps, facts)
            if action == "handoff_worker":
                gap = paths.missing(v, slot["slot"])
                if gap:
                    return paths.decision(facts, gap)
            return {**facts, "reason": reason, "next": action}
    elif not all(caps.values()):
        guard = remaining(v)
        if guard:
            return {**facts, "reason": "worker_retained", "guard": guard, "next": "wait_for_guardian_archive"}
        return {**facts, "reason": "rollout_not_declared", "next": "wait_for_policy"}
    if witness["altSvc"] != ANNOUNCEMENT:
        return {**facts, "reason": "announcement_pending", "next": "observe_discovery"}
    require(facts["observedFeatures"] == policy["features"], "incomplete feature evidence")
    return {**facts, "reason": "verified", "next": "observe"}


def changed(old, row):
    if {k: v for k, v in old.items() if k != "changedAt"} == row:
        return old
    return {**row, "changedAt": utc()}


def inspect(policy, node, svcs, endpoints, old, probe):
    key = node_key(node)
    wait = eligibility(node)
    if wait:
        return {**key, "reason": wait, "next": "wait_for_admission"}, None
    if not participation.node_service(svcs, key["node"]):
        return {**key, "reason": "no_serving_front", "next": "wait_for_enrollment"}, None
    v = view_of(policy, node, svcs, endpoints)
    caps = capabilities(policy, v, svcs, endpoints)
    return decide(policy, v, caps, old, probe), v


def load_state(policy, cm, event, commit, engine):
    digest = release.digest(POLICY.read_bytes())
    attempts = {}
    drains = {}
    if cm:
        require(cm["metadata"]["labels"] == LABELS and "state.json" in cm["data"], "foreign fleet status")
        old = json.loads(cm["data"]["state.json"])
        require(old["schema"] == SCHEMA and old["generation"] <= policy["generation"], "fleet policy rollback")
        # Changing compatibility cannot settle a write whose result is unknown.
        # A blocked preflight made no write and can use a new policy.
        attempts = {uid: a for uid, a in old["attempts"].items() if a["phase"] in ("applying", "blocked", "external_pending")}
        # A new runner or image policy must not restart every grace period.
        # Only the exact process, ingress identities and probe routes can reuse it.
        drains = {uid: {"frontDrain": row["frontDrain"]} for uid, row in old["nodes"].items() if row.get("frontDrain")}
        if old["generation"] == policy["generation"]:
            require(old["policyDigest"] == digest, "policy bytes changed without generation advance")
            if old["engineDigest"] == engine:
                return old
    if event != "push":
        return None
    return {"schema": SCHEMA, "generation": policy["generation"], "policyDigest": digest,
            "desiredFeatures": policy["features"], "target": policy["target"],
            "engineDigest": engine, "commit": commit, "nodes": drains, "attempts": attempts}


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
    require(os.getenv("GITHUB_ACTIONS") == "true" and os.environ["GITHUB_REF"] == "refs/heads/main"
            and os.environ["GITHUB_EVENT_NAME"] in ("push", "schedule"), "production main lane required")
    commit = os.environ["GITHUB_SHA"]
    require(release.command(["git", "rev-parse", "HEAD"]) == commit
            and not release.command(["git", "status", "--porcelain", "--untracked-files=no"]), "unclean release checkout")
    release.command(["git", "fetch", "--no-tags", "origin", "main"])
    release.command(["git", "merge-base", "--is-ancestor", commit, "origin/main"])
    changed = release.command(["git", "diff", "--name-only", "HEAD", "origin/main", "--", *INPUTS]).splitlines()
    if changed:
        require(phase == "plan", "release plan inputs advanced before execution")
        return None, changed
    lane = release.command([tool, "fleet-lane"])
    files = release.command(["git", "ls-files", "-s", "--", *INPUTS])
    return release.digest((lane + "\n" + files).encode()), []


def write(path, doc):
    path.write_text(front.canonical(doc) + "\n")


def report(work, state, stage):
    write(work / (stage + ".json"), state)
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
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
    relevant["journal"] = row.get("guard", {}).get("journal")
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


def resume(policy, v, row, attempt, tool=None):
    if not attempt or not v or attempt["phase"] == "verified":
        return row
    if attempt["phase"] == "prepare_blocked":
        if attempt.get("fingerprint") != fingerprint(row):
            return row
        return {**row, "reason": "prepare_blocked", "next": "wait_for_changed_inputs", "detail": attempt["detail"]}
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
    if action not in SELECTORS and ("before" not in attempt or unchanged(v, attempt)):
        if action == "handoff_worker":
            proven = workers.outcome(v, attempt)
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
               "commit": os.environ["GITHUB_SHA"], "run": os.environ["GITHUB_RUN_ID"],
               "runAttempt": os.environ["GITHUB_RUN_ATTEMPT"]}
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
    return attempt


def emit(name):
    with open(os.environ["GITHUB_OUTPUT"], "a") as out:
        print(name + "=true", file=out)


def plan(policy, state, cm, args):
    ns, work = policy["namespace"], args.work
    svcs, endpoints = services(ns)
    nodes = list_items("nodes", "-l", "fugue.io/role.edge=true")
    rows, pending = {}, []
    for node in sorted(nodes, key=lambda n: n["metadata"]["name"]):
        key = node_key(node)
        uid = key["nodeUID"]
        prior = state["nodes"].get(uid, {})
        attempt = state["attempts"].get(uid)
        try:
            row, v = inspect(policy, node, svcs, endpoints, prior, args.probe)
            row = resume(policy, v, row, attempt, args.tool)
            if row["next"] in ACTIONS or row["next"] == "review_selector":
                pending.append((uid, v))
        except (ValueError, KeyError, OSError, subprocess.SubprocessError, TypeError) as exc:
            row = {**key, "reason": "observation_failed", "next": "check_evidence", "detail": error_detail(exc)}
        rows[uid] = changed(prior, row)
    state["nodes"] = rows
    report(work, state, "observations")
    cm = store(ns, state, cm)
    if not pending:
        require(not any(row["reason"] in ("unresolved_attempt", "observation_failed", "prepare_blocked")
                        for row in rows.values()), "incomplete fleet verification, see node observations")
        return
    # A node which has never run goes first. A failed preparation cannot
    # consume all future ticks while independent nodes are ready to advance.
    uid, v = min(pending, key=lambda x: state["attempts"].get(x[0], {}).get("at", ""))
    row = rows[uid]
    if row["next"] == "review_selector":
        attempt = state["attempts"][uid]
        attempt["review"] = {"run": os.environ["GITHUB_RUN_ID"], "runAttempt": os.environ["GITHUB_RUN_ATTEMPT"],
                             "commit": os.environ["GITHUB_SHA"], "at": utc()}
        cm = store(ns, state, cm)
        write(work / "selector.json", attempt["config"])
        write(work / "dispatch.json", {"key": node_key(v["inventory"]), "attempt": attempt,
                                      "stateUID": cm["metadata"]["uid"], "reviewOnly": True})
        emit("selector")
        return
    try:
        attempt = prepare(policy, v, row, args)
    except Exception as exc:
        detail = error_detail(exc)
        state["attempts"][uid] = {"action": row["next"], "phase": "prepare_blocked", "fingerprint": fingerprint(row),
                                  "at": utc(), "detail": detail}
        row.update(reason="prepare_blocked", next="wait_for_changed_inputs", detail=detail, changedAt=utc())
        store(ns, state, cm)
        report(work, state, "result")
        raise
    write(work / "dispatch.json", {"key": node_key(v["inventory"]), "attempt": attempt,
                                  "stateUID": cm["metadata"]["uid"], "resourceVersion": cm["metadata"]["resourceVersion"]})
    emit("dispatch")
    if attempt["action"] in SELECTORS:
        emit("selector")


def recheck(policy, state, cm, args, delivery):
    key, attempt = delivery["key"], delivery["attempt"]
    uid = key["nodeUID"]
    action = attempt["action"]
    require(cm and cm["metadata"]["uid"] == delivery["stateUID"]
            and cm["metadata"]["resourceVersion"] == delivery["resourceVersion"]
            and state["nodes"][uid]["next"] == action and action in ACTIONS
            and attempt["commit"] == os.environ["GITHUB_SHA"] and attempt["run"] == os.environ["GITHUB_RUN_ID"]
            and attempt["runAttempt"] == os.environ["GITHUB_RUN_ATTEMPT"], "fleet decision was superseded")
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
    if action == "handoff_worker":
        handoff.run_independent(attempt["config"], work / "guardian.json")
        return
    if action == "release_worker":
        release.command(["python3", "-B", "-m", "scripts.replace_idle_worker_slot", work / "declaration" / "idle-slot.json",
                         work / "execution", args.tool, work / "terminal.json", work / "worker.json"], timeout=1200)
        result = json.loads((work / "terminal.json").read_text())
    else:
        result = release.execute(work, args.tool)
    require(result["status"] == "verified" and result["component"] == attempt["component"]
            and result["configSha"] == attempt["target"]["revision"], "verified a different release")


def apply(policy, state, cm, args):
    ns, work = policy["namespace"], args.work
    delivery = json.loads((work / "dispatch.json").read_text())
    key = delivery["key"]
    uid = key["nodeUID"]
    attempt = recheck(policy, state, cm, args, delivery)
    attempt.update(phase="applying", at=utc())
    state["attempts"][uid] = attempt
    cm = store(ns, state, cm)
    try:
        dispatch(policy, attempt, args)
        if attempt["phase"] == "external_pending":
            state["nodes"][uid].update(reason="external_pending", next="wait_for_external_proof", changedAt=utc())
            return
        after, caps = current(policy, key)
        row = decide(policy, after, caps, {}, args.probe)
        if attempt["action"] == paths.ACTION and row["reason"] == "announcement_pending":
            # One Worker sampling interval. An admission hold is an observation,
            # never a reason to repeat the grant or the handoff.
            time.sleep(6)
            after, caps = current(policy, key)
            row = decide(policy, after, caps, {}, args.probe)
        row = resume(policy, after, row, attempt, args.tool)
        require(attempt["phase"] == "verified", "writer result lacks current consumer or release evidence")
        state["nodes"][uid] = changed(state["nodes"][uid], row)
    except Exception as exc:
        attempt.update(phase="blocked", detail=error_detail(exc))
        state["nodes"][uid].update(reason="unresolved_attempt", next="reconcile_release_record", changedAt=utc())
        raise
    finally:
        store(ns, state, cm)
        report(work, state, "result")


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
            and execution["run"] == os.environ["GITHUB_RUN_ID"] and execution["runAttempt"] == os.environ["GITHUB_RUN_ATTEMPT"]
            and execution["commit"] == os.environ["GITHUB_SHA"] and attempt["phase"] in ("applying", "blocked", "external_pending")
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
        parking.Cluster(config["observation"]).no_worker_transaction()
        result = fronts.replacement.recover(config, evidence)
        write(work / "recovery.json", result)
        attempt["recovery"] = result["result"]
        raise
    finally:
        store(policy["namespace"], state, cm)
        report(work, state, "result")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("plan", "execute", "finish"))
    parser.add_argument("work", type=Path)
    parser.add_argument("tool", type=Path)
    parser.add_argument("probe", type=Path)
    args = parser.parse_args()
    if args.phase == "plan":
        args.work.mkdir(mode=0o700)
    engine, superseded = ensure_current(args.tool, args.phase)
    if superseded:
        detail = {"schema": "fugue.edge-fleet-superseded/v1", "commit": os.environ["GITHUB_SHA"],
                  "changedInputs": superseded, "writes": 0, "next": "use the current main workflow"}
        write(args.work / "superseded.json", detail)
        print("Edge fleet plan skipped because main advanced before observation. No production state was written.")
        print(front.canonical(detail), flush=True)
        if os.getenv("GITHUB_STEP_SUMMARY"):
            with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
                print("### Edge fleet plan superseded\n\nA newer main revision owns the current inputs. This run made no production writes.\n",
                      file=summary)
        return
    policy = validate(json.loads(POLICY.read_text()))
    cm = release.read_config(policy["namespace"], STATE)
    state = load_state(policy, cm, os.environ["GITHUB_EVENT_NAME"], os.environ["GITHUB_SHA"], engine)
    if state is None:
        require(args.phase == "plan", "the prepared policy is no longer active")
        print("Waiting for a validated main push to activate the current fleet policy and reconciler")
        return
    if args.phase == "plan":
        plan(policy, state, cm, args)
    elif args.phase == "finish":
        finish(policy, state, cm, args)
    else:
        apply(policy, state, cm, args)


if __name__ == "__main__":
    main()
