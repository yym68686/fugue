"""Reconcile one bounded transition per run. Called only by the production ci.yml lane."""
import argparse
import json
import os
from pathlib import Path
import subprocess

from scripts import check_http3_ingress as ingress
from scripts import edge_fleet_release as release
from scripts import retire_front_hostport as parking
from scripts.edge_fleet import (ANNOUNCEMENT, POLICY, capabilities, eligibility, front, handoff, node_key,
                                node_view, participation, ready_for, require, selected, transport, validate)
from scripts.edge_fleet_ingress import listener_budget, listener_pins, memory_mib

STATE = "fugue-edge-fleet"
LABELS = {"app.kubernetes.io/managed-by": STATE}
SCHEMA = "fugue.edge-fleet-status/v1"
INPUTS = [str(POLICY), "scripts/edge_fleet*.py", "scripts/reconcile_edge_fleet.py",
          "cmd/fugue-edge-fleet-probe", "cmd/fugue-declarative-release", "internal/declarativerelease",
          "scripts/check_http3_ingress.py", "scripts/http3_worker_access.py", "scripts/replace_idle_worker_slot.py",
          "scripts/check_unselected_front_roll.py", "scripts/run_node_worker_handoff.py", "scripts/retire_front_hostport.py",
          "scripts/observe_front_candidate.py", "scripts/reconcile_front_probe_transport.py", "scripts/edge_node_participation.py"]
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
    return node_view(policy, node, svcs, endpoints, pods, active)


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
    metrics = handoff.read_drain_metrics(v["tcp"])
    return {"journal": journal["digest"], "since": journal["created_at"],
            "remaining": metrics.get("last_remaining"), "generation": journal["expected"]["generation"] + 1}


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
        if caps["discoveryWorker"]:
            return "announcement_active", {"next": "withdraw_discovery_and_drain"}
        sessions = ingress.listener_sessions(listener_status(v, "metrics"))
        if any(sessions.values()):
            return "quic_draining", {"sessions": sessions, "next": "wait_for_quic_idle"}
    if not memory_ready(v):
        return "memory_pressure", {"next": "wait_for_rollout_headroom"}
    return "", {}


def status(v, caps):
    return {**node_key(v["inventory"]), "versions": v["versions"], "capabilities": caps,
            "activation": v["active"]["generation"],
            "selection": release.digest(front.canonical(listener_pins(v)).encode())}


def public_state(policy, v, old, facts, probe):
    witness = old.get("witness")
    if (not witness or old.get("selection") != facts["selection"] or old.get("activation") != facts["activation"]
            or old.get("capabilities") != facts["capabilities"] or old.get("reason") == "announcement_pending"
            or not 0 <= (front.now() - front.timestamp(witness["at"])).total_seconds() < STALE_WITNESS_SECONDS):
        witness = probe_public(policy, v, probe)
    return witness


def decide(policy, v, caps, old, probe):
    facts = status(v, caps)
    if not caps["workerAuthorities"]:
        if v["listener"]:
            image = v["versions"]["http3"]
            if image["revision"] == policy["target"]["revision"]:
                require(image["digest"] == policy["target"]["digest"], "ambiguous release digest")
            else:
                # A later independent release is not implicit permission to downgrade.
                release.command(["git", "merge-base", "--is-ancestor", image["revision"], policy["target"]["revision"]])
        reason, detail = listener_wait(v, caps)
        if reason:
            return {**facts, "reason": reason, **detail}
        return {**facts, "reason": "listener_outdated", "next": "release_listener"}
    # Readiness and public proof are observations. A transient failure must
    # not authorize a rewrite of an already compatible component.
    if not ready_for(json.loads(listener_status(v, "readyz")), v, v["active"]):
        return {**facts, "reason": "listener_not_ready", "next": "observe_listener"}
    facts["witness"] = public_state(policy, v, old, facts, probe)
    if not all(caps.values()):
        guard = remaining(v)
        if guard:
            return {**facts, "reason": "worker_retained", "guard": guard, "next": "wait_for_guardian_archive"}
        return {**facts, "reason": "rotation_required", "next": "plan_fixed_transport"}
    if facts["witness"]["altSvc"] != ANNOUNCEMENT:
        return {**facts, "reason": "announcement_pending", "next": "observe_discovery"}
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
    if cm:
        require(cm["metadata"]["labels"] == LABELS and "state.json" in cm["data"], "foreign fleet status")
        old = json.loads(cm["data"]["state.json"])
        require(old["schema"] == SCHEMA and old["generation"] <= policy["generation"], "fleet policy rollback")
        # Changing compatibility cannot settle a write whose result is unknown.
        # A blocked preflight made no write and can use a new policy.
        attempts = {uid: a for uid, a in old["attempts"].items() if a["phase"] in ("applying", "blocked")}
        if old["generation"] == policy["generation"]:
            require(old["policyDigest"] == digest, "policy bytes changed without generation advance")
            attempts = old["attempts"]
            if old["engineDigest"] == engine:
                return old
    if event != "push":
        return None
    return {"schema": SCHEMA, "generation": policy["generation"], "policyDigest": digest,
            "engineDigest": engine, "commit": commit, "nodes": {}, "attempts": attempts}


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
        print("| Node | Observed | Next | Activation |\n|---|---|---|---|", file=summary)
        for row in state["nodes"].values():
            print(f"| {row['node']} | {row['reason']} | {row['next']} | {row.get('activation', '')} |", file=summary)
            print(front.canonical(row), flush=True)


def error_detail(exc):
    if isinstance(exc, subprocess.CalledProcessError):
        return f"{Path(exc.cmd[0]).name} exited {exc.returncode}"
    return (type(exc).__name__ + ": " + str(exc))[:300]


def resume(policy, v, row, attempt):
    # The writer may have completed after the job lost its reply. Resolve only
    # from the verified monitor and current consumers. Never replay a write.
    if not attempt or not v or attempt["phase"] == "verified":
        return row
    if (attempt["phase"] == "prepare_blocked" and row["selection"] != attempt["selection"]):
        return row
    if (row["capabilities"]["workerAuthorities"] and "witness" in row
            and v["versions"]["http3"] == attempt["target"]):
        release.predecessor(policy["namespace"], v["listener"], v["versions"]["http3"])
        attempt.update(phase="verified", observedAt=utc())
        return row
    return {**row, "reason": "unresolved_attempt", "next": "reconcile_release_record"}


def plan(policy, state, cm, args):
    ns, work = policy["namespace"], args.work
    svcs, endpoints = services(ns)
    nodes = list_items("nodes", "-l", "fugue.io/role.edge=true")
    rows, pending = {}, []
    for node in sorted(nodes, key=lambda n: n["metadata"]["name"]):
        key = node_key(node)
        uid = key["nodeUID"]
        prior = state["nodes"].get(uid, {})
        try:
            row, v = inspect(policy, node, svcs, endpoints, prior, args.probe)
            row = resume(policy, v, row, state["attempts"].get(uid))
            if row["next"] == "release_listener":
                pending.append(v)
        except (ValueError, KeyError, OSError, subprocess.SubprocessError, TypeError) as exc:
            row = {**key, "reason": "observation_failed", "next": "check_evidence", "detail": error_detail(exc)}
        rows[uid] = changed(prior, row)
    state["nodes"] = rows
    report(work, state, "observations")
    cm = store(ns, state, cm)
    if not pending:
        require(not any(row["reason"] in ("unresolved_attempt", "observation_failed") for row in rows.values()),
                "incomplete fleet verification, see node observations")
        return
    v = pending[0]
    uid = v["nodeUID"]
    try:
        component, directory, files = release.declaration(policy, v)
        release.persist(directory, files)
        release.check_listener(directory, v)
        writer = release.prepare(policy, component, directory, work, args.tool)
        require(writer == "direct", "unsupported HTTP/3 writer")
    except Exception as exc:
        state["attempts"][uid] = {"action": "release_listener", "phase": "prepare_blocked",
                                  "at": utc(), "detail": error_detail(exc), "run": os.environ["GITHUB_RUN_ID"],
                                  "target": {k: policy["target"][k] for k in ("revision", "digest")},
                                  "selection": rows[uid]["selection"]}
        state["nodes"][uid].update(reason="preparation_blocked", next="check_preflight", changedAt=utc())
        store(ns, state, cm)
        report(work, state, "blocked")
        raise
    write(work / "dispatch.json", {"key": node_key(v["inventory"]), "component": component, "input": directory.name,
                                  "stateUID": cm["metadata"]["uid"], "resourceVersion": cm["metadata"]["resourceVersion"],
                                  "execution": release.digest((work / "execution" / "execution-plan.json").read_bytes())})
    with open(os.environ["GITHUB_OUTPUT"], "a") as out:
        print("dispatch=true", file=out)


def apply(policy, state, cm, args):
    ns, work = policy["namespace"], args.work
    delivery = json.loads((work / "dispatch.json").read_text())
    key = delivery["key"]
    uid = key["nodeUID"]
    require(cm and cm["metadata"]["uid"] == delivery["stateUID"]
            and cm["metadata"]["resourceVersion"] == delivery["resourceVersion"]
            and state["nodes"][uid]["next"] == "release_listener", "fleet decision was superseded")
    v, caps = current(policy, key)
    require(not caps["workerAuthorities"] and not listener_wait(v, caps)[0], "listener is no longer eligible")
    component, directory, files = release.declaration(policy, v)
    require(component == delivery["component"] and directory.name == delivery["input"] and
            release.digest((work / "execution" / "execution-plan.json").read_bytes()) == delivery["execution"],
            "fleet plan changed after preparation")
    release.persist(directory, files)
    release.check_listener(directory, v)
    attempt = {"action": "release_listener", "input": directory.name, "execution": delivery["execution"],
               "target": {k: policy["target"][k] for k in ("revision", "digest")}, "at": utc(),
               "phase": "applying", "run": os.environ["GITHUB_RUN_ID"]}
    state["attempts"][uid] = attempt
    cm = store(ns, state, cm)
    try:
        result = release.execute(work, args.tool)
        require(result["component"] == component and result["configSha"] == policy["target"]["revision"],
                "verified a different release")
        after, caps = current(policy, key)
        require(after["versions"]["http3"] == attempt["target"] and v["active"] == after["active"]
                and v["tcp"]["metadata"]["uid"] == after["tcp"]["metadata"]["uid"]
                and v["worker"]["metadata"]["uid"] == after["worker"]["metadata"]["uid"],
                "public serving selection changed during listener rollout")
        row = decide(policy, after, caps, {}, args.probe)
        row = resume(policy, after, row, attempt)
        require(attempt["phase"] == "verified", "independent UDP witness unavailable")
        state["nodes"][uid] = changed(state["nodes"][uid], row)
    except Exception as exc:
        attempt.update(phase="blocked", detail=error_detail(exc))
        state["nodes"][uid].update(reason="unresolved_attempt", next="reconcile_release_record", changedAt=utc())
        raise
    finally:
        report(work, state, "result")
        store(ns, state, cm)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("plan", "execute"))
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
        print("Waiting for a validated main push to activate the current fleet policy and reconciler")
        return
    if args.phase == "plan":
        plan(policy, state, cm, args)
    else:
        apply(policy, state, cm, args)


if __name__ == "__main__":
    main()
