"""Pure node transitions and cross-round scheduling. No credentials or cluster I/O."""
import argparse
import json
from pathlib import Path

from scripts.edge_fleet import ANNOUNCEMENT, FEATURES, require

GRANT = "grant_listener_egress"
RETIRE = "retire_front"
COMPONENT_ACTIONS = {"release_listener", "release_front", "release_worker"}
SELECTORS = {"select_front", "follow_probe"}
ACTIONS = COMPONENT_ACTIONS | SELECTORS | {"handoff_worker", GRANT, RETIRE}
# These are prerequisites to verify, never a grant to perform the operation.
PROOFS = {
    RETIRE: ("standby_front", ["isolated_process", "both_ingress_routes", "deadline", "eviction_preconditions"]),
    "release_listener": ("listener", ["predecessor_release", "idle_quic", "rollout_headroom"]),
    "release_front": ("standby_front", ["unselected_front", "idle_tcp", "process_probes"]),
    "release_worker": ("idle_worker", ["previous_drain_receipt", "slot_identity", "release_plan"]),
    "select_front": ("public_ingress", ["diagnostic_admission", "selector_baseline", "independent_public_probe"]),
    "follow_probe": ("probe_ingress", ["diagnostic_admission", "selector_baseline", "independent_public_probe"]),
    GRANT: ("listener_egress", ["exact_missing_path", "policy_ownership", "listener_readiness"]),
    "handoff_worker": ("active_worker", ["fixed_rotation", "network_paths", "guardian_canary", "front_drain_receipt"]),
}


def needs_front(caps):
    return not caps["fixedRotation"] or not caps["http01Forwarding"]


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
        if not guard or (guard.get("natural") and guard.get("completed") is False):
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
    if needs_front(caps):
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


def candidate(facts):
    """Choose which potentially expensive proof needs to be collected."""
    caps = facts["capabilities"]
    if facts["listenerUnready"]:
        require(all(caps.values()), "unready listener is not a verified fixed transport")
        return "listener_not_ready", "check_listener_egress"
    if not caps["workerAuthorities"]:
        return "listener_outdated", "release_listener"
    if not facts["listenerReady"]:
        return "listener_not_ready", "observe_listener"
    guard = facts["guard"]
    if facts["rolloutDeclared"]:
        if not all(caps.values()) or not facts["probe"]["follows"] or facts["staticStandby"]:
            reason, action = transport_action(caps, facts["probe"], facts.get("standby"), facts["idleSlot"], guard)
            if action != "observe":
                return reason, action
    elif not all(caps.values()) and not guard:
        return "rollout_not_declared", "wait_for_policy"
    if guard:
        return "worker_retained", "wait_for_guardian_archive"
    if facts["witness"]["altSvc"] != ANNOUNCEMENT:
        return "announcement_pending", "observe_discovery"
    require(facts["observedFeatures"] == FEATURES, "incomplete feature evidence")
    return "verified", "observe"


def listener_decision(check):
    if check["ahead"]:
        return "listener_ahead_of_policy", "await_policy"
    if check["announcing"]:
        return "announcement_active", "withdraw_discovery_and_drain"
    if any(check["sessions"].values()):
        return "quic_draining", "wait_for_quic_idle"
    if not check["headroom"]:
        return "memory_pressure", "wait_for_rollout_headroom"
    return None


def gateway_ready(sender):
    return sender is None or sender["state"] == "drained"


def next_transition(facts):
    reason, action = candidate(facts)
    sender = facts.get("gatewaySender")
    if not gateway_ready(sender):
        return sender["state"], "wait_for_gateway"
    if action == "release_listener":
        return listener_decision(facts["listenerCheck"]) or (reason, action)
    if action in ("release_front", "handoff_worker") and facts["sessions"]:
        if facts.get("frontDrain") and facts["frontDue"]:
            require(facts["capabilities"]["fixedRotation"] and not facts["guard"],
                    "retirement conflicts with Worker retention or a legacy Front")
            return "front_deadline_reached", RETIRE
        return "front_draining", "wait_for_front_idle"
    if action in SELECTORS and facts["admission"]:
        return "diagnostic_image_pending", "wait_for_issuer_rotation"
    if action in ("handoff_worker", "check_listener_egress"):
        gap = facts["path"]
        if action == "check_listener_egress":
            require(gap and gap["reason"] == "listener_egress_missing", "listener unavailable with no repairable egress gap")
        if gap:
            return gap["reason"], GRANT if gap["reason"] == "listener_egress_missing" else "check_worker_ingress"
    return reason, action


def plan(facts):
    """A plan describes the prerequisites. Only the live writer can satisfy them."""
    reason, action = next_transition(facts)
    runtime, proofs = PROOFS.get(action, ("none", []))
    if action == "release_worker" and facts["idleSlot"].get("checkUnprepared"):
        proofs = [*proofs, "unprepared_installation", "no_slot_sockets"]
    return {"reason": reason, "next": action, "affectedRuntime": runtime, "requiredProofs": list(proofs)}


def rotation(state):
    """Oldest first, one entry per physical member. Never an execution receipt."""
    if "rotation" in state:
        return state["rotation"]
    # Upgrade a v1 status while its original observations are still present.
    history = []
    for uid, attempt in sorted(state["attempts"].items(), key=lambda pair: pair[1].get("at", "")):
        row = state["nodes"].get(uid, {})
        if attempt.get("at") and row.get("nodeUID") == uid and row.get("group"):
            history.append({"nodeUID": uid, "group": row["group"]})
    return history


def retained(history, rows):
    return [member for member in history
            if member["nodeUID"] in rows and rows[member["nodeUID"]]["group"] == member["group"]]


def after_turn(history, row):
    uid = row["nodeUID"]
    return [member for member in history if member["nodeUID"] != uid] + [{"nodeUID": uid, "group": row["group"]}]


def schedule(rows, history):
    """Use only actions left after observation and recovery. A read-only review takes priority."""
    order = {entry["nodeUID"]: i for i, entry in enumerate(retained(history, rows))}
    ready = [uid for uid, row in rows.items() if row["next"] in ACTIONS or row["next"] == "review_selector"]
    ready.sort(key=lambda uid: (rows[uid]["next"] != "review_selector", order.get(uid, -1), rows[uid]["node"], uid))
    if not ready:
        return {"ready": [], "selected": None, "reason": "no_action"}
    uid = ready[0]
    reason = "oldest_turn" if uid in order else "first_turn"
    if rows[uid]["next"] == "review_selector":
        reason = "review_pending_selector"
    return {"ready": ready, "selected": uid, "reason": reason}


def replay_rounds(snapshots):
    """Rank fixed recorded candidates. Only real consumed turns advance this counterfactual queue."""
    history, scope = None, None
    for snapshot, consumed in snapshots:
        current = (snapshot["generation"], snapshot["policyDigest"])
        rows = snapshot["nodes"]
        require(all(row["nodeUID"] == uid for uid, row in rows.items()), "snapshot node UID mismatch")
        if scope:
            require(current[0] > scope[0] or current == scope, "inconsistent policy sequence")
        if history is None:
            history = rotation(snapshot)
        elif current != scope:
            history = []
        scope = current
        history = retained(history, rows)
        decision = schedule(rows, history)
        if consumed:
            require(consumed in decision["ready"] and rows[consumed]["next"] in ACTIONS, "invalid recorded turn")
            history = after_turn(history, rows[consumed])
        yield {**decision, "recordedTurn": consumed, "generation": current[0], "policyDigest": current[1]}


def archived_round(directory):
    snapshot = json.loads((directory / "observations.json").read_text())
    result = directory / "result.json"
    consumed = None
    if result.is_file():
        after = json.loads(result.read_text())
        require(all(after[k] == snapshot[k] for k in ("generation", "policyDigest", "engineDigest")),
                "result belongs to another round")
        turns = [uid for uid, attempt in after["attempts"].items() if attempt != snapshot["attempts"].get(uid)
                 and not attempt.get("review")]
        require(len(turns) <= 1, "ambiguous primary turn")
        consumed = turns[0] if turns else None
    elif (directory / "dispatch.json").exists():
        raise ValueError("missing result, cannot infer whether the primary action ran")
    return snapshot, consumed


def replay(snapshot):
    results = {}
    for uid, row in snapshot["nodes"].items():
        require(uid == row["nodeUID"], "snapshot node UID mismatch")
        if "rolloutDeclared" not in row or "http01Forwarding" not in row.get("capabilities", {}):
            # Admission and inventory can stop observation before the first
            # release fact. Preserve only the resulting hold, never a write.
            if row.get("next") in ("wait_for_admission", "wait_for_enrollment", "check_evidence"):
                results[uid] = {"reason": row["reason"], "next": row["next"]}
            else:
                results[uid] = {"reason": "incomplete_snapshot", "next": "check_evidence"}
            continue
        decision = plan(row)
        # An unresolved write or preparation can veto any new plan. Offline
        # analysis never claims it succeeded or acquired a retry capability.
        if row["reason"] in ("external_pending", "external_stale", "unresolved_attempt", "prepare_blocked"):
            decision = {"reason": row["reason"], "next": row["next"], "afterResolution": decision}
        results[uid] = decision
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", action="store_true", help="rank main observations in ordered archive directories")
    parser.add_argument("snapshot", nargs="+", type=Path)
    args = parser.parse_args()
    if args.rounds:
        output = list(replay_rounds(archived_round(path) for path in args.snapshot))
    else:
        if len(args.snapshot) != 1:
            parser.error("supply one observations.json or result.json, or use --rounds")
        output = replay(json.loads(args.snapshot[0].read_text()))
    print(json.dumps(output, sort_keys=True, indent=2))
