"""Pure next transition from a single node snapshot. No credentials or cluster I/O."""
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


def next_transition(facts):
    reason, action = candidate(facts)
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


def replay(snapshot):
    results = {}
    for uid, row in snapshot["nodes"].items():
        require(uid == row["nodeUID"], "snapshot node UID mismatch")
        if "rolloutDeclared" not in row:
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
    parser.add_argument("snapshot", type=Path, help="an archived observations.json or result.json")
    print(json.dumps(replay(json.loads(parser.parse_args().snapshot.read_text())), sort_keys=True, indent=2))
