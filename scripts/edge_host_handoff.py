"""Fleet-side boot checks and manager commands for a single Edge transition."""
import base64
from datetime import datetime, timezone
import json
import re
from pathlib import Path
import tempfile
import time

from scripts import edge_host_bindings as bindings
from scripts import edge_host_traffic as traffic
from scripts.edge_fleet import POLICY
from scripts.edge_fleet_host import DIGEST, transition
from scripts.edge_gateway_pair import canonical
from scripts.edge_host_enrollment import (HOSTS, PAIRING, digest, gh, invoke, member, observed_task,
                                          previous_receipt, qualified, read, registered_updater, require,
                                          sign, submit)
from scripts.edge_host_operations import (confirm, exit_verdict, fields, launch_inputs, timestamp, signed_object,
                                          release, ordered)


def independent_boot(api, original, updater, fence, *, since, require_restart=True):
    """A Kubernetes Node can survive a reboot with stale status. Use the registered host."""
    item = registered_updater(api, original, "inspect-fence")
    require(item["id"] == updater and set(item["capabilities"]) ==
            {"heartbeat", "standalone-host", "operate-edge-host"}, "independent updater not active")
    seen = datetime.fromisoformat(item["last_heartbeat_at"].replace("Z", "+00:00"))
    require(seen.tzinfo is not None and seen.timestamp() >= since and
            (datetime.now(timezone.utc)-seen).total_seconds() < 120, "need a fresh post-fence heartbeat")
    labels = item["labels"]
    boot = labels["fugue.io/host-boot-id"]
    require(re.fullmatch(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}", boot) and
            DIGEST.fullmatch(fence) and labels["fugue.io/host-fence"] == fence, "different host fence")
    require(not require_restart or boot != original["bootID"], "restart unconfirmed")
    return {**original, "bootID": boot, "runtime": "host"}


def check_isolation(receipt, original, current, evidence):
    result = receipt["result"]
    status = result["observed"]
    live = status["live"]
    require(result["state"] == "isolated" and result["previous_boot"] == original["bootID"] and
            result["head"] == evidence["head"] and result["report"] == evidence["result"]["report"] and
            result["fence"] == evidence["result"]["fence"] and current["bootID"] != original["bootID"] and
            live["boot"] == current["bootID"] and live["machine"] == original["machine"] and
            live["role"] == "edge" and DIGEST.fullmatch(status["digest"]), "unconfirmed cold isolation")
    return status


def resolve_command(status, action, report, observed, private):
    require(action in ("confirm", "restore") and DIGEST.fullmatch(status["transaction"]) and
            DIGEST.fullmatch(status["digest"]) and DIGEST.fullmatch(report), "incomplete evidence")
    evidence = dict(schema="fugue.edge-host-observation/v1", transaction=status["transaction"],
                    observation=status["digest"], action=action, report=report, at=timestamp(observed))
    return dict(evidence=signed_object(evidence, private))


def task(api, repo, head, intent, row, updater, private, action, *, extra=None, command=None, until=None):
    """One submission, bounded receipt polling. Lost results require a new observation."""
    require(gh(f"repos/{repo}/git/ref/heads/main")["object"]["sha"] == head, "superseded handoff")
    control = fields({**intent, "action": action}, row, updater, head)
    issued = int(time.time())
    deadline = issued+900 if until is None else min(issued+900, until)
    require(deadline-issued >= 15, "insufficient maintenance time")
    control.update(issued=issued, expires=deadline)
    if extra:
        require(not control.keys() & extra.keys(), "conflicting host command fields")
        control.update(extra)
    if command is not None:
        inner = dict(action=action, machine=control["machine"], role=control["role"], **command)
        control["command"] = base64.b64encode(canonical(inner)).decode()
    payload = sign(control, private)
    item = submit(api, payload, control)
    identifier = item["id"]
    print("Submitted", action, identifier, flush=True)
    delays = (4, 6, 10, 15, 20, 30, 30, 45, 60, 90, 120, 150, 180, 120)
    for delay in delays:
        require(item["payload"] == payload, "different signed task")
        if item["status"] == "completed":
            return confirm(item, control), control
        require(item["status"] in ("pending", "running"), "host declined " + action)
        remaining = deadline-int(time.time())
        require(remaining > 0, "host receipt not confirmed before expiry")
        time.sleep(min(delay, remaining))
        item = observed_task(api, identifier)
    require(item["payload"] == payload, "different signed task")
    return confirm(item, control), control


def predecessor(repo, base, prev, intent, expected):
    earlier = transition(prev)
    commit = invoke("git", "log", "-1", "--format=%H", base, "--", str(HOSTS)).decode().strip()
    # An observation can be interrupted before the CI job even starts.
    # Walk only identical, read-only declarations. Never skip a writer,
    # another release, or the successful stage receipt.
    if intent["action"] == "preflight" and earlier == {**intent, "action":"withdraw"}:
        # Re-establish a baseline after an interrupted withdrawal. This
        # observation may only succeed against a still-admitted live Edge.
        # Bind to the last *successful* preflight, never assume a write failed.
        commit = invoke("git", "log", "-1", "--format=%H", commit+"^", "--", str(HOSTS)).decode().strip()
        earlier = transition(json.loads(invoke("git", "show", commit+":"+str(HOSTS))))
        expected = "preflight"
    elif intent["action"] == "preflight" and earlier == intent:
        history = invoke("git", "log", "-8", "--format=%H", commit+"^", "--", str(HOSTS))
        for commit in history.decode().splitlines():
            earlier = transition(json.loads(invoke("git", "show", commit+":"+str(HOSTS))))
            if earlier != intent:
                break
    require(earlier == {**intent, "action": expected}, "handoff predecessor or release differs")
    prior = previous_receipt(repo, commit)
    require(prior["head"] == commit and prior["machine"] == intent["machine"] and
            prior["action"] == expected, "unexpected host receipt")
    return prior


def exit_receipt(api, repo, head, intent, row, updater, private, inputs, *, until=None):
    receipt, control = task(api, repo, head, intent, row, updater, private, "inspect-exit",
                            extra=dict(inputs=inputs), until=until)
    # Reuse the same runtime, workload and volume checks as an operator inspection.
    reason = exit_verdict(receipt["result"], row, control)
    require(reason in {"ssh_coverage", "requests_active", "quic_connections", "tcp_connections",
                       "withdrawal_required"}, "exit inspection held: " + reason)
    return receipt


def check_preparation(intent, facts, prior, items):
    require(all(i["attached"] for i in items.values()), "cluster is no longer the sole public receiver")
    if prior["action"] == "stage":
        ready = prior["result"]
        require(ready["staged"] == intent["manifest"] and ready["predecessor"] == facts["observed"]["digest"]
                and ready["configuration"] == facts["staged"]["configuration"], "staged package changed")
    else:
        baseline = prior["inspection"]["result"]
        require(prior["bindings"] == bindings.fingerprint(items) and
                all(baseline[k] == facts[k] for k in ("staged", "runtime", "management", "agent", "ssh")) and
                baseline["observed"]["digest"] == facts["observed"]["digest"], "changed maintenance inputs")


def handoff(api, doc, prev, snapshot, repo, base, head, private):
    intent = transition(doc)
    action = intent["action"]
    expected = {"preflight": "stage", "withdraw": "preflight", "verify-withdrawal": "withdraw"}[action]
    prior = predecessor(repo, base, prev, intent, expected)
    member(intent, snapshot, head)
    policy, binding = read(POLICY), read(PAIRING)
    row, peer = bindings.peer_rows(snapshot, intent, binding)
    require(row["bootID"] == prior["boot"] and not row["roles"]["dns"], "host changed or DNS handoff required")
    updater = registered_updater(api, row, "inspect-exit")["id"]
    with tempfile.TemporaryDirectory() as tmp:
        manifest, _ = qualified(intent, Path(tmp), repo)
        inputs = launch_inputs(intent, row, binding, manifest, repo)
    receipt = exit_receipt(api, repo, head, intent, row, updater, private, inputs)
    facts = receipt["result"]
    check_preparation(intent, facts, prior, snapshot["bindings"])
    listen = intent["listen"]
    absent = action == "verify-withdrawal"
    report = traffic.coverage(api, policy, snapshot, row, peer, listen, facts["ssh"], absent=absent)
    result = dict(head=head, machine=row["machine"], boot=row["bootID"], action=action, task=receipt["task"],
                  inspection=receipt, bindings=bindings.fingerprint(snapshot["bindings"]), coverage=report,
                  previous=prior["head"])
    if absent:
        traffic.exclusion(api, row, listen)
        stopped = traffic.probe(policy, row, listen, announce=False)
        require(stopped["body"] == report["peer"]["body"], "different drained response")
        gone = int(time.time())
        result.update(original=prior["original"], discovery=prior["discovery"], stopped=stopped,
                      selection_gone=gone, dns_expires=gone + prior["ttl"] + 1)
    else:
        parity = traffic.parity(api, binding["pair"], listen, drained=False)
        local = traffic.probe(policy, row, listen, announce=True)
        require(parity["alternate"] == report["address"] and local["body"] == report["peer"]["body"],
                "paired response or address differs")
        original = traffic.original_control(traffic.endpoint(api, row, listen, drained=False))
        if action == "preflight" and prior["action"] == "preflight":
            require(original == prior["original"] and local["announcement"] == prior["local"]["announcement"],
                    "previous withdrawal changed live control")
        ttl = max(report["authority"]["ttl"], *(p["ttl"] for p in report["dns"]["plans"].values()))
        require(0 < ttl <= 3600, "unaccounted DNS cache lifetime")
        result.update(parity=parity, original=original, local=local, ttl=ttl)
        if action == "withdraw":
            require(original == prior["original"] and gh(f"repos/{repo}/git/ref/heads/main")["object"]["sha"] == head,
                    "superseded withdrawal")
            result["ttl"] = max(ttl, prior["ttl"])
            result["discovery"] = traffic.withdraw(api, policy, row, listen, original)
    print("Verified", action, row["node"], "paired public protocols, DNS and SSH", result["bindings"])
    return result
