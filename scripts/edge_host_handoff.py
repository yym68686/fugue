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
from scripts.edge_host_enrollment import (HOSTS, PAIRING, digest, gh, invoke, last_edit, member, observed_task,
                                          previous_receipt, published_receipt, qualified, read, registered_updater, require,
                                          sign, submit)
from scripts.edge_host_operations import confirm, exit_verdict, fields, launch_inputs, timestamp, signed_object


def independent_boot(api, original, updater, fence, *, since, require_restart=True, max_age=120):
    """A Kubernetes Node can survive a reboot with stale status. Use the registered host."""
    item = registered_updater(api, original, "inspect-fence")
    require(item["id"] == updater and set(item["capabilities"]) ==
            {"heartbeat", "standalone-host", "operate-edge-host"}, "independent updater not active")
    seen = datetime.fromisoformat(item["last_heartbeat_at"].replace("Z", "+00:00"))
    require(seen.tzinfo is not None and seen.timestamp() >= since and
            (datetime.now(timezone.utc)-seen).total_seconds() < max_age, "need a fresh post-fence heartbeat")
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
    # The five-minute maintenance clock starts when the host acknowledges
    # the task. Avoid spending most of that window waiting to read the reply.
    if action == "maintain":
        delays = (10,) + (20,) * 45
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
    # Walk only identical read-only declarations. A preflight after an
    # interrupted withdrawal must prove the live node is still admitted.
    if intent["action"] == "preflight" and earlier == dict(intent, action="withdraw"):
        base = last_edit(base, HOSTS) + "^"
        earlier = transition(json.loads(invoke("git", "show", base+":"+str(HOSTS))))
        expected = "preflight"
    elif intent["action"] in ("preflight", "verify-withdrawal"):
        for _ in range(8):
            if earlier != intent:
                break
            base = last_edit(base, HOSTS) + "^"
            earlier = transition(json.loads(invoke("git", "show", base+":"+str(HOSTS))))
    require(earlier == {**intent, "action": expected}, "handoff predecessor or release differs")
    commit, prior = published_receipt(repo, base, HOSTS)
    require(prior["head"] == commit and prior["machine"] == intent["machine"] and
            prior["action"] == expected, "unexpected host receipt")
    return prior


def exit_receipt(api, repo, head, intent, row, updater, private, inputs, *, until=None):
    receipt, control = task(api, repo, head, intent, row, updater, private, "inspect-exit",
                            extra=dict(inputs=inputs), until=until)
    # Reuse the same runtime, workload and volume checks as an operator inspection.
    reason = exit_verdict(receipt["result"], row, control, restoring=intent["action"] == "reattach")
    require(reason in {"ssh_coverage", "requests_active", "quic_connections", "tcp_connections",
                       "withdrawal_required"}, "exit inspection held: " + reason)
    return receipt


def check_preparation(intent, facts, prior, items):
    attached = intent["action"] != "detach"
    require(items and all(i["attached"] is attached for i in items.values()), "unexpected public receiver")
    if prior["action"] == "stage":
        ready = prior["result"]
        require(ready["staged"] == intent["manifest"] and ready["predecessor"] == facts["observed"]["digest"]
                and ready["configuration"] == facts["staged"]["configuration"], "staged package changed")
    else:
        baseline = prior["inspection"]["result"]
        require(prior["bindings"] == bindings.fingerprint(items) and
                all(baseline[k] == facts[k] for k in ("staged", "runtime", "management", "agent", "ssh")) and
                baseline["observed"]["digest"] == facts["observed"]["digest"], "changed maintenance inputs")


HISTORY_LIMIT = 256


def isolation_history(base, prev, intent):
    """Return the original declaration and every identical detach since it, newest first."""
    interrupted = []
    # Each declaration needs at least one task plus the isolation boundary
    # in the same bounded updater history. Never infer success from Git.
    while transition(prev) == intent:
        require(len(interrupted) + 1 < HISTORY_LIMIT, "isolation history exceeds the updater window")
        commit = last_edit(base, HOSTS)
        require(re.fullmatch("[a-f0-9]{40}", commit), "missing withdrawal declaration")
        interrupted.append(commit)
        base = commit + "^"
        parent = json.loads(invoke("git", "show", base+":"+str(HOSTS)))
        require(prev["generation"] == parent["generation"] + 1, "unexpected host generation")
        prev = parent
    return base, prev, interrupted


def inspected_only(api, updater, intent, row, anchor, interrupted, inputs):
    """Prove one read-only maintenance sequence per interrupted declaration."""
    require(re.fullmatch(r"[a-zA-Z0-9_-]{1,160}", updater), "invalid updater")
    tasks = api("GET", f"/v1/node-update-tasks?node_updater_id={updater}&limit={HISTORY_LIMIT}&details=false")["tasks"]
    # Most recent first. Each window has one maintain followed by at most
    # one inspect-exit. Ignore only readers that cannot change ownership.
    remaining = iter(interrupted)
    head = next(remaining, None)
    inspected = False
    for summary in tasks:
        require(summary["node_updater_id"] == updater, "different updater history")
        if summary["type"] in ("report-image-cache-inventory", "report-lvm-localpv-inventory"):
            continue
        require(summary["status"] == "completed" and summary["type"] == "operate-edge-host",
                "unexpected action since isolation")
        item = observed_task(api, summary["id"])
        if item["id"] == anchor["task"]:
            require(head is None, "incomplete pre-fence observation sequence")
            initial = fields(dict(intent, action="inspect-exit"), row, updater, anchor["head"])
            require(confirm(item, dict(initial, inputs=inputs)) == anchor["inspection"],
                    "different isolation inspection")
            return
        require(head is not None, "unexpected host operation before maintenance")
        action = json.loads(base64.b64decode(item["payload"]["statement"], validate=True))["action"]
        expected = fields(dict(intent, action=action), row, updater, head)
        if action == "inspect-exit":
            require(not inspected, "duplicate exit inspection")
            expected["inputs"] = inputs
            inspected = True
        else:
            require(action == "maintain", "prior host write requires readback")
            head = next(remaining, None)
            inspected = False
        confirm(item, expected)
    raise ValueError("missing isolation task boundary")


def handoff(api, doc, prev, snapshot, repo, base, head, private):
    intent = transition(doc)
    action = intent["action"]
    if action == "reattach":
        return reattach(api, repo, base, head, intent, prev, private, snapshot)
    expected = {"preflight": "stage", "withdraw": "preflight", "verify-withdrawal": "withdraw",
                "isolate": "verify-withdrawal", "detach": "isolate"}[action]
    if action == "detach":
        base, prev, interrupted = isolation_history(base, prev, intent)
    prior = predecessor(repo, base, prev, intent, expected)
    member(intent, snapshot, head)
    policy, binding = read(POLICY), read(PAIRING)
    row, peer = bindings.peer_rows(snapshot, intent, binding)
    require(row["bootID"] == prior["boot"] and not row["roles"]["dns"], "host changed or DNS handoff required")
    registered = registered_updater(api, row, "inspect-exit")
    require("standalone-host" not in registered["capabilities"], "host already detached")
    updater = registered["id"]
    with tempfile.TemporaryDirectory() as tmp:
        manifest, _ = qualified(intent, Path(tmp), repo)
        inputs = launch_inputs(intent, row, binding, manifest, repo)
    if action == "detach":
        inspected_only(api, updater, intent, row, prior, interrupted, inputs)
        return detach(api, repo, head, intent, row, peer, updater, private, inputs, snapshot, policy, prior)
    receipt = exit_receipt(api, repo, head, intent, row, updater, private, inputs)
    facts = receipt["result"]
    check_preparation(intent, facts, prior, snapshot["bindings"])
    listen = intent["listen"]
    absent = action in ("verify-withdrawal", "isolate")
    report = traffic.coverage(api, policy, snapshot, row, peer, listen, facts["ssh"], absent=absent)
    result = dict(head=head, machine=row["machine"], boot=row["bootID"], action=action, task=receipt["task"],
                  inspection=receipt, bindings=bindings.fingerprint(snapshot["bindings"]), coverage=report,
                  previous=prior["head"])
    if absent:
        traffic.exclusion(api, row, listen)
        stopped = traffic.probe(policy, row, listen, announce=False)
        require(stopped["body"] == report["peer"]["body"], "different drained response")
        observed = int(time.time())
        if action == "isolate":
            gone, expires = prior["selection_gone"], prior["dns_expires"]
            require(0 < gone <= expires <= observed and 0 < prior["discovery"]["expires"] <= observed,
                    "previous DNS and HTTP/3 announcements have not expired")
            require(stopped["body"] == prior["stopped"]["body"] and
                    prior["coverage"]["address"] == report["address"], "changed public successor")
        else:
            gone, expires = observed, observed + prior["ttl"] + 1
        result.update(original=prior["original"], discovery=prior["discovery"], stopped=stopped,
                      selection_gone=gone, dns_expires=expires, observed=observed)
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


def exit_proof(prior, receipt, report, now):
    facts = receipt["result"]
    require(0 < prior["selection_gone"] <= prior["dns_expires"] <= now and
            0 < prior["discovery"]["expires"] <= now and now - 120 < facts["at"] <= now,
            "withdrawal or live inspection expired")
    require(prior["coverage"]["address"] == report["address"] and
            prior["coverage"]["ssh"]["digest"] == report["ssh"]["digest"] and
            report["ssh"]["count"] == facts["ssh"]["routes"], "different replacement receiver")
    # The updater applies exactly the same physical conditions to a second
    # inspection inside its ownership lock immediately before persisting.
    from internal.api.internal.nodeinstaller.edge_host_fence import match_exit
    proof = dict(agent=facts["agent"]["identity"], configuration=facts["staged"]["configuration"],
                 coverage=digest(canonical(report)), management=facts["management"],
                 mounts=facts["runtime"]["mounts"], predecessor=facts["observed"]["digest"],
                 report=digest(canonical(receipt)), ssh=report["ssh"]["digest"],
                 workloads=facts["runtime"]["workloads"], observed=facts["at"],
                 selection_gone=prior["selection_gone"], dns_expires=prior["dns_expires"],
                 advertisement_expires=prior["discovery"]["expires"])
    match_exit(proof, facts)
    return proof


def detach(api, repo, head, intent, row, peer, updater, private, inputs, snapshot, policy, prior):
    # The previous successful workflow includes the separate Service writer.
    # Its completion alone does not prove that clients have stopped using it.
    coverage = prior["coverage"]
    require(prior["bindings"] == bindings.fingerprint(snapshot["bindings"]) and
            not any(i["attached"] for i in snapshot["bindings"].values()), "public bindings still attached")
    window, _ = task(api, repo, head, intent, row, updater, private, "maintain")
    until = window["result"]["until"]
    require(until > int(time.time()) + 90, "maintenance window unavailable")
    report = traffic.coverage(api, policy, snapshot, row, peer, intent["listen"],
                              prior["inspection"]["result"]["ssh"], absent=True, until=until-90)
    require(report["address"] == coverage["address"], "alternate changed")
    receipt = exit_receipt(api, repo, head, intent, row, updater, private, inputs, until=until)
    facts = receipt["result"]
    check_preparation(intent, facts, prior, snapshot["bindings"])
    require(window["result"]["observed"] == facts["observed"], "different predecessor in maintenance")
    traffic.exclusion(api, row, intent["listen"])
    proof = exit_proof(prior, receipt, report, int(time.time()))
    fence, _ = task(api, repo, head, intent, row, updater, private, "fence-cluster",
                    extra=dict(inputs=inputs, exit=proof), until=min(until, proof["observed"]+120))
    guard = fence["result"]
    require(guard["state"] == "fenced" and guard["report"] == proof["report"] and
            guard["observed"] == facts["observed"] and guard["previous_boot"] == row["bootID"] and
            DIGEST.fullmatch(guard["fence"]), "unexpected cluster fence receipt")
    return dict(head=head, machine=row["machine"], boot=row["bootID"], action="detach", task=fence["task"],
                previous=prior["head"], original=prior["original"], bindings=prior["bindings"], updater=updater,
                discovery=prior["discovery"], selection_gone=prior["selection_gone"], dns_expires=prior["dns_expires"],
                coverage=report, inspection=receipt, fence=fence, exit=proof)


def reattach(api, repo, base, head, intent, prev, private, snapshot):
    """A separately requested recovery requires a live cluster, including all former Services."""
    member(intent, snapshot, head)
    previous = transition(prev)
    commit, prior = published_receipt(repo, base, HOSTS)
    require(previous["action"] in ("isolate", "return-cluster") and prior["head"] == commit and
            prior["machine"] == intent["machine"] and prior["action"] == previous["action"],
            "no confirmed return to cluster")
    source, anchor = previous, prior
    if previous["action"] == "return-cluster":
        origin = previous["detachment"]
        invoke("git", "merge-base", "--is-ancestor", origin, base)
        source = transition(json.loads(invoke("git", "show", origin + ":" + str(HOSTS))))
        anchor = previous_receipt(repo, origin)
        require(anchor["action"] == source["action"] == "detach" and anchor["head"] == origin and
                anchor["fence"]["result"]["fence"] == prior["fence"], "different cluster fence")
    binding = read(PAIRING)
    row, peer = bindings.peer_rows(snapshot, intent, binding)
    items = snapshot["bindings"]
    require(intent == dict(source, action="reattach", bootHash=digest(row["bootID"].encode())) and
            items and not any(i["attached"] for i in items.values()) and
            bindings.fingerprint(items) == anchor["bindings"], "different retained bindings")
    updater = registered_updater(api, row, "inspect-exit")
    require("standalone-host" not in updater["capabilities"] and not row["roles"]["dns"],
            "waiting for the restored cluster updater")
    with tempfile.TemporaryDirectory() as tmp:
        manifest, _ = qualified(intent, Path(tmp), repo)
        inputs = launch_inputs(source, row, binding, manifest, repo)
    inspection = exit_receipt(api, repo, head, intent, row, updater["id"], private, inputs)
    facts = inspection["result"]
    require(facts["staged"] == anchor["inspection"]["result"]["staged"] and
            facts["ssh"] == anchor["inspection"]["result"]["ssh"], "different retained generation or SSH routes")
    report = traffic.coverage(api, read(POLICY), snapshot, row, peer, intent["listen"], facts["ssh"], absent=True)
    require(report["address"] == anchor["coverage"]["address"], "alternate changed")
    return dict(head=head, action="reattach", machine=row["machine"], boot=row["bootID"], task=inspection["task"],
                previous=prior["head"], inspection=inspection, coverage=report, bindings=anchor["bindings"],
                selection_gone=anchor["selection_gone"], dns_expires=anchor["dns_expires"],
                discovery=anchor["discovery"], original=anchor["original"], observed=facts["at"])
