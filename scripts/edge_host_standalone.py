"""Complete a withdrawn Edge handoff through the registered standalone updater."""
import json
from pathlib import Path
import re
import tempfile
import time

from scripts import edge_host_bindings as bindings
from scripts import edge_host_traffic as traffic
from scripts.edge_fleet import POLICY
from scripts.edge_fleet_host import DIGEST, execute, transition
from scripts.edge_gateway_pair import canonical
from scripts.edge_host_enrollment import (HOSTS, PAIRING, digest, distribute, gh, invoke, observed_task,
                                          previous_receipt, published_receipt, qualified, read, registered_updater, require)
from scripts.edge_host_handoff import TASK_MINIMUM, check_isolation, independent_boot, resolve_command, task
from scripts.edge_host_operations import (check_cold, check_stage, confirm, fields, inspection, launch_inputs, enrolled_manager,
                                          ordered, release, timestamp)


def validate_release(old, intent, baseline, target):
    """A runtime update cannot install a new manager or service unit."""
    require(intent["manager"] == enrolled_manager(intent, baseline),
            "manager differs from the enrollment for this cluster exit")
    variable = {"action", "generation", "engine", "platform", "detachment", "fence", "manager"}
    if intent["action"] != "start-worker":
        variable.update(("revision", "manifest", "archive", "run", "attempt", "publication"))
    if intent["action"] == "restore-host":
        variable.update(("transaction", "observation"))
    require(all(old.get(k) == intent.get(k) for k in (old.keys() | intent.keys()) - variable),
            "different manager, binding or initial source")
    platform = old.get("platform")
    if intent.get("platform") != platform:
        require(platform and intent["action"] != "start-worker" and
                intent.get("platform") == dict(platform, source="selected"),
                "different platform certificate or source")
    unit = "units/fugue-host-edge.service"
    require(baseline["files"]["bin/fugue-edge-host"] == old["manager"] and
            baseline["arch"] == target["arch"] and baseline["files"][unit] == target["files"][unit],
            "installed host manager, architecture or unit differs")


def exit_declaration(commit):
    require(re.fullmatch("[0-9a-f]{40}", commit), "invalid exit revision")
    old = transition(json.loads(invoke("git", "show", commit + ":" + str(HOSTS))))
    require(old and old["action"] == "detach", "unknown detachment")
    return old


def detached_owner(api, repo, intent, snapshot, binding, manifest, base, head, history=None):
    """Recover authority from the successful fence and its actual updater receipt.

    The retained cluster Node only identifies the installation. Its Ready flag,
    pod list and advertised boot may all be stale after the reboot.
    """
    commit = intent["detachment"]
    invoke("git", "merge-base", "--is-ancestor", commit, base)
    old = exit_declaration(commit)
    require(snapshot["revision"] == head and
            snapshot["schema"] == "fugue.edge-host-inventory/v1", "unknown detachment")
    baseline = manifest
    if old["manifest"] != intent["manifest"]:
        with tempfile.TemporaryDirectory() as tmp:
            baseline, _ = qualified(old, Path(tmp), repo, history)
    validate_release(old, intent, baseline, manifest)
    anchored = previous_receipt(repo, commit, history)
    original, peer = bindings.peer_rows(snapshot, intent, binding)
    items = snapshot["bindings"]
    require(anchored["action"] == "detach" and anchored["head"] == commit and
            anchored["machine"] == original["machine"] and not original["roles"]["dns"] and
            digest(anchored["boot"].encode()) == old["bootHash"] and
            anchored["bindings"] == bindings.fingerprint(items) and items and
            not any(i["attached"] for i in items.values()), "different public ownership")
    original = dict(original, bootID=anchored["boot"])
    updater = anchored["updater"]
    expected = fields({**old, "action": "fence-cluster"}, original, updater, commit)
    expected.update(inputs=launch_inputs(old, original, binding, baseline, repo), exit=anchored["exit"])
    fence = confirm(observed_task(api, anchored["task"]), expected)
    require(fence == anchored["fence"] and fence["result"]["fence"] == intent["fence"] and
            fence["result"]["report"] == digest(canonical(anchored["inspection"])), "different fence task")
    # The regular timer is slower than the proof lifetime. This first read
    # allows only a boot-bound request to open the short maintenance window.
    current = independent_boot(api, original, updater, intent["fence"], since=anchored["exit"]["observed"],
                               max_age=900, require_restart=intent["action"] != "return-cluster")
    return original, current, peer, anchored, baseline


def previous_leases(receipt):
    # Only inherit deadlines from an exact, successfully observed predecessor.
    # A resumed host has no transferable withdrawal.
    if receipt["action"] == "verify-host":
        require("leases" in receipt and "admission" not in receipt, "verify the current withdrawal first")
        return receipt["leases"]
    require(receipt["action"] in ("start-worker", "switch-engine"), "missing withdrawn predecessor")
    report = receipt["withdrawal"]
    return {k: int(traffic.moment(report[k])) for k in ("selection_gone", "dns_expires", "advertisement_expires")}


def observed_leases(prior, public):
    # This probe covers both transports after checking both DNS authorities.
    # A recovery without a verified pre-drain sample covers every allowed TTL.
    ttl = prior["ttl"] if prior else traffic.MAX_DNS_TTL
    require(type(ttl) is int and 0 < ttl <= traffic.MAX_DNS_TTL, "unknown DNS lifetime")
    gone = public["at"]
    expires = traffic.announcement_expiry(public)
    if prior:
        expires = max(expires, prior["discovery"]["expires"])
    return dict(selection_gone=gone, dns_expires=gone + ttl + 1, advertisement_expires=expires)


def withdrawal_deadline(leases):
    require(0 < leases["selection_gone"] <= leases["dns_expires"] and
            leases["advertisement_expires"] > 0, "invalid discovery leases")
    return max(leases["dns_expires"], leases["advertisement_expires"])


def require_expired(leases, now):
    require(withdrawal_deadline(leases) <= now, "discovery leases outstanding")


HANDOFF_RESERVE = 105


def listener_idle(live, activity):
    require(live["invocation"] and activity["invocation"] == live["invocation"] and
            activity["draining"] is True, "host listener has not drained (unexpected owner or admission state)")
    counts = [activity[k] for k in ("tcp", "quic", "requests")]
    require(all(type(n) is int and n >= 0 for n in counts), "host listener has not drained (invalid activity counts)")
    return not any(counts)


def require_idle(live, activity):
    require(listener_idle(live, activity), "host listener has not drained")


def verified_withdrawal(proof):
    """Describe the inspected process at verification, never a permit to switch."""
    selected = proof["selected"]
    live = selected["live"]
    inspections = proof["receipts"]
    require(proof["action"] == "verify-host" and "admission" not in proof and inspections,
            "missing withdrawn host verification")
    inspection = inspections[-1]
    result = inspection["result"]
    require(selected["state"] in ("committed", "restored") and live["machine"] == proof["machine"]
            and live["boot"] == proof["boot"] and not proof["public"]["announcement"]
            and inspection["head"] == proof["head"] and inspection["action"] == "inspect-fence"
            and result["state"] == "isolated" and result["observed"] == selected,
            "unverified sender process or announcement")
    activity = result["activity"]
    return dict(idle=listener_idle(live, activity), tcp=activity["tcp"], quic=activity["quic"],
                requests=activity["requests"], discoveryExpiresAtUnix=withdrawal_deadline(previous_leases(proof)))


def withdrawn(status, isolated, anchor, coverage, now, *, leases=None):
    """Encode the manager contract in its exact Go struct order."""
    live, proof = status["live"], anchor["exit"]
    if leases is None:
        leases = proof
    require_expired(leases, now)
    facts = isolated["result"]
    require(facts["observed"] == status and facts["state"] == "isolated" and
            facts["report"] == proof["report"] and
            coverage["ssh"]["digest"] == proof["ssh"] and
            coverage["address"] == anchor["coverage"]["address"], "missing independent coverage")
    if live["current"]["engine"] == "off":
        # The host has no selection, the former boot is gone, and the
        # isolated cold check has no bind capability.
        require("cold" in facts and not live["invocation"] and live["started"] == 0 and not live.get("vacant"),
                "independent bootstrap not confirmed")
        clients = inflight = 0
    else:
        activity = facts["activity"]
        require_idle(live, activity)
        clients, inflight = activity["tcp"] + activity["quic"], activity["requests"]
    return dict(machine=live["machine"], boot=live["boot"], role="edge", predecessor=status["digest"],
                observed=timestamp(now), selection_gone=timestamp(leases["selection_gone"]),
                dns_expires=timestamp(leases["dns_expires"]),
                advertisement_expires=timestamp(leases["advertisement_expires"]),
                inventory=digest(canonical(isolated)), external_report=digest(canonical(anchor["fence"])),
                alternate_coverage=digest(canonical(coverage)), current_connections=clients, inflight=inflight,
                ssh_consumers=0, cluster_consumers=0, authority_report="")


def check_target(status, target):
    live = status["live"]
    require(live["current"] == target and not live.get("vacant") and
            status["state"] in ("committed", "awaiting_external_proof", "restored"),
            "different generation or owner")
    traffic.listener_args(status)


class HostWindow:
    """Bind all calls to one selected machine, updater, boot, source and deadline."""

    def __init__(self, api, repo, head, intent, current, updater, private):
        self.api, self.repo, self.head = api, repo, head
        self.intent, self.current, self.updater = intent, current, updater
        self.private = private
        self.until = None
        self.receipts = []

    def submit(self, action, *, extra=None, command=None, until=None):
        if self.until is not None:
            until = self.until if until is None else min(self.until, until)
        outcome, control = task(self.api, self.repo, self.head, self.intent, self.current, self.updater,
                                self.private, action, extra=extra, command=command, until=until)
        self.receipts.append(outcome)
        return outcome, control

    def begin(self, original, fence):
        receipt, control = self.submit("maintain")
        self.until = receipt["result"]["until"]
        require(int(time.time()) + 90 < self.until <= control["expires"], "maintenance window unavailable")
        # Completion is acknowledged just before the post-task heartbeat.
        time.sleep(5)
        renewed = independent_boot(self.api, original, self.updater, fence, since=control["issued"],
                                   require_restart=self.intent["action"] != "return-cluster")
        require(renewed == self.current, "boot changed before dispatch")
        return receipt["result"]["observed"]

    def inspect(self, original, anchor, before):
        # A peer sweep already in flight may briefly occupy a withdrawn
        # listener. Only a valid busy observation permits another read.
        # No stage or activation is retried. Keep every receipt and reserve
        # time for both the task and the subsequent handoff.
        for delay in (0, 6, 12):
            if delay:
                require(self.until - time.time() > HANDOFF_RESERVE + TASK_MINIMUM + delay,
                        "insufficient time to observe drain")
                time.sleep(delay)
            receipt, control = self.submit("inspect-fence", extra=dict(fence=self.intent["fence"]))
            status = check_isolation(receipt, original, self.current, anchor["fence"])
            require(status == before, "host changed")
            live = status["live"]
            if live["current"]["engine"] == "off":
                check_cold(receipt["result"]["cold"], control["issued"])
            if self.intent["action"] != "switch-engine" or listener_idle(live, receipt["result"]["activity"]):
                return receipt, status
        activity = receipt["result"]["activity"]
        raise ValueError(f"host listener has not drained (tcp={activity['tcp']} quic={activity['quic']} "
                         f"requests={activity['requests']})")

    def stage(self, inputs, predecessor):
        inspected, control = self.submit("inspect-inputs", extra=dict(inputs=inputs))
        data = inspection(inspected, control)
        require(data["observed"] == predecessor, "new owner before staging")
        now = int(time.time())
        target = {**inputs, "configuration": data["configuration"]}
        authorization = release(dict(control, issued=now, expires=self.until), target, predecessor["digest"],
                                "", self.private)
        staged, _ = self.submit("stage", extra=dict(inputs=inputs), command=dict(release=authorization))
        check_stage(staged, self.intent, data, now)
        return selection(inputs, data["configuration"])

    def send(self, request):
        action = request["action"]
        require(request["role"] == "edge" and request["machine"] == self.current["machine"],
                "unexpected manager request")
        body = {k: v for k, v in request.items() if k not in ("action", "machine", "role")}
        response, _ = self.submit(action, command=body or None)
        return response["result"]

    def run(self, directive, command):
        observed = {}
        try:
            # Reuse the same plan, compare, execute-once and readback logic as
            # the cluster coordinator. The independent fence replaced its Node.
            execute(directive, command, [], self.send, observed.__setitem__)
        finally:
            if "after" in observed:
                state = observed["after"]
                print("Read back", state["state"], state["digest"], state.get("transaction"), flush=True)
        return observed["after"]

    def activate(self, before, target, report):
        now = int(time.time())
        control = fields(self.intent, self.current, self.updater, self.head)
        control.update(issued=now, expires=min(now + 120, self.until))
        version = release(control, target, before["digest"], digest(ordered(report)), self.private)
        directive = dict(machine=self.current["machine"], role="edge", action="apply",
                         predecessor=before["digest"], **target)
        result = self.run(directive, dict(action="apply", release=version, withdrawal=report))
        check_target(result, target)
        return result

    def resolve(self, status, action, report):
        directive = dict(machine=self.current["machine"], role="edge", action=action,
                         transaction=status["transaction"], observation=status["digest"])
        body = resolve_command(status, action, digest(canonical(report)), int(time.time()), self.private)
        return self.run(directive, dict(action="resolve", **body))


def selection(intent, configuration):
    return dict(engine=intent["engine"], generation=intent["generation"], revision=intent["revision"],
                manifest=intent["manifest"], configuration=configuration)


def check_previous(intent, previous, current, anchor, repo, base, history=None):
    action = intent["action"]
    predecessor = transition(previous)
    if action == "start-worker":
        require(predecessor and predecessor["action"] == "detach" and
                intent == dict(predecessor, action=action, detachment=anchor["head"],
                               fence=anchor["fence"]["result"]["fence"]) and
                current["state"] == "unassigned" and current["live"]["current"]["engine"] == "off",
                "initial activation must use the exact cold Worker")
        return
    if action == "return-cluster":
        require(current["state"] in ("unassigned", "restored") and current["live"]["current"]["engine"] == "off"
                and not current["live"].get("vacant"), "release the standalone receiver before returning to K3s")
        return
    live = current["live"]["current"]
    if action == "restore-host":
        require(current["state"] in ("awaiting_external_proof", "stopped_during_handoff") and
                current["transaction"] == intent["transaction"] and current["digest"] == intent["observation"] and
                live == selection(intent, live["configuration"]), "rollback observation no longer current")
        return
    if action == "verify-host":
        check_target(current, selection(intent, live["configuration"]))
        if not predecessor or predecessor["action"] != "withdraw-host":
            return
    allowed = {
        "verify-host": ("withdraw-host",),
        "withdraw-host": ("resume-host", "verify-host"),
        "switch-engine": ("start-worker", "switch-engine", "verify-host"),
        "resume-host": ("start-worker", "switch-engine", "verify-host"),
    }
    require(predecessor and predecessor["action"] in allowed.get(action, ()) and
            predecessor["detachment"] == intent["detachment"] and predecessor["fence"] == intent["fence"],
            "verified host predecessor required")
    check_target(current, selection(predecessor, live["configuration"]))
    commit, prior = published_receipt(repo, base, HOSTS, history)
    require(prior["head"] == commit and prior["machine"] == intent["machine"] and
            prior["action"] == predecessor["action"] and current["state"] in ("committed", "restored") and
            prior["selected"] == current and prior["public"]["digest"], "unverified engine predecessor")
    if action != "switch-engine":
        require(intent == dict(predecessor, action=action), "cannot modify a generation during traffic control")
        if action == "withdraw-host":
            require(prior.get("admission", {}).get("announcement"), "no confirmed host admission")
        elif action == "resume-host":
            require("admission" not in prior, "host already admitted")
        return prior
    require(intent["generation"] == live["generation"]+1, "switch must advance one generation")
    if "platform" in predecessor:
        require(intent.get("platform") == dict(predecessor["platform"], source="selected"),
                "switch must retain the authorized platform certificate")
    return prior


def confirm_public(window, policy, status, coverage, *, announce=False):
    local = traffic.probe(policy, window.current, window.intent["listen"], announce=announce, owner=status)
    require(local["body"] == coverage["peer"]["body"], "different origin response after handoff")
    if status["state"] in ("awaiting_external_proof", "restored"):
        result = window.resolve(status, "confirm", dict(local=local, coverage=coverage))
        require(result["state"] in ("committed", "restored") and result["digest"] == status["digest"],
                "different owner after confirmation")
    else:
        result = status
    return result, local


def confirmation_task(window, anchor, selected):
    api, current = window.api, window.current
    proof = registered_updater(api, current, "observe")
    labels = proof["labels"]
    require(proof["id"] == anchor["updater"] and labels["fugue.io/host-fence-task"] == anchor["task"] and
            labels["fugue.io/host-boot-id"] == current["bootID"] and
            labels["fugue.io/host-observation"] == selected["digest"], "standalone heartbeat differs")
    task_id = labels["fugue.io/host-confirm-task"]
    confirmations = [r["task"] for r in window.receipts if r["action"] == "resolve" and
                     r["result"].get("observed") == selected]
    if confirmations:
        require(confirmations == [task_id], "different selection confirmation")
    return task_id


def admitted_host(window, policy, snapshot, peer, anchor, pair, status):
    """Prove the current owner after restart or before a new maintenance window."""
    api, row, listen = window.api, window.current, window.intent["listen"]
    parity = traffic.parity(api, pair, listen, drained=False)
    absent = parity["maintenance"]
    coverage = traffic.coverage(api, policy, snapshot, row, peer, listen, anchor["inspection"]["result"]["ssh"],
                                absent=absent, detached=True, drained=False, until=window.until - 60)
    # The last published TTL is unknown if the listener was already
    # excluded. Today's records only establish the surviving peer's TTL.
    ttl = traffic.MAX_DNS_TTL if absent else traffic.dns_lifetime(coverage)
    require(coverage["address"] == parity["alternate"] == anchor["coverage"]["address"], "alternate changed")
    require(traffic.original_control(traffic.endpoint(api, row, listen, drained=False)) == anchor["original"],
            "different live admission")
    selected, public = confirm_public(window, policy, status, coverage, announce=True)
    task = confirmation_task(window, anchor, selected)
    result = dict(selected=selected, public=public, coverage=coverage, parity=parity, ttl=ttl, task=task)
    if window.intent["action"] == "verify-host":
        return dict(result, admission=public)
    require(gh(f"repos/{window.repo}/git/ref/heads/main")["object"]["sha"] == window.head,
            "superseded host withdrawal")
    discovery = traffic.withdraw(api, policy, row, listen, anchor["original"], owner=selected)
    require(discovery["stopped"]["body"] == public["body"], "different origin after withdrawal")
    return dict(result, discovery=discovery)


def operate(api, doc, prev, snapshot, repo, base, head, private, *, history=None):
    intent = transition(doc)
    policy, binding = read(POLICY), read(PAIRING)
    action = intent["action"]
    with tempfile.TemporaryDirectory() as tmp:
        manifest, archive = qualified(intent, Path(tmp), repo, history)
        distribute(intent, archive, repo)
        original, current, peer, anchor, installed = detached_owner(
            api, repo, intent, snapshot, binding, manifest, base, head, history)
        inputs = launch_inputs(intent, current, binding, installed, repo)
    window = HostWindow(api, repo, head, intent, current, anchor["updater"], private)
    listen = intent["listen"]
    if action == "switch-engine":
        traffic.prepare_switch(api, current, listen)
    before = window.begin(original, intent["fence"])
    prior = check_previous(intent, prev, before, anchor, repo, base, history)
    result = dict(head=head, machine=current["machine"], boot=current["bootID"], action=action,
                  detachment=anchor["head"], fence=intent["fence"], receipts=window.receipts)
    admitted = action == "withdraw-host"
    if action == "verify-host":
        state = traffic.edge_state(api, current["node"], current["group"])
        admitted = state["draining"] is False
    if admitted:
        if action == "verify-host":
            # An admission proof alone says nothing about the retained cluster.
            window.inspect(original, anchor, before)
        return dict(result, **admitted_host(window, policy, snapshot, peer, anchor, binding["pair"], before))
    activating = action in ("start-worker", "switch-engine")
    coverage_until = window.until - (HANDOFF_RESERVE + 2 * TASK_MINIMUM if activating else 60)
    if action == "return-cluster":
        traffic.exclusion(api, current, listen)
        restored, _ = window.submit("return-cluster", extra=dict(fence=intent["fence"]))
        require(restored["result"]["state"] == "restore_requested" and
                restored["result"]["observed"] == before and restored["result"]["fence"] == intent["fence"],
                "return to cluster not observed")
        return dict(result, task=restored["task"])
    if action == "switch-engine":
        leases = previous_leases(prior)
        require_expired(leases, time.time())
        # A rollback may also start while maintain is queued. Reserve
        # both preparation tasks and re-read after staging in coverage.
        traffic.observe_dns(lambda: traffic.exclusion(api, current, listen),
                            until=coverage_until - 2 * TASK_MINIMUM)
        target = window.stage(inputs, before)
    else:
        target = selection(intent, before["live"]["current"]["configuration"])
        if action == "start-worker":
            target = anchor["inspection"]["result"]["staged"]
    ssh = anchor["inspection"]["result"]["ssh"]
    coverage = traffic.coverage(api, policy, snapshot, current, peer, listen, ssh, absent=True, detached=True,
                                until=coverage_until)
    require(coverage["address"] == anchor["coverage"]["address"], "alternate changed")
    if action == "restore-host" and before["state"] == "stopped_during_handoff":
        require(before["live"].get("vacant") is True, "unexpected live listener")
        # A failed launch cannot serve an activity socket. Manager.vacant
        # and the signed observation both verify the selected ports are free.
        status = window.resolve(before, "restore", dict(owner=before, coverage=coverage))
    else:
        isolated, status = window.inspect(original, anchor, before)
    if action == "restore-host":
        if status["state"] != "restored":
            report = withdrawn(status, isolated, anchor, coverage, int(time.time()))
            status = window.resolve(status, "restore", report)
        if status["live"]["current"]["engine"] == "off":
            return dict(result, selected=status, coverage=coverage, task=window.receipts[-1]["task"])
        target = status["live"]["current"]
    elif activating:
        traffic.exclusion(api, current, listen)
        report = withdrawn(status, isolated, anchor, coverage, int(time.time()),
                           leases=leases if action == "switch-engine" else anchor["exit"])
        require(window.until - time.time() > HANDOFF_RESERVE, "insufficient time for handoff and independent confirmation")
        status = window.activate(status, target, report)
        result["withdrawal"] = report
    check_target(status, target)
    selected, public = confirm_public(window, policy, status, coverage)
    task_id = confirmation_task(window, anchor, selected)
    traffic.exclusion(api, current, listen)
    if action == "verify-host":
        result["leases"] = observed_leases(prior, public)
    if action == "resume-host":
        parity = traffic.parity(api, binding["pair"], listen, drained=True)
        require(parity["alternate"] == coverage["address"] and
                gh(f"repos/{repo}/git/ref/heads/main")["object"]["sha"] == head,
                "alternate changed or superseded host admission")
        result["admission"] = traffic.resume(api, policy, current, listen, anchor["original"], selected, public["body"])
        result["parity"] = parity
    return dict(result, task=task_id, selected=selected, public=public, coverage=coverage)
