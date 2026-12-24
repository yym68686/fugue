"""Issue one manager operation over the registered, machine-bound updater."""
import base64
import json
import tempfile
import time
from datetime import datetime, timezone
from ipaddress import ip_address
from pathlib import Path

from scripts import edge_fleet_gateway as gateway
from scripts.edge_fleet import POLICY
from scripts.edge_fleet_host import DIGEST, transition
from scripts.edge_gateway_pair import canonical
from scripts.edge_host_enrollment import (HOSTS, PAIRING, completed, digest, distribute, gh, member,
                                          observed_task, published_receipt, qualified, read, readback,
                                          registration, require, sign, sign_bytes, submit)


def enrolled_manager(intent, initial):
    current = initial["files"]["bin/fugue-edge-host"]
    if "fence" not in intent:
        return current
    from scripts.edge_host_checkpoint import host_setting
    managers = json.loads(host_setting("FUGUE_EDGE_HOST_FENCE_MANAGERS", "{}"))
    return managers.get(intent["fence"], current)


def launch_inputs(intent, row, pair, installed, repo):
    require(pair["action"] == "bind-peer" and intent["gateway"] == digest(canonical(pair["pair"])) and
            pair["pair"]["sender"] == row["node"] and pair["pair"]["group"] == row["group"] and
            pair["members"]["sender"] == {k:intent[k] for k in ("nodeUID","machine","bootHash")},
            "launch requires the exact bound gateway and host")
    for field in ("listen", "core_ip"):
        raw = intent[field]
        ip = ip_address(raw)
        require(str(ip) == raw and "%" not in raw and not ip.is_unspecified and not ip.is_multicast and
                not ip.is_loopback and not ip.is_link_local, "unusable bootstrap address")
    require(intent["listen"] != intent["core_ip"] and intent["manager"] == enrolled_manager(intent, installed),
            "self bootstrap or different host manager")
    return {**{k:intent[k] for k in ("engine","generation","gateway","revision","manifest","archive","listen","core_ip")},
            **({"platform":intent["platform"]} if "platform" in intent else {}),
            "arch":installed["arch"], "repository":repo, "group":row["group"]}


def fields(intent, row, updater, head):
    return dict(action=intent["action"], boot=row["bootID"], head=head, machine=row["machine"],
                node=row["node"], role=intent["role"], schema="fugue.edge-host-operation/v1",
                manager=intent["manager"], updater=updater)


def confirm(task, expected):
    require(task["status"] == "completed", "host operation did not complete")
    raw = base64.b64decode(task["payload"]["statement"], validate=True)
    actual = json.loads(raw)
    require(actual == {**expected, "issued":actual["issued"], "expires":actual["expires"]} and
            canonical(actual) == raw, "prior operation differs from inspected release")
    result = readback(task, expected)
    receipt = {k:expected[k] for k in ("machine", "boot", "head", "action")}
    require(result == {**receipt, "statement":digest(raw), "result":result["result"]},
            "operation receipt is for a different statement")
    return {**result, "task":task["id"]}


def inspection(receipt, control):
    data = receipt["result"]
    status = data["observed"]
    live = status["live"]
    require(data.keys() == {"observed", "gateway", "configuration"} and
            all(DIGEST.fullmatch(v) for v in (data["configuration"], data["gateway"], status["digest"])) and
            all(live[k] == control[k] for k in ("machine", "boot", "role")) and
            status["state"] in ("unassigned", "committed", "restored"), "incomplete current receiver inspection")
    inputs = control["inputs"]
    require(live["current"]["generation"] < inputs["generation"] and
            (inputs["engine"] != "haproxy" or live["current"]["engine"] in ("worker","haproxy")),
            "stale generation or missing Worker predecessor")
    return data


def check_stage(receipt, intent, inspected, issued):
    result = receipt["result"]
    require(result.keys() == {"staged","configuration","predecessor","cold"} and
            result["staged"] == intent["manifest"] and result["configuration"] == inspected["configuration"] and
            result["predecessor"] == inspected["observed"]["digest"], "staged package or owner mismatch")
    check_cold(result["cold"], issued)


def check_cold(proof, issued):
    counts = ("active","hosts","certificates","service_targets","control_targets")
    require(proof.keys() == {"publication","expires",*counts} and DIGEST.fullmatch(proof["publication"]) and
            all(type(proof[k]) is int for k in counts) and proof["certificates"] >= proof["hosts"] > 0 and
            proof["service_targets"] >= proof["active"] >= proof["hosts"] and
            0 <= proof["control_targets"] <= proof["service_targets"], "incomplete cold check")
    # This receipt describes the read-only check at staging. Withdrawal
    # and activation later need live authorization and fresh probes.
    require(datetime.fromisoformat(proof["expires"].replace("Z","+00:00")).timestamp() >
            issued, "publication already expired at issue")


def timestamp(t):
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def ordered(value):
    # Go signs struct order for these messages. The outer updater envelope is sorted separately.
    return json.dumps(value, separators=(",", ":"), allow_nan=False).encode()


def signed_object(fields, private):
    raw = fields["schema"].encode() + b"\n" + ordered({**fields, "signature": ""})
    return {**fields, "signature": sign_bytes(raw, private)}


def release(control, target, predecessor, withdrawal, private):
    version = dict(schema="fugue.edge-host-release/v1", machine=control["machine"], boot=control["boot"],
                   role=control["role"], generation=target["generation"], engine=target["engine"],
                   revision=target["revision"], manifest=target["manifest"], configuration=target["configuration"],
                   predecessor=predecessor, withdrawal=withdrawal, issued=timestamp(control["issued"]),
                   expires=timestamp(control["expires"]))
    return signed_object(version, private)


def stage_command(control, inspected, private):
    target = {**control["inputs"], "configuration": inspected["configuration"]}
    version = release(control, target, inspected["observed"]["digest"], "", private)
    command = dict(action="stage", machine=control["machine"], role=control["role"], release=version)
    return base64.b64encode(canonical(command)).decode()


def exit_verdict(data, row, control, *, restoring=False):
    status = data["observed"]
    live = status["live"]
    require(all(live[k] == control[k] for k in ("machine","boot","role")) and
            DIGEST.fullmatch(status["digest"]) and type(data["at"]) is int and
            control["issued"] <= data["at"] <= control["expires"], "foreign exit inspection")
    if data["blocked"]:
        return data["blocked"]
    cfg = control["inputs"]
    require(all(data["staged"][k] == cfg[k] for k in ("engine","generation","manifest","revision")) and
            all(DIGEST.fullmatch(v) for v in (data["staged"]["configuration"], data["management"],
                                               data["agent"]["identity"], data["agent"]["killall"])),
            "unconfirmed exit inputs")
    idle_states = ("unassigned", "restored") if restoring else ("unassigned",)
    if (live["current"]["generation"] or live["current"]["engine"] != "off" or
            status["state"] not in idle_states or
            live.get("vacant") or live.get("invocation") or live.get("started")):
        return "host_assigned"
    runtime = data["runtime"]
    if (not row.get("workloads") or row["workloads"] != runtime["workloads"] or
            row["pods"] != runtime["pods"] or sum(row["components"].values()) != runtime["containers"]):
        return "runtime_changed"
    if not row.get("mounts") or row["mounts"] != runtime.get("mounts"):
        return "storage_changed"
    if row["roles"].get("dns"):
        return "dns_handoff"
    if "ssh_handoff" in row["dependencies"] and not data["ssh"]["copies"]:
        return "ssh_unobserved"
    activity = data["activity"]
    require(set(activity) == {"ssh", "quic", "requests", "tcp"} and
            all(type(n) is int and n >= 0 for n in activity.values()), "unknown activity")
    if data["flows"]["ssh"] or activity["ssh"]:
        return "ssh_connections"
    if data["ssh"]["routes"]:
        return "ssh_coverage"
    if activity["requests"]:
        return "requests_active"
    if activity["quic"]:
        return "quic_connections"
    if activity["tcp"] or data["flows"]["tcp"]:
        return "tcp_connections"
    return "withdrawal_required"


def operate(api, doc, prev, snapshot, repo, base, head, private):
    intent = transition(doc)
    require(intent["action"] in ("stage","inspect-inputs","inspect-exit"), "no activation from package preparation")
    row = member(intent, snapshot, head)
    binding = read(PAIRING)
    receiver = binding["pair"]["receiver"]
    assigned = gateway.assignment(read(POLICY),dict(node=receiver,nodeUID=binding["members"]["receiver"]["nodeUID"],
                                                    group=binding["pair"]["group"]))
    require(assigned and assigned["pair"]==intent["gateway"] and assigned.get("publicPeer")==intent["listen"],
            "private receiver does not observe this public address")
    updater = registration(api, row, intent["action"])
    control = fields(intent, row, updater, head)
    with tempfile.TemporaryDirectory() as tmp:
        m, archive = qualified(intent, Path(tmp), repo)
        control["inputs"] = launch_inputs(intent, row, binding, m, repo)
        if intent["action"] != "inspect-exit":
            distribute(intent, archive, repo)
    if intent["action"] == "stage":
        require(transition(prev) == {**intent, "action":"inspect-inputs"}, "missing input inspection")
        origin, prior = published_receipt(repo, base, HOSTS)
        expected = {**control, "head":origin, "action":"inspect-inputs"}
        require(confirm(observed_task(api, prior["task"]), expected) == prior, "inspection receipt changed")
        inspected = inspection(prior, expected)
    require(gh(f"repos/{repo}/git/ref/heads/main")["object"]["sha"] == head, "superseded host operation")
    now = int(time.time())
    control.update(issued=now, expires=now+900)
    if intent["action"] == "stage":
        control["command"] = stage_command(control, inspected, private)
    payload = sign(control, private)
    tasks = {"host":submit(api, payload, control)}
    require(tasks["host"]["payload"] == payload, "different host task")
    completed(api, tasks)
    receipt = confirm(tasks["host"], control)
    if intent["action"] == "inspect-inputs":
        inspection(receipt, control)
    elif intent["action"] == "inspect-exit":
        reason = exit_verdict(receipt["result"], row, control)
        receipt["assessment"] = dict(state="held", next=reason, at=receipt["result"]["at"],
                                     inventory=snapshot["revision"], task=receipt["task"])
        print(json.dumps(receipt["assessment"], sort_keys=True))
    else:
        check_stage(receipt, intent, inspected, control["issued"])
    print("Observed", intent["action"], "for", row["node"], intent["manifest"])
    return receipt
