"""Main-only maintenance of a verified, already detached Edge.

The inventory and signed checkpoint must name the same currently admitted
socket owner. Rebinding only issues a short independent enrollment permit.
A DNS change publishes one new producer and separately observes its full.
Neither path issues a host task, alters a Worker, or changes admission.
"""
import json
from pathlib import Path
import re
import tempfile
import time
from urllib.parse import urlsplit

from scripts import edge_host_checkpoint as cp, edge_host_enrollment as e, edge_host_traffic as traffic
from scripts.edge_fleet import POLICY
from scripts.edge_fleet_host import DIGEST, transition
from scripts.edge_gateway_pair import canonical
from scripts.edge_host_bindings import fingerprint, peer_rows
from scripts.edge_host_enrollment import digest, read, require
from scripts.edge_host_handoff import independent_boot
from scripts.edge_host_rebind import DOMAIN

COMMON = {"schema", "action", "generation", "machine", "fence", "observation"}
REBIND = {"before", "journal", "launch", "installer", "revision", "publication", "manifest", "archive"}


def validate(d, intent, observation):
    require(d["schema"] == "fugue.edge-host-admin/v1" and type(d["generation"]) is int and
            0 < d["generation"] < 2**53 and d["action"] in e.HOST_ADMIN and
            d["machine"] == intent["machine"] and d["fence"] == intent["fence"] and
            d["observation"] == observation and DIGEST.fullmatch(observation), "changed maintenance subject")
    if d["action"] == "rebind-host":
        require(set(d) == COMMON | REBIND and set(d["before"]) == {"manager", "issuer", "updater"} and
                d["before"]["manager"] == intent["manager"] and "edge" in d["launch"] and
                d["launch"].keys() <= {"edge", "dns"} and re.fullmatch("[a-f0-9]{40}", d["revision"]) and
                all(DIGEST.fullmatch(v) for v in (*d["before"].values(), *d["launch"].values(), d["journal"],
                                                  d["installer"], d["archive"], d["manifest"])),
                "incomplete independent trust enrollment")
        e.proof_identity(d)
    else:
        require(set(d) == COMMON | {"producer"} and
                set(d["producer"]) == {"release_id", "artifact_id", "fencing_token", "content_hash"},
                "expected pinned maintenance predecessor")


def current(repo, head):
    require(e.gh(f"repos/{repo}/git/ref/heads/main")["object"]["sha"] == head, "superseded maintenance")


def rebind(d, intent, api, installer, identity, repo, private, spki):
    require(d["installer"] == digest(installer.encode()), "different API installer")
    with tempfile.TemporaryDirectory() as tmp:
        manifest, _ = e.qualified(d, Path(tmp), repo)
    manager = manifest["files"]["bin/fugue-edge-host"]
    authorized = json.loads(cp.host_setting("FUGUE_EDGE_HOST_FENCE_MANAGERS", "{}"))
    require(manager == authorized.get(d["fence"]) and manager != d["before"]["manager"],
            "successor manager not enrolled for this exit")
    proof = read(e.ROOT/"records"/d["revision"]/"edge-host/publication.json")
    require("sha256:"+digest(canonical(proof)) == d["publication"], "publication changed after verification")
    current(repo, identity["head"])
    issued = int(time.time())
    record = dict(identity, schema="fugue.edge-host-rebind/v1", declaration=d, manager=manager,
                  issuer=digest(spki), authority=urlsplit(api.origin).hostname, address=intent["listen"],
                  core_ip=intent["core_ip"], issued=issued, expires=issued+900)
    return dict(action=d["action"], state="authorized", record=record, publication=proof,
                signature=e.sign_bytes(DOMAIN+canonical(record), private))


def stable(api, row, intent, identity, producer, hold):
    state = traffic.maintenance_status(api, row, intent["listen"])
    require(state["invocation"] == identity["invocation"] and state["producer"] == producer and
            state["hold"] == hold, "maintenance listener, producer or hold changed")
    if state["gray_pending"] or not state["verified"]:
        raise traffic.DNSObservationPending("waiting for verified producer publication")
    require(re.fullmatch("sha256:[a-f0-9]{64}", state["verification_evidence_hash"]),
            "missing serving evidence")
    return state


def publish(api, d, row, intent, identity, repo, private, receiver):
    exclude = d["action"] == "exclude-dns"
    hold, target = ("none", "maintenance") if exclude else ("maintenance", "none")
    before = traffic.observe_dns(lambda: stable(api, row, intent, identity, d["producer"], hold),
                                 delays=(0, 20, 40, 60, 90, 90, 90, 90))
    precondition = dict(operation="edge_offline", previous_policy=before["producer"], serving_full=before["full"],
                        verification_evidence_hash=before["verification_evidence_hash"])
    current(repo, identity["head"])
    now = int(time.time())
    fields = {k: identity[k] for k in ("head", "node", "updater", "boot", "invocation")}
    fields.update(schema="fugue.edge-dns-maintenance/v1", action="exclude" if exclude else "restore",
                  machine=d["machine"], receiver=receiver, address=intent["listen"], group=row["group"],
                  precondition=precondition, issued=now, expires=now+900)
    # One write only. Never guess the result or reissue after a transport error.
    result = api("POST", traffic.maintenance_path(row), e.sign(fields, private))
    require(result["head"] == fields["head"] and result["action"] == fields["action"] and
            result["producer"]["fencing_token"] == before["producer"]["fencing_token"]+1 and
            re.fullmatch("sha256:[a-f0-9]{64}", result["preview_digest"]), "different maintenance selection")
    print("Activated signed maintenance producer", result["producer"]["release_id"], flush=True)

    def serving():
        state = stable(api, row, intent, identity, result["producer"], target)
        require(state["full"]["fencing_token"] > before["full"]["fencing_token"],
                "serving publication did not advance")
        if exclude:
            traffic.exclusion(api, row, intent["listen"], drained=False)
        return state

    after = traffic.observe_dns(serving, delays=(15, 30, 45, 60, 60, 90, 90, 90, 90, 90, 90))
    return dict(command=digest(canonical(fields)), activation=result, serving=after)


def operate(api, d, snapshot, repo, head, private, spki, installer):
    intent = transition(read(e.HOSTS))
    binding = read(e.PAIRING)
    require(spki == cp.issuer() and snapshot["revision"] == head and
            snapshot["schema"] == "fugue.edge-host-inventory/v1", "unknown publisher or inventory")
    row, peer = peer_rows(snapshot, intent, binding)
    record = cp.historical(snapshot["checkpoint"], repo, intent["machine"], spki)
    summary = cp.last_observation(record, row)
    require(summary and record["detachment"] == intent["detachment"] and
            record["head"] == e.last_edit(head, e.HOSTS), "different host checkpoint")
    receipt = record["receipts"][record["head"]]["receipt"]
    anchor = record["receipts"][record["detachment"]]["receipt"]
    require(receipt.get("admission", {}).get("announcement") and
            fingerprint(snapshot["bindings"]) == anchor["bindings"] and snapshot["bindings"] and
            all(not item["attached"] for item in snapshot["bindings"].values()), "unconfirmed admission or ownership")
    item = e.registered_updater(api, row, "observe")
    labels = item["labels"]
    validate(d, intent, labels["fugue.io/host-observation"])
    registered = independent_boot(api, row, anchor["updater"], d["fence"], since=anchor["exit"]["observed"], max_age=900)
    owner = receipt["selected"]
    identity = dict(head=head, updater=item["id"], node=row["node"], boot=registered["bootID"],
                    invocation=summary["invocation"], confirmTask=labels["fugue.io/host-confirm-task"],
                    fenceTask=labels["fugue.io/host-fence-task"])
    require(registered["bootID"] == summary["bootID"] and item["id"] == anchor["updater"] and
            labels["fugue.io/host-fence"] == d["fence"] and owner["digest"] == d["observation"] and
            identity["fenceTask"] == anchor["task"] and owner["live"]["current"]["manifest"] == intent["manifest"],
            "different updater or admission receipt")
    active = traffic.maintenance_status(api, row, intent["listen"])
    require(active["invocation"] == identity["invocation"], "another listener owns the address")
    tasks = api("GET", f"/v1/node-update-tasks?node_updater_id={item['id']}&limit=100&details=false")["tasks"]
    require(tasks and all(t["node_updater_id"] == item["id"] and t["status"] in ("completed", "failed", "cancelled")
                          for t in tasks) and tasks[0]["status"] == "completed", "unsettled updater work")
    policy = read(POLICY)
    listen = intent["listen"]
    require(traffic.original_control(traffic.endpoint(api, row, listen, drained=False)) == anchor["original"],
            "different listener admission")
    if d["action"] == "rebind-host":
        return rebind(d, intent, api, installer, identity, repo, private, spki)

    def observe(absent):
        parity = traffic.parity(api, binding["pair"], listen, drained=False)
        require(parity["maintenance"] == absent, "different serving maintenance intent")
        ssh = anchor["inspection"]["result"]["ssh"]
        coverage = traffic.coverage(api, policy, snapshot, row, peer, listen, ssh,
                                    absent=absent, detached=True, drained=False, until=time.time()+200)
        require(coverage["address"] == parity["alternate"] == anchor["coverage"]["address"],
                "different surviving receiver")
        if not absent:
            require(all(plan["affected"] > 0 for plan in coverage["dns"]["plans"].values()),
                    "no eligible sender in the serving DNS plan")
        listener = traffic.probe(policy, row, listen, announce=True, owner=owner)
        require(listener["body"] == coverage["peer"]["body"], "different receiver response")
        return dict(coverage=coverage, listener=listener, parity=parity)

    before = observe(d["action"] == "restore-dns")
    publication = publish(api, d, row, intent, identity, repo, private, peer["node"])
    after = observe(d["action"] == "exclude-dns")
    return dict(head=head, action=d["action"], machine=d["machine"], state="verified", before=before,
                publication=publication, after=after)
