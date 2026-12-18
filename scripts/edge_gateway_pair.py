"""Pair two existing Edge participants, without exposing a port or moving traffic."""
import base64
import ipaddress
import json
import re
import time

from scripts.edge_host_enrollment import (PAIRING, completed, digest, gh, invoke, observed_task, previous_receipt,
                                          readback, registration, require, sign, submit)

SIDES = ("sender", "receiver")


def canonical(v):
    return json.dumps(v, sort_keys=True, separators=(",", ":")).encode()


def private_address(text):
    ip = ipaddress.ip_address(text)
    return str(ip) == text and "%" not in text and any(ip in ipaddress.ip_network(cidr) for cidr in (
        "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "100.64.0.0/10", "fc00::/7"))


def pairing(d, prev, snapshot, head):
    require(set(d) == {"schema", "generation", "action", "pair", "members"} and
            type(d["generation"]) is int and d["generation"] == prev["generation"]+1 and
            d["schema"] == prev["schema"] == "fugue.edge-host-pairing/v1", "invalid pairing declaration")
    require(snapshot["revision"] == head and snapshot["schema"] == "fugue.edge-host-inventory/v1",
            "stale gateway inventory")
    pair = d["pair"]
    require(set(pair) == set("sender receiver sender_ip receiver_ip group port generation".split()) and
            set(d["members"]) == set(SIDES) and type(pair["generation"]) is int and
            type(pair["port"]) is int and 1024 <= pair["port"] <= 65535 and pair["sender"] != pair["receiver"]
            and pair["sender_ip"] != pair["receiver_ip"] and all(private_address(pair[s+"_ip"]) for s in SIDES),
            "invalid gateway coordinates")
    if d["action"] == "create-identity":
        require(pair["generation"] == d["generation"], "expected new pair generation")
    else:
        require(d["action"] == "bind-peer" and prev ==
                {**d, "action": "create-identity", "generation": d["generation"]-1},
                "peer binding requires this exact identity generation")
    rows = {}
    for side in SIDES:
        matches = [row for row in snapshot["nodes"] if row["node"] == pair[side]]
        require(len(matches) == 1, "expected one node per side")
        row = matches[0]
        expected = {"nodeUID":row["nodeUID"],"machine":row["machine"],"bootHash":digest(row["bootID"].encode())}
        require(expected == d["members"][side] and row["roles"]["edge"] and row["machine"] and row["bootID"]
                and row["nodeUID"] and row["group"] == pair["group"] and row["runtime"] == "cluster"
                and row["state"] in ("mixed","blocked","candidate"), "gateway membership changed")
        if side=="sender":
            require(not row["clusterRoles"] and set(row["dependencies"]) <= {"dns_handoff","ssh_handoff"},
                    "sender must be a dedicated host")
        rows[side]=row
    require(rows["sender"]["machine"] != rows["receiver"]["machine"], "duplicate machine")
    return rows


def fields(action, pair, row, updater, head):
    return dict(action=action,pair=pair,node=row["node"],machine=row["machine"],boot=row["bootID"],
                schema="fugue.edge-gateway-command/v1",head=head,updater=updater)


def confirm(side, task, command):
    payload = task["payload"]
    statement = base64.b64decode(payload["statement"],validate=True)
    signed = json.loads(statement)
    require(task["status"]=="completed" and signed ==
            {**command,"issued":signed["issued"],"expires":signed["expires"]} and canonical(signed)==statement,
            "gateway command mismatch")
    result = readback(task,command)
    expected = {k:command[k] for k in ("boot","machine","head")}
    expected.update(pair=digest(canonical(command["pair"])),role=side,statement=digest(statement))
    cert = base64.b64decode(result["certificate"],validate=True)
    require(0<len(cert)<=1024,"invalid gateway identity length")
    expected.update(certificate=result["certificate"],local=digest(cert))
    if side=="receiver":
        require(re.fullmatch("[a-f0-9]{64}",result["projection"]),"missing projection verifier")
        expected.update(projection=result["projection"])
    if command["action"]=="create-identity":
        expected.update(state="identity-ready")
    else:
        require(expected["local"] == command["local"] and re.fullmatch("[a-f0-9]{64}",result["configuration"]),
                "local identity or configuration mismatch")
        require(side=="sender" or expected["projection"]==command["projection"],"projection identity changed")
        expected.update(state="peer-bound",peer=digest(base64.b64decode(command["peer"])),
                        configuration=result["configuration"])
    require(expected==result,"unexpected gateway receipt")
    return {**result,"task":task["id"]}


def bind(commands, prior):
    for side, peer in (("sender","receiver"),("receiver","sender")):
        commands[side].update(local=prior[side]["local"],peer=prior[peer]["certificate"],
                              projection=prior["receiver"]["projection"])


def pair_hosts(api, d, prev, snapshot, repo, base, head, private):
    rows = pairing(d, prev, snapshot, head)
    commands = {}
    for side,row in rows.items():
        uid = registration(api,row,d["action"])
        commands[side] = fields(d["action"], d["pair"], row, uid, head)
    if d["action"]=="bind-peer":
        origin = invoke("git","log","-1","--format=%H",base,"--",str(PAIRING)).decode().strip()
        prior = previous_receipt(repo,origin)
        for side in SIDES:
            expected = {**commands[side],"head":origin,"action":"create-identity"}
            task = observed_task(api,prior[side]["task"])
            require(prior[side]==confirm(side,task,expected),"prior host identity changed")
        bind(commands,prior)
    tasks = {}
    for side,command in commands.items():
        require(gh(f"repos/{repo}/git/ref/heads/main")["object"]["sha"] == head, "superseded before pairing")
        now = int(time.time())
        command.update(issued=now,expires=now+900)
        payload = sign(command,private)
        tasks[side] = submit(api,payload,command)
        require(tasks[side]["payload"]==payload,"API returned a different pairing")
    completed(api,tasks)
    results = {side:confirm(side,tasks[side],commands[side]) for side in SIDES}
    print("Observed",d["action"],"on both peers for",results["sender"]["pair"])
    return results
