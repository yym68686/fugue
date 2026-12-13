"""Fence a Cell producer mode change without publishing a traffic artifact."""

import json
from pathlib import Path

from scripts import retire_edge_workloads as retirement
from scripts.bootstrap_cell_producer import authority_identity, digest, ensure_input, exact, selected
from scripts.observe_front_candidate import now, timestamp
from scripts.publish_agent_edge_shadow import SCOPE as AGENT_SCOPE

MODES = {"pause_cell": ("serving", "paused"), "resume_cell": ("paused", "serving")}
RETIREMENT = Path("deploy/environments/production/edge-workload-retire/config.json")


def validate(config):
    policy = config["policy"]
    cell = config["authority_cell_id"]
    operation = config["precondition"]["operation"]
    if policy.get("schema_version") != "fugue.platform.producer/v1" or policy.get("publication_role") not in ("cell-dns", "cell-routes"):
        raise ValueError("expected a Cell producer")
    if policy.get("authority_cell_id") != cell or policy.get("target_scope") != "authority-cell:" + cell:
        raise ValueError("producer authority differs")
    serving = policy.get("serving")
    if not serving or serving.get("single_publication", False) is not False or policy.get("mode") != MODES[operation][1]:
        raise ValueError("expected an explicit continuous producer mode change")
    if operation == "pause_cell":
        entries = config.get("retired_workloads")
        if not isinstance(entries, list) or not entries:
            raise ValueError("pause requires declared retired workloads")
        seen, uids = set(), set()
        for row in entries:
            if set(row) != {"kind", "name", "uid", "generation"} or row["kind"] not in ("Deployment", "DaemonSet"):
                raise ValueError("expected an exact workload identity")
            key = (row["kind"], row["name"])
            uid = row["uid"]
            if not isinstance(uid, str) or not retirement.NAME_RE.fullmatch(uid) or uid in uids:
                raise ValueError("invalid or duplicate workload UID")
            if key in seen or not retirement.NAME_RE.fullmatch(row["name"]):
                raise ValueError("invalid or duplicate retired workload")
            if type(row["generation"]) is not int or row["generation"] < 1:
                raise ValueError("expected a positive workload generation")
            seen.add(key)
            uids.add(uid)
    return config


def traffic_pin(state):
    ref = authority_identity(state)
    if ref is None:
        return None
    release = state["release"]
    if type(release["version"]) is not int or release["version"] < 1 or not release["verification_state"]:
        raise ValueError("missing traffic publication version or outcome")
    return dict(ref, version=release["version"], verification_state=release["verification_state"])


def check_agent(cell, api):
    pins, checked = {}, set()
    for channel in ("full", "shadow"):
        current = selected(api, AGENT_SCOPE, channel)
        pins[channel] = authority_identity(current)
        if pins[channel] is None:
            if channel == "full":
                raise ValueError("Agent authority unavailable")
            continue
        policy = current["artifact"]["content"]
        identity = (policy["topology_intent_artifact_id"], policy["topology_intent_digest"])
        if identity in checked:
            continue
        source = api("GET", "/v1/admin/artifacts/" + identity[0])["artifact"]
        if (source["id"], source["content_hash"]) != identity or source["artifact_kind"] != "platform_intent" or source["status"] != "validated":
            raise ValueError("Agent topology differs from the selected policy")
        content = source["content"]
        topology = content["edge_topology"]
        if source["scope_key"] == "authority-cell:" + cell or any(c["id"] == cell for c in topology["authority_cells"]):
            raise ValueError("Agent topology still references the Cell")
        if any(e.get("authority_cell_id") == cell for e in topology["edges"]):
            raise ValueError("Agent Edge still uses the Cell")
        if any(d.get("edge_group_id") == cell for d in content.get("dns_consumers", [])):
            raise ValueError("Agent DNS still uses the Cell")
        checked.add(identity)
    return pins


def idle_members(config, topology, kube):
    plan = retirement.validate(json.loads(RETIREMENT.read_text()))
    allowed = {(e["kind"], e["name"]) for e in plan["workloads"]}
    required = {(e["kind"], e["name"]): e for e in config["retired_workloads"]}
    if not required.keys() <= allowed:
        raise ValueError("workload lacks declared retirement")
    live = retirement.inventory(kube, plan)
    scope = config["policy"]["target_scope"]
    for pod in live.pods:
        scopes = retirement.publication_scopes(pod["spec"])
        if scope in scopes or "" in scopes:
            raise ValueError("live or unresolved scoped Pod remains")
    observed, nodes = [], []
    for kind in ("deployments", "daemonsets"):
        for obj in retirement.listed_resources(kube, plan["namespace"], kind):
            spec = obj["spec"]["template"]["spec"]
            scopes = retirement.publication_scopes(spec)
            if "" in scopes:
                raise ValueError("unresolved workload scope")
            if scope not in scopes:
                continue
            meta = obj["metadata"]
            key = (obj["kind"], meta["name"])
            pin = required.get(key)
            if not pin or (pin["uid"], pin["generation"]) != (meta["uid"], meta["generation"]):
                raise ValueError("scoped workload set or identity changed")
            node = spec.get("nodeName") or spec.get("nodeSelector", {}).get("kubernetes.io/hostname")
            if node not in live.ready:
                raise ValueError("retired member execution state unknown")
            proof = retirement.inspect_workload(obj, plan, live)
            if not proof["verified"] or proof["scopes"] != [scope]:
                raise ValueError("retirement unverified: " + ", ".join(proof["blockers"]))
            nodes.append(node)
            observed.append(dict(pin, resourceVersion=proof["resourceVersion"], node=node))
    membership = "dns_node_ids" if topology["publication_role"] == "cell-dns" else "edge_node_ids"
    other = "edge_node_ids" if membership == "dns_node_ids" else "dns_node_ids"
    if topology.get(other) or len(set(nodes)) != len(nodes):
        raise ValueError("unexpected or duplicate consumer membership")
    if len(observed) != len(required) or sorted(nodes) != sorted(topology[membership]):
        raise ValueError("retired resources do not cover every declared consumer")
    return sorted(observed, key=lambda row: row["uid"])


def evidence(config, api, kube):
    policy, pre = config["policy"], config["precondition"]
    scope = policy["target_scope"]
    full = selected(api, scope, "full", "release_set")
    gray = selected(api, scope, "gray", "release_set")
    if authority_identity(full) != pre["serving_full"]:
        raise ValueError("Cell full changed")
    pins = {"full": traffic_pin(full), "gray": traffic_pin(gray)}
    if digest(pins) != pre["verification_evidence_hash"]:
        raise ValueError("Cell publication evidence changed")
    a, r = full["artifact"], full["release"]
    if r.get("verification_state") != "verified" or r.get("verified_lkg_generation") != a["generation"]:
        raise ValueError("Cell full was not verified")
    if r.get("released_by_type") != "bootstrap" or r.get("released_by_id") != "platform-config-producer":
        raise ValueError("not a producer-owned publication")
    topology = a["content"]["consumer_topology"]
    if topology["authority_cell_id"] != config["authority_cell_id"] or topology["publication_role"] != policy["publication_role"]:
        raise ValueError("consumer authority changed")
    if pins["gray"]:
        g = gray["release"]
        if g["verification_state"] != "failed" and timestamp(g["released_at"]) >= timestamp(r["released_at"]):
            raise ValueError("unresolved Cell gray publication")
        if gray["artifact"]["content"]["consumer_topology"] != topology:
            raise ValueError("gray membership differs from full")
    if pre["operation"] == "pause_cell":
        if a["metadata"]["producer_policy_release_id"] != pre["previous_policy"]["release_id"]:
            raise ValueError("full does not belong to the declared predecessor")
        return {"traffic": pins, "agent": check_agent(config["authority_cell_id"], api),
                "retired": idle_members(config, topology, kube)}
    lkg = api("GET", "/v1/admin/artifacts/" + a["id"] + "/lkg").get("lkg") or {}
    if lkg.get("artifact_id") != a["id"] or lkg.get("content_hash") != a["content_hash"] or lkg.get("verified_by_release_id") != r["id"]:
        raise ValueError("resume requires the exact verified baseline")
    if timestamp(lkg["expires_at"]) <= now():
        raise ValueError("expired Cell LKG")
    if policy.get("dns_source"):
        source = selected(api, "platform-config-producer", "shadow")
        if authority_identity(source) != policy["dns_source"]["producer_policy"]:
            raise ValueError("DNS producer source changed")
    return {"traffic": pins}


def publish(config, api, save, *, kube=retirement.run_kubectl):
    pre, policy = config["precondition"], config["policy"]
    scope = "platform-config-producer:" + config["authority_cell_id"]
    ref = pre["previous_policy"]
    old = api("GET", "/v1/admin/artifacts/" + ref["artifact_id"])["artifact"]
    if (old["id"], old["content_hash"]) != (ref["artifact_id"], ref["content_hash"]) or old["status"] != "validated":
        raise ValueError("untrusted previous policy")
    if not exact(old, "policy_snapshot", scope, old["content"]):
        raise ValueError("previous policy content or scope differs")
    before, after = MODES[pre["operation"]]
    if old["content"]["mode"] != before or old["generation"] == policy["generation"]:
        raise ValueError("wrong predecessor mode or generation")
    if dict(old["content"], generation=policy["generation"], mode=after) != policy:
        raise ValueError("only generation and mode may change")
    current = selected(api, scope, "shadow")
    result = {"schema": "fugue.cell-producer-reconfiguration-result/v1", "declaration_digest": digest(config),
              "operation": pre["operation"], "public_transport_changed": False}
    if authority_identity(current) == ref:
        observed = evidence(config, api, kube)
        artifact = ensure_input(api, "policy_snapshot", scope, policy)
        result.update(artifact_id=artifact["id"], **observed)
        save(result.copy())
        if evidence(config, api, kube) != observed:
            raise ValueError("Cell dependencies changed before release")
        api("POST", "/v1/admin/artifacts/" + artifact["id"] + "/release",
            {"release_channel": "shadow", "producer_reconfiguration": pre,
             "idempotency_key": release_key(artifact, pre),
             "reason": "Cell producer " + pre["operation"] + " " + digest(config)})
    elif not exact(current.get("artifact", {}), "policy_snapshot", scope, policy):
        raise ValueError("Cell predecessor changed")
    else:
        # An earlier request may have committed before losing its response.
        # Recheck the exact transaction and live state without issuing a second release.
        observed = None

    current = selected(api, scope, "shadow")
    artifact = current.get("artifact", {})
    if not exact(artifact, "policy_snapshot", scope, policy) or current["release"].get("idempotency_key") != release_key(artifact, pre):
        raise ValueError("successor is not the exact current policy")
    if after == "paused":
        confirmed = evidence(config, api, kube)
        if observed is not None and confirmed != observed:
            raise ValueError("Cell dependencies changed after release")
        result.update(confirmed, serving_publication_changed=False)
    else:
        # A resumed producer may already have started its next cycle. Its
        # traffic progress is separate from confirmation of the policy CAS.
        traffic = {lane: traffic_pin(selected(api, policy["target_scope"], lane, "release_set"))
                   for lane in ("full", "gray")}
        result.update(traffic_after=traffic, serving_publication_changed=digest(traffic) != pre["verification_evidence_hash"])
    result.update(artifact_id=artifact["id"], authority=authority_identity(current), mode=after,
                  completed_at=now().isoformat(), serving_publication_authorized=after == "serving")
    save(result)
    return result


def release_key(artifact, pre):
    return "producer-reconfiguration/" + digest({"artifact_id": artifact["id"], "content_hash": artifact["content_hash"],
                                                   "precondition": pre})
