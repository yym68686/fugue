"""External Edge handoff witnesses. Keep tenant routes and names off CI logs."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import ipaddress
import json
import os
from pathlib import Path
import re
import subprocess
import time

from scripts.edge_fleet import ANNOUNCEMENT
from scripts.edge_fleet_host import DIGEST
from scripts.edge_gateway_pair import canonical
from scripts.edge_host_enrollment import digest, require
from scripts.edge_node_participation import serving_excludes
from scripts.publish_agent_edge_shadow import ArtifactHTTPError

MAX_DNS_TTL = 3600


def moment(value):
    stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    require(stamp.tzinfo is not None, "ambiguous observation time")
    return stamp.timestamp()


def edge_state(api, node, group):
    state = api("GET", "/v1/admin/edge/nodes/" + node + "/desired-state")["desired_state"]
    require(state["edge_id"] == node and state["edge_group_id"] == group, "unexpected Edge identity")
    return state


def require_healthy(state, *, drained=False):
    require(-5 <= time.time() - moment(state["last_heartbeat_at"]) < 90 and
            state["route_ready"] and state["tls_ready"] and state["public_probe_status"] == "passing" and
            state["draining"] is drained and state["dns_eligible"] is not drained,
            "Edge route, TLS, admission or heartbeat unavailable")
    if drained:
        require(state["canary_state"] == "drained", "missing withdrawn intent")


def original_control(state):
    # /undrain restores exactly this state. Other weights require their own
    # explicit restoration policy before they can be changed.
    require(state["workload_mode"] == "dynamic" and state["canary_state"] == "canary" and
            state["canary_weight"] == 1 and state["draining"] is False, "unsupported predecessor admission")
    return {key: state[key] for key in ("edge_id", "edge_group_id", "workload_mode", "canary_state", "canary_weight")}


def endpoint(api, row, address, *, drained):
    node, group = row["node"], row["group"]
    desired = edge_state(api, node, group)
    require_healthy(desired, drained=drained)
    ip = ipaddress.ip_address(address)
    require(ip.is_global and not ip.is_multicast and ip.version == 4, "non-public verification target")
    return desired


def parity(api, pair, listen, *, drained):
    """Require the same loaded publication, not two nodes with similar route counts."""
    selected = []
    for side in ("sender", "receiver"):
        node = api("GET", "/v1/edge/nodes/" + pair[side])["node"]
        require(node["id"] == pair[side] and node["edge_group_id"] == pair["group"],
                "unexpected Edge registration")
        withdrawn = drained and side == "sender"
        require(node["draining"] is withdrawn and (withdrawn or node["healthy"]) and
                node["tls_status"] == "ready" and not node.get("caddy_last_error") and
                node["caddy_applied_version"] == node["route_bundle_version"] and
                -5 <= time.time()-moment(node["last_heartbeat_at"]) < 90, "unhealthy route receiver")
        selected.append(node)
    src, dst = selected
    require(src["public_ipv4"] == listen and listen != dst["public_ipv4"] and not src.get("public_ipv6") and
            src["route_bundle_version"] == dst["route_bundle_version"] and src["route_bundle_version"] and
            src["caddy_route_count"] == dst["caddy_route_count"] > 0, "different publication or unaccounted address")
    intent = src.get("observation", {}).get("dns_admission_intent", {})
    return dict(publication=digest(src["route_bundle_version"].encode()), routes=src["caddy_route_count"],
                alternate=dst["public_ipv4"], maintenance=maintenance_excludes(intent))


def listener_args(status):
    live = status["live"]
    cfg = live["current"]
    require(live["role"] == "edge" and cfg["engine"] in ("worker", "haproxy") and
            live["started"] > 0 and not live.get("vacant") and DIGEST.fullmatch(live["sockets"]) and
            re.fullmatch("[a-f0-9]{32}", live["invocation"]), "no selected host socket owner")
    instance = digest((live["machine"] + ":" + str(cfg["generation"])).encode())[:32]
    return ["host-" + instance, cfg["revision"], live["invocation"]]


def probe(policy, node, address, *, announce, owner=None):
    """Both requests are directed at one IP. The Go client also checks TLS, nonce and route expiry."""
    spec = policy["probe"]
    binary = str(Path(os.environ["FUGUE_FLEET_TOOLS"]) / "fugue-edge-fleet-probe")
    args = [binary, address, spec["host"], spec["path"], node["node"], node["group"]]
    records = []
    for proto in ("h2", "h3"):
        extra = listener_args(owner) if owner else []
        item = json.loads(subprocess.run([*args, proto, *extra], check=True, capture_output=True, timeout=20).stdout)
        require(item["status"] == 200 and item["node"] == node["node"] and item["group"] == node["group"] and
                item["protocol"] == proto and item["proof"] and DIGEST.fullmatch(item["body"]) and
                (not extra or DIGEST.fullmatch(item["listener"])), "unexpected public response")
        records.append(item)
    h2, h3 = records
    require(h2["body"] == h3["body"] and h2["proof"] == h3["proof"] and
            h2["altSvc"] in ("", ANNOUNCEMENT) and h3["altSvc"] == "" and
            (announce is None or bool(h2["altSvc"]) == announce),
            "transport or HTTP/3 discovery differs")
    return dict(at=int(time.time()), body=h2["body"], proof=h2["proof"], announcement=h2["altSvc"],
                digest=digest(canonical(records)))


def projection(routes):
    # The on-disk v1 projection predates the API acknowledgement. Missing optional
    # fields compare as null on both sides. Only compare the forwarding contract.
    keys = ("app_id", "tenant_id", "runtime_id", "runtime_type", "edge_group_id", "hostname",
            "public_port", "target_host", "target_port", "user", "status", "route_generation")
    rows = sorted(({k: r.get(k) for k in keys} for r in routes), key=lambda r: r["public_port"])
    ports = [r["public_port"] for r in rows]
    require(len(ports) == len(set(ports)) and all(type(n) is int and 0 < n < 65536 for n in ports),
            "ambiguous SSH projections")
    return digest(json.dumps(rows, sort_keys=True).encode())


def ssh_coverage(api, row, actual, *, withdrawn=False):
    """Use actual route projections, including legacy ports with no managed binding."""
    if not actual["routes"]:
        require(not actual["copies"] and not actual["digest"], "empty SSH projection has copies")
        return dict(count=0, digest=projection([])), set()
    fronts = row["sshFronts"]
    managed = [f for f in fronts if not f["hostNetwork"]]
    require(row["components"]["ssh"] == len(fronts) and managed and all(f["ready"] for f in fronts) and
            len({f["uid"] for f in fronts}) == len(fronts), "incomplete SSH receiver set")
    names, proofs = set(), []
    for item in managed:
        uid = item["uid"]
        require(re.fullmatch("[a-f0-9-]{36}", uid), "unexpected SSH instance")
        response = api("GET", "/v1/admin/ssh/front-acknowledgements/" + row["node"] + "/" + uid)
        ack = response["acknowledgement"]
        now = time.time()
        require(response["fresh"] is True and response["current_routes_match"] is True and
                ack["edge_id"] == row["node"] and ack["edge_group_id"] == row["group"] and
                ack["instance_uid"] == uid and ack["persisted"] is True and
                -5 <= now-moment(ack["observed_at"]) < 120 and now < moment(ack["expires_at"]) and
                len(ack["routes"]) == actual["routes"] and projection(ack["routes"]) == actual["digest"],
                "SSH consumer differs from host projection")
        if withdrawn:
            require(isinstance(ack["connections"], list) and all(c["count"] == 0 for c in ack["connections"]),
                    "active SSH connections on departing host")
        names.update(r["hostname"] for r in ack["routes"])
        proofs.append(dict(uid=uid, bundle=ack["bundle_version"], route_digest=ack["route_digest"], observed_at=ack["observed_at"]))
    require(names and all(names), "missing SSH authority")
    for item in fronts:
        if item["hostNetwork"]:
            loaded = item["loaded"]
            require(loaded["listeners"] == actual["routes"] and
                    all(r["bundle"] == loaded["bundle_version"] for r in proofs) and
                    (not withdrawn or loaded["active_conns"] == 0), "legacy SSH listeners differ")
    return dict(count=actual["routes"], digest=actual["digest"], receipts=proofs), names


def authority_sample(address, host, network):
    binary = Path(os.environ["FUGUE_FLEET_TOOLS"]) / "fugue-edge-fleet-probe"
    result = subprocess.run([str(binary), "verify-dns", address, host, network], capture_output=True, timeout=12)
    require(result.returncode == 0, "authoritative DNS response unavailable")
    answer = json.loads(result.stdout)
    require(answer["Address"] == address and answer["Host"] == host and answer["Network"] == network and
            answer["Answers"] and answer["MaxTTL"] > 0, "unbound authoritative observation")
    return answer


def authority_report(policy, servers, ssh_names, peer, addresses, *, absent=None):
    names = {item["host"] for item in policy["rollout"]["routes"]} | {policy["probe"]["host"]}
    require(servers and names and not names.intersection(ssh_names), "missing or ambiguous DNS scope")
    jobs = [(ip, host, network) for ip in sorted(servers) for host in sorted(names | ssh_names)
            for network in ("udp", "tcp")]
    with ThreadPoolExecutor(max_workers=4) as pool:
        replies = list(pool.map(lambda spec: authority_sample(*spec), jobs))
    latest_ttl = 0
    for reply in replies:
        answers = set(reply["Answers"])
        if reply["Host"] in ssh_names:
            require(answers == {peer}, "SSH is not exclusively on the verified alternate")
        else:
            require(answers <= addresses and absent not in answers, "unverified Edge selected")
            latest_ttl = max(latest_ttl, reply["MaxTTL"])
    return dict(digest=digest(canonical(replies)), samples=len(replies), ttl=latest_ttl, at=int(time.time()))


def check_plan(bundle, row, listen, alternate, ready, *, absent):
    """Every dynamic name needs enough other distinct receivers, including the paired peer where used."""
    plan = bundle["readiness_plan"]
    require(plan["records"] and plan["probes"] and bundle["query_views"], "empty DNS projection")
    names, affected = set(), set()
    pending = False
    for record in plan["records"]:
        name = record["hostname"]
        require(name and name not in names, "ambiguous DNS coverage")
        names.add(name)
        require(not record.get("require_dual_stack") and not record.get("min_distinct_cells") and
                not record.get("min_distinct_domains"), "additional DNS diversity proof required")
        eligible, healthy = set(), set()
        for target in record["targets"]:
            if target["edge_id"] == row["node"]:
                require(target["edge_group_id"] == row["group"] and
                        target["address"] in (listen, listen + ":443"), "ambiguous departing endpoint")
                affected.add(name)
            else:
                require(target["address"].split(":")[0] != listen, "shared public address")
                require(target["family"] == "A" and not target.get("require_single_publication"),
                        "unsupported target publication constraint")
                if target["probe_ids"]:
                    eligible.add(target["edge_id"])
                    if ready.issuperset(target["probe_ids"]):
                        healthy.add(target["edge_id"])
        # A selected authority can serve while probes for an individual
        # destination are still in flight. Never wait for a missing route.
        minimum = max(1, record["minimum_healthy_edges"])
        require(len(eligible) >= minimum, "insufficient residual route membership")
        if name in affected:
            require(alternate in eligible, "missing paired destination")
        if len(healthy) < minimum or (name in affected and alternate not in healthy):
            pending = True
    if absent:
        require(not affected and all(p["edge_id"] != row["node"] and p["address"].split(":")[0] != listen
                                     for p in plan["probes"]), "DNS is still probing the held endpoint")
    maximum = 0
    for view in bundle["query_views"]:
        for rr in view["records"]:
            candidates = [c for group in [rr, *rr.get("scoped_candidates", [])] for c in group.get("candidates", [])]
            if listen in rr.get("values", []) or any(c.get("edge_id") == row["node"] or c.get("ip") == listen
                                                     for c in candidates):
                require(not absent and rr["name"] in affected and 0 < rr["ttl"] <= MAX_DNS_TTL,
                        "unexpected DNS reference to public address")
                maximum = max(maximum, rr["ttl"])
    require(absent or (affected and maximum), "no active DNS baseline")
    if pending:
        raise DNSObservationPending("insufficient ready probes for residual or paired destinations")
    return dict(covered=len(names), affected=len(affected), ttl=maximum,
                names=digest(canonical(sorted(names))))


class DNSObservationPending(ValueError):
    """The selected publication has no complete fresh snapshot yet."""


def selected_authorities(api, expected, listen):
    servers, receipts = {}, {}
    unavailable = set()
    for dns in api("GET", "/v1/dns/nodes")["nodes"]:
        observation = dns.get("serving_observation") or {}
        key = dns.get("physical_node_id") or dns["id"]
        if not observation.get("backend_pod_uid"):
            require(not dns.get("healthy"), "unidentified healthy authority")
            if key in expected:
                require(observation.get("state") == "unknown" and
                        observation.get("source") == "selected_artifact_consumer",
                        "authority has no bound consumer")
                unavailable.add(key)
            continue
        require(key in expected, "unaccounted DNS authority")
        if observation.get("state") == "not_ready":
            unavailable.add(key)
            continue
        require(observation["state"] == "ready" and observation["source"] == "selected_artifact_consumer" and
                dns["healthy"] and dns["udp_listen"] and dns["tcp_listen"] and
                -5 <= time.time() - moment(observation["observed_at"]) < 120, "unready selected DNS backend")
        address = dns["public_ipv4"]
        require(servers.setdefault(key, address) == address and ipaddress.ip_address(address).is_global and
                address != listen, "unconfirmed external authority")
        artifact = observation["artifact_id"]
        require(re.fullmatch("[a-zA-Z0-9_-]{1,160}", artifact), "invalid DNS child ref")
        require(re.fullmatch("[a-z0-9][a-z0-9.-]*", key), "ambiguous DNS node")
        # Multiple zones on a physical listener must agree on the same assignment.
        observed = [dns["edge_group_id"], observation["backend_pod_uid"], artifact,
                    observation["release_set_id"], observation["artifact_release_id"]]
        require(receipts.setdefault(key, observed) == observed, "conflicting per-zone DNS receivers")
    missing = (expected - servers.keys()) | unavailable
    if missing:
        raise DNSObservationPending("incomplete current DNS backend inventory: " + ", ".join(sorted(missing)))
    require(len(set(servers.values())) == len(expected), "shared DNS authority address")
    return servers, receipts


def dns_snapshot(api, expected, row, listen, alternate, *, absent):
    servers, receipts = selected_authorities(api, expected, listen)
    artifacts, reports = {}, {}
    valid_until = float("inf")
    for key, (group, pod, artifact, release_set, release) in receipts.items():
        if artifact not in artifacts:
            child = api("GET", "/v1/admin/artifacts/" + artifact)["artifact"]
            require(child["id"] == artifact and child["status"] == "validated" and
                    child["artifact_kind"] == "dns_answer_bundle", "unverified DNS child")
            artifacts[artifact] = child["content"]
        facts = api("GET", "/v1/admin/platform-state/dns-runtime-facts/" + key)
        current = facts["snapshot"]
        assignment = current["assignment"]
        require(current["node_id"] == key and current["edge_group_id"] == group,
                "different DNS receiver identity")
        if (assignment["artifact_id"], assignment["release_set_id"], assignment["artifact_release_id"]) != (
                artifact, release_set, release):
            raise DNSObservationPending("selected DNS assignment changed during observation")
        require(facts["backend"]["pod_uid"] == pod, "selected DNS backend changed or expired")
        if not facts["ready"]:
            raise DNSObservationPending("selected DNS receiver not ready")
        valid_until = min(valid_until, moment(current["checkpoint_valid_until"]))
        reports[key] = check_plan(artifacts[artifact], row, listen, alternate,
                                  set(facts["ready_probe_ids"]), absent=absent)
    # A full can be promoted while reading the second server. Recheck both
    # selections before returning anything, including the first server's proof.
    if selected_authorities(api, expected, listen) != (servers, receipts) or valid_until <= time.time():
        raise DNSObservationPending("selected DNS assignment changed or expired")
    require(len({a["names"] for a in reports.values()}) == 1, "divergent DNS authorities")
    return dict(plans=reports, consumers=digest(canonical(receipts))), set(servers.values())


def observe_dns(read, *, until=None, delays=(0, 20, 40, 45, 45, 45)):
    """Retry whole DNS observations only. Never repeat an updater task or control write."""
    pending = None
    for delay in delays:
        if until is not None and time.time() + delay >= until:
            break
        if delay:
            time.sleep(delay)
            if until is not None and time.time() >= until:
                break
        try:
            result = read()
        except ArtifactHTTPError as err:
            if err.status != 503:
                raise
            pending = err
        except DNSObservationPending as err:
            pending = err
        else:
            require(until is None or time.time() < until, "DNS observation window expired")
            return result
        if not delay:
            print("Waiting for current DNS evidence", type(pending).__name__, flush=True)
    if pending is None:
        raise ValueError("DNS observation window expired")
    raise ValueError("incomplete current DNS coverage") from pending


def maintenance_excludes(intent):
    return intent.get("reason") == "maintenance" and serving_excludes(intent)


def exclusion(api, row, listen, *, drained=True):
    state = api("GET", "/v1/edge/nodes/" + row["node"])["node"]
    intent = state["observation"]["dns_admission_intent"]
    require(state["id"] == row["node"] and state["edge_group_id"] == row["group"] and
            state["public_ipv4"] == listen and state["draining"] is drained and not state.get("public_ipv6"),
            "maintenance exclusion identity or drain changed")
    # Rollback can put the last good artifact back under a new full fence.
    # Its previous verification cannot prove what is currently serving.
    if (intent.get("state") == "suspended" and intent.get("reason") == "maintenance" and
            intent.get("serving_evidence") == "not_evaluated"):
        raise DNSObservationPending("maintenance exclusion awaiting serving evidence")
    require(maintenance_excludes(intent), "verified maintenance exclusion required")
    return dict(reason=intent["reason"], confirmed=int(time.time()))


def maintenance_path(row):
    return "/v1/admin/edge/nodes/" + row["node"] + "/dns-maintenance"


def maintenance_status(api, row, listen):
    state = api("GET", maintenance_path(row))
    require(state["edge_id"] == row["node"] and state["group"] == row["group"] and
            state["address"] == listen and type(state["verified"]) is bool and
            type(state["gray_pending"]) is bool, "different maintenance endpoint")
    return state


def prepare_switch(api, row, listen):
    """Avoid opening the short host window during an undecided DNS rollout."""
    def ready():
        exclusion(api, row, listen)
        state = maintenance_status(api, row, listen)
        require(state["hold"] == "maintenance", "sender policy no longer held")
        if state["gray_pending"] or not state["verified"]:
            raise DNSObservationPending("waiting for gray promotion or rollback")

    # A failed gray and the rollback full each have their own watch
    # period. No task has been submitted and no proof carries forward.
    observe_dns(ready, delays=(0, 20, 40, 45, 45, 45, 45, 45, 45))


def dns_coverage(api, snapshot, row, listen, alternate, *, absent, drained=True, until=None):
    expected = {r["node"] for r in snapshot["nodes"] if r["roles"]["dns"]}
    require(expected, "no deployed DNS authority")

    def read():
        if absent:
            exclusion(api, row, listen, drained=drained)
        return dns_snapshot(api, expected, row, listen, alternate, absent=absent)

    return observe_dns(read, until=until)


def coverage(api, policy, snapshot, row, peer, listen, ssh, *, absent, detached=False, drained=True, until=None):
    """Bind the surviving SSH, DNS, TCP and QUIC paths to the alternate's live registration."""
    dns, servers = dns_coverage(api, snapshot, row, listen, peer["node"], absent=absent,
                                drained=drained, until=until)
    alternate = api("GET", "/v1/edge/nodes/" + peer["node"])["node"]
    address = alternate["public_ipv4"]
    require(alternate["id"] == peer["node"] and alternate["edge_group_id"] == peer["group"] and
            alternate["healthy"] and address != listen and not alternate.get("caddy_last_error") and
            alternate["caddy_applied_version"] == alternate["route_bundle_version"] and
            alternate["caddy_route_count"] > 0, "alternate has not loaded the active routes")
    endpoint(api, peer, address, drained=False)
    remote, names = ssh_coverage(api, peer, ssh)
    if not detached:
        local, original_names = ssh_coverage(api, row, ssh, withdrawn=absent)
        require(names == original_names and local["digest"] == remote["digest"], "different SSH selection")
    live = probe(policy, peer, address, announce=True)
    public = authority_report(policy, servers, names, address, servers | {address, listen},
                              absent=listen if absent else None)
    return dict(ssh=remote, dns=dns, peer=live, authority=public, address=address)


def dns_lifetime(report):
    ttl = max(report["authority"]["ttl"], *(p["ttl"] for p in report["dns"]["plans"].values()))
    require(0 < ttl <= MAX_DNS_TTL, "unaccounted DNS cache lifetime")
    return ttl


def announcement_expiry(sample):
    lease = re.fullmatch(r'h3=":443"; ma=([1-9][0-9]*)', ANNOUNCEMENT)
    require(lease and not sample["announcement"], "HTTP/3 discovery still in use or lifetime unknown")
    return sample["at"] + int(lease[1]) + 1


def withdraw(api, policy, row, address, original, *, owner=None):
    """One control write. A timeout after the write must be observed, never repeated."""
    before = endpoint(api, row, address, drained=False)
    require(original_control(before) == original, "Edge control changed since inspection")
    result = api("POST", "/v1/admin/edge/nodes/" + row["node"] + "/drain")
    require(result["desired_state"]["edge_id"] == row["node"] and
            result["desired_state"]["draining"], "unexpected drain receipt")
    endpoint(api, row, address, drained=True)
    # A response on each transport still needs to be successful. Only
    # discovery convergence is asynchronous, never replay the write.
    for delay in (5, 15, 30, 45, 60):
        time.sleep(delay)
        sample = probe(policy, row, address, announce=None, owner=owner)
        if not sample["announcement"]:
            return dict(stopped=sample, expires=announcement_expiry(sample))
    raise ValueError("discovery still announced after drain")


def resume(api, policy, row, address, original, owner, expected_body):
    """Restore only the captured canary. DNS stays excluded until its own publication."""
    current = endpoint(api, row, address, drained=True)
    restored = dict(current, draining=False, canary_state="canary", canary_weight=1)
    require(original_control(restored) == original, "different admission predecessor")
    exclusion(api, row, address)
    response = api("POST", "/v1/admin/edge/nodes/" + row["node"] + "/undrain")
    require(original_control(response["desired_state"]) == original, "different restored admission")
    # A timeout or rejected response is not authority to send a second
    # write. Wait only for the active process to consume the desired state.
    for delay in (5, 15, 30, 45, 60):
        time.sleep(delay)
        selected = endpoint(api, row, address, drained=False)
        require(original_control(selected) == original, "admission changed during verification")
        sample = probe(policy, row, address, announce=None, owner=owner)
        require(sample["body"] == expected_body, "different origin after admission")
        if sample["announcement"]:
            exclusion(api, row, address, drained=False)
            return sample
    raise ValueError("HTTP/3 discovery unavailable after admission")
