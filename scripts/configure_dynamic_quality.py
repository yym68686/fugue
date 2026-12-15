"""Publish a fenced dynamic-domain quality policy through the configuration lane."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import copy
import json
import os
from pathlib import Path
import re
import time
import urllib.parse

from scripts import dns_availability_recovery
from scripts.bootstrap_cell_producer import authority_identity, digest, ensure_input, exact, selected
from scripts.observe_front_candidate import now, timestamp
from scripts.publish_agent_edge_shadow import API, ArtifactHTTPError, ArtifactTransportError, canonical
from scripts.reconfigure_cell_producer import DIGEST, IDENTITY, validate_ref
from scripts.reconfigure_physical_dns import POLICY_FIELDS, SCOPE, BaselineChanged, BaselinePending, baseline, bounded_json, resolve_baseline, network_policy_fields, validate_runtime_summary
from scripts.configure_business_exploration import BusinessBaselineChanged, check_business_delta, check_business_retirement, resolve_business_anchors, validate_business_preview, validate_business_retirement, validate_business_retirement_preview, validate_business_routes


class QualityPreviewChanged(ValueError):
    pass


class ConfigurationAPI(API):
    """Retry one read, never an ambiguous create, validation or release write."""
    def _open(self, request):
        target = urllib.parse.urlsplit(request.full_url)
        # Complete live captures include cold history admission and a bounded
        # all-domain DNS batch. Production takes >120s; changing only export
        # size cannot shorten that computation. Ordinary API bounds stay put.
        if request.get_method() == "GET" and request.data is None and target.path == "/v1/admin/platform-config/routes/project" and urllib.parse.parse_qs(target.query).get("view") == ["runtime_summary"]:
            return self.opener.open(request, timeout=240)
        return super()._open(request)

    def __call__(self, method, path, body=None):
        for attempt in range(2):
            try:
                return super().__call__(method, path, body)
            except (ArtifactTransportError, ArtifactHTTPError) as error:
                if method != "GET" or body is not None or attempt or isinstance(error, ArtifactHTTPError) and error.status not in (502, 503, 504):
                    raise
                time.sleep(2)


def validate(config):
    fields = {"schema", "generation", "origin", "producer_generation", "precondition", "projection_policy", "baseline_mode"}
    if not isinstance(config, dict) or not fields.issubset(config) or set(config) - fields - {"business_anchor_mode", "business_retirement", "api_connect_address"} or not bounded_json(config) or config["schema"] != "fugue.dynamic-quality-reconfiguration/v1" or type(config["generation"]) is not int or config["generation"] < 1 or config["baseline_mode"] not in ["declared", "latest_verified_same_policy", dns_availability_recovery.FOLLOW_SAME_ARTIFACT]:
        raise ValueError("complete explicit dynamic quality declaration required")
    origin = urllib.parse.urlsplit(config["origin"])
    if origin.scheme != "https" or config["origin"] != "https://" + str(origin.hostname) or not re.fullmatch(r"[a-z0-9][a-z0-9.-]+[a-z0-9]", str(origin.hostname)):
        raise ValueError("canonical HTTPS API origin required")
    if "api_connect_address" in config:
        from scripts.stage_dns_authority_transition import public_api_connect_address
        public_api_connect_address(config["api_connect_address"])
    precondition = config["precondition"]
    if set(precondition) != {"operation", "previous_policy", "serving_full", "verification_evidence_hash"} or precondition["operation"] not in ["dynamic_quality", "business_exploration", "dns_availability", "dns_availability_recovery"] or not DIGEST.fullmatch(precondition["verification_evidence_hash"]):
        raise ValueError("fenced dynamic quality precondition required")
    if config.get("business_anchor_mode", "declared") not in ["declared", "latest_verified_same_baseline"] or "business_anchor_mode" in config and precondition["operation"] != "business_exploration" or config.get("business_anchor_mode") == "latest_verified_same_baseline" and config["baseline_mode"] != "latest_verified_same_policy":
        raise ValueError("business anchor resolution requires explicit same-policy baseline mode")
    if precondition["operation"] == "dns_availability_recovery" and config["baseline_mode"] not in ["declared", dns_availability_recovery.FOLLOW_SAME_ARTIFACT]:
        raise ValueError("availability recovery requires exact declared publication fences")
    if config["baseline_mode"] == dns_availability_recovery.FOLLOW_SAME_ARTIFACT and precondition["operation"] != "dns_availability_recovery":
        raise ValueError("same-artifact recovery requires the explicit recovery operation")
    for field in ["previous_policy", "serving_full"]:
        validate_ref(precondition[field])
    policy = config["projection_policy"]
    if policy.get("schema_version") != "fugue.platform.config/v1" or policy.get("scope") != "global" or policy.get("publication_role") or not IDENTITY.fullmatch(policy.get("generation", "")) or not IDENTITY.fullmatch(config["producer_generation"]):
        raise ValueError("explicit global producer and policy identity required")
    query = policy.get("dns_query_policy", {})
    dynamic = query.get("dynamic_quality", {})
    required_dynamic = {"mode", "policy", "refresh_queries_per_cycle", "refresh_concurrency"}
    if query.get("ranking_mode") != "active" or not query.get("ordered_projection") or not isinstance(dynamic, dict) or not required_dynamic.issubset(dynamic) or set(dynamic) - required_dynamic - {"fleet_default", "fleet_default_hosts", "comparison"} or dynamic["mode"] != "all_dynamic":
        raise ValueError("generic dynamic coverage and safe baseline required")
    if dynamic.get("fleet_default", "shadow") not in ("shadow", "active"):
        raise ValueError("invalid fleet default mode")
    if "fleet_default_hosts" in dynamic:
        hosts = dynamic["fleet_default_hosts"]
        if not isinstance(hosts, list) or not 1 <= len(hosts) <= 64 or any(not isinstance(host, str) or not re.fullmatch(r"[a-z0-9](?:[a-z0-9.-]{0,251}[a-z0-9])?", host) for host in hosts) or len(set(hosts)) != len(hosts):
            raise ValueError("invalid fleet default host scope")
    if type(dynamic["refresh_queries_per_cycle"]) is not int or not 1 <= dynamic["refresh_queries_per_cycle"] <= 128 or type(dynamic["refresh_concurrency"]) is not int or not 1 <= dynamic["refresh_concurrency"] <= min(8, dynamic["refresh_queries_per_cycle"]):
        raise ValueError("bounded capture concurrency required")
    network = dynamic["policy"]
    if set(network) != network_policy_fields(network) or network.get("version") not in ["physical-network-delivery-v4", "physical-network-failure-aware-v5", "physical-network-comparable-delivery-v6", "physical-network-paired-continuity-v7", "physical-network-last-valid-v8"] or any(network[key] is None for key in POLICY_FIELDS):
        raise ValueError("complete explicit delivery policy required")
    if "comparison" in dynamic and (dynamic["comparison"] != "paired-latency-v1" or network["version"] != "physical-network-last-valid-v8" or network["required_buckets"] != 3 or network["minimum_records"] < 3):
        raise ValueError("paired latency requires three windows of last-valid service evidence")
    validate_availability_routes(query.get("availability_routes", []))
    if precondition["operation"] == "business_exploration":
        validate_business_routes(query.get("physical_routes", []))
    validate_business_retirement(config)
    return config


def validate_availability_routes(values):
    if not isinstance(values, list) or len(values) > 256:
        raise ValueError("bounded availability routes required")
    result = {}
    for route in values:
        if set(route) != {"hostname", "policy"} or not isinstance(route["hostname"], str) or not 1 <= len(route["hostname"]) <= 253 or route["hostname"] in result:
            raise ValueError("explicit unique availability hostname required")
        policy = route["policy"]
        fields = {"version", "ordered_edge_ids", "recovery_successes", "recovery_min_seconds"}
        redundant = policy.get("version") == "dns-availability-redundant-v2"
        if redundant:
            fields.add("max_answers")
        if set(policy) != fields or policy["version"] not in ["dns-availability-v1", "dns-availability-redundant-v2"]:
            raise ValueError("complete versioned availability policy required")
        ids = policy["ordered_edge_ids"]
        if not isinstance(ids, list) or not 1 <= len(ids) <= 256 or any(not isinstance(value,str) or not re.fullmatch(r"[^\s\x00]{1,128}", value) for value in ids) or len(set(ids)) != len(ids):
            raise ValueError("explicit availability membership required")
        if type(policy["recovery_successes"]) is not int or not 2 <= policy["recovery_successes"] <= 5 or type(policy["recovery_min_seconds"]) is not int or not 10 <= policy["recovery_min_seconds"] <= 300:
            raise ValueError("bounded independent recovery observations required")
        if redundant and (type(policy["max_answers"]) is not int or not 2 <= policy["max_answers"] <= min(8, len(ids))):
            raise ValueError("redundant availability requires bounded distinct edges")
        result[route["hostname"]] = route
    return result


def check_availability_delta(previous, successor):
    old, new = copy.deepcopy(previous), copy.deepcopy(successor)
    if old.pop("generation", None) == new.pop("generation", None):
        raise ValueError("availability generation must advance")
    before = old.get("dns_query_policy", {}).pop("availability_routes", [])
    after = new.get("dns_query_policy", {}).pop("availability_routes", [])
    left, right = validate_availability_routes(before), validate_availability_routes(after)
    changed = [host for host in left.keys() | right.keys() if left.get(host) != right.get(host)]
    if old != new or len(changed) != 1:
        raise ValueError("availability may change one hostname and no unrelated constraints")
    return changed[0]


def validate_availability_preview(preview, policy, hostname):
    routes = [r for r in policy["dns_query_policy"].get("availability_routes", []) if r["hostname"] == hostname]
    facts = [f for f in preview.get("runtime_snapshot", {}).get("dns_selections", []) if f.get("hostname") == hostname]
    rules = [r for r in preview.get("policy", {}).get("dns_answer_rules", []) if r.get("hostname") == hostname]
    if not facts or not rules:
        raise ValueError("availability lacks owned dynamic query preview")
    if routes:
        allowed = set(routes[0]["policy"]["ordered_edge_ids"])
        for fact in facts:
            candidates = {c["edge_id"] for c in fact.get("candidates", [])}
            if not allowed & candidates:
                raise ValueError("availability preview has no authorized candidate")
    return {"hostname": hostname, "availability_enabled": bool(routes), "queries": len(facts), "runtime_verified": False}


def check_delta(previous, successor):
    old, new = copy.deepcopy(previous), copy.deepcopy(successor)
    if old.get("generation") == new.get("generation"):
        raise ValueError("policy generation must advance")
    old.pop("generation", None)
    new.pop("generation", None)
    if bootstrap_only_delta(old, new):
        return
    before = old.get("dns_query_policy", {}).pop("dynamic_quality", None)
    after = new.get("dns_query_policy", {}).pop("dynamic_quality", None)
    if after is not None and not new.get("dns_query_policy", {}).get("physical_routes"):
        routes = old.get("dns_query_policy", {}).get("physical_routes", [])
        for route in routes:
            if route.get("business_exploration") is not None:
                raise ValueError("universal adoption cannot discard explicit business exploration")
            prior = copy.deepcopy(route["policy"])
            prior["version"] = after["policy"]["version"]
            if prior != after["policy"]:
                raise ValueError("universal adoption cannot discard a distinct per-service quality constraint")
        old.get("dns_query_policy", {}).pop("physical_routes", None)
        new.get("dns_query_policy", {}).pop("physical_routes", None)
    if after is None or before == after or old != new:
        raise ValueError("only the generic quality policy may change")


def bootstrap_only_delta(old, new):
    """Permit a separate migration atom that only marks the same preserved order."""
    restored = copy.deepcopy(new)
    left = old.get("dns_query_policy", {})
    right = restored.get("dns_query_policy", {})
    if not left.get("dynamic_quality") or not right.get("dynamic_quality"):
        return False
    before = left.get("ordered_projection", {}).get("overrides", [])
    after = right.get("ordered_projection", {}).get("overrides", [])
    if len(before) != len(after):
        return False
    changed = False
    for prior, row in zip(before, after):
        if row.get("bootstrap_only") is True and "bootstrap_only" not in prior:
            changed = True
            del row["bootstrap_only"]
    return changed and old == restored


def fleet_default_only_delta(previous, successor):
    restored = copy.deepcopy(successor)
    before = previous.get("dns_query_policy", {}).get("dynamic_quality", {})
    after = restored.get("dns_query_policy", {}).get("dynamic_quality", {})
    if not before or not after:
        return False
    keys = ("fleet_default", "fleet_default_hosts")
    if all(before.get(key) == after.get(key) for key in keys):
        return False
    for key in keys:
        if key in before:
            after[key] = before[key]
        else:
            after.pop(key, None)
    restored["generation"] = previous["generation"]
    return restored == previous


def validate_preview(previous, current):
    if not previous.get("business_snapshot_revision") or not current.get("business_snapshot_revision") or not previous.get("intent") or not current.get("intent"):
        raise ValueError("quality preview changed frozen business or static intent")
    if previous["intent"] != current["intent"]:
        raise QualityPreviewChanged("quality preview changed frozen business or static intent")
    if any(issue not in previous.get("issues", []) for issue in current.get("issues", [])):
        raise ValueError("quality preview introduced a configuration issue")
    coverage = current.get("runtime_snapshot", {}).get("facts", {}).get("dynamic_quality_coverage", {})
    if coverage.get("mode") != "all_dynamic" or not coverage.get("hostnames") or type(coverage.get("query_count")) is not int or coverage["query_count"] < 1:
        raise ValueError("quality preview lacks complete coverage accounting")
    return coverage


def publish(config, api, save):
    for attempt in range(3):
        try:
            return publish_once(config, api, save)
        except BusinessBaselineChanged:
            if config.get("business_anchor_mode") != "latest_verified_same_baseline" or attempt == 2:
                raise
            time.sleep(10)
        except QualityPreviewChanged:
            if config.get("baseline_mode") != "latest_verified_same_policy" or attempt == 2:
                raise
            # A tenant deployment can advance during two long live captures.
            # Start over; never accept mixed intents or reuse a stale preview.
            time.sleep(10)
        except ArtifactHTTPError as error:
            if error.status != 409 or config.get("baseline_mode") != "latest_verified_same_policy" or attempt == 2:
                raise
            # Re-run every predecessor, source-delta, preview and LKG check.
            # Never turn a stale CAS into an unconditional publication.
            time.sleep(10)
    raise ValueError("business DNS baseline did not settle")


def publish_once(config, api, save):
    validate(config)
    declaration = digest(config)
    evidence = {"schema": "fugue.dynamic-quality-reconfiguration-result/v1", "declaration_digest": declaration,
                "producer_activated": False, "routing_acceptance_complete": False}
    def checkpoint(phase, **fields):
        evidence.update(phase=phase, **fields)
        save(copy.deepcopy(evidence))
    checkpoint("resolve_baseline")
    config = wait_verified_baseline(config, api)
    recovery = config["precondition"]["operation"] == "dns_availability_recovery"
    serving = dns_availability_recovery.baseline(config, api) if recovery else baseline(config, api)
    precondition = config["precondition"]
    checkpoint("read_predecessor", resolved_precondition=precondition)
    old = api("GET", "/v1/admin/artifacts/" + precondition["previous_policy"]["artifact_id"])["artifact"]
    previous = old["content"]
    if old.get("content_hash") != precondition["previous_policy"]["content_hash"] or not exact(old, "policy_snapshot", SCOPE, previous) or previous.get("target_scope") != "global" or previous.get("publication_role") or previous.get("mode") != "serving" or not previous.get("serving") or previous["serving"].get("single_publication", False):
        raise ValueError("exact continuous global predecessor required")
    source = api("GET", "/v1/admin/artifacts/" + previous["dns_policy_artifact_id"])["artifact"]
    if source.get("content_hash") != previous["dns_policy_digest"] or not exact(source, "policy_snapshot", "global", source["content"]):
        raise ValueError("pinned source integrity mismatch")
    business = precondition["operation"] == "business_exploration"
    availability = precondition["operation"] in ["dns_availability", "dns_availability_recovery"]
    paired_preview = False
    if recovery:
        changed_hostname = dns_availability_recovery.check_delta(source["content"], config["projection_policy"])
    elif availability:
        changed_hostname = check_availability_delta(source["content"], config["projection_policy"])
        paired_preview = True
    elif business:
        changed_hostname = check_business_delta(source["content"], config["projection_policy"])
        if "business_retirement" in config:
            check_business_retirement(source["content"], config, changed_hostname)
        config = resolve_business_anchors(config, api, serving, changed_hostname)
        validate(config)
        check_business_delta(source["content"], config["projection_policy"])
    else:
        check_delta(source["content"], config["projection_policy"])
        paired_preview = fleet_default_only_delta(source["content"], config["projection_policy"])
    current = selected(api, SCOPE, "shadow")
    if authority_identity(current) != precondition["previous_policy"] and current.get("artifact", {}).get("generation") != config["producer_generation"]:
        raise ValueError("producer changed")
    checkpoint("prepare_inputs")
    source = ensure_input(api, "policy_snapshot", "global", config["projection_policy"])
    successor = copy.deepcopy(previous)
    successor.update(generation=config["producer_generation"], dns_policy_artifact_id=source["id"], dns_policy_digest=source["content_hash"])
    if authority_identity(current) != precondition["previous_policy"] and not exact(current.get("artifact", {}), "policy_snapshot", SCOPE, successor):
        raise ValueError("successor differs")
    artifact = ensure_input(api, "policy_snapshot", SCOPE, successor)
    preview_path = "/v1/admin/platform-config/routes/project?producer_policy_artifact_id="
    prior_view = "configuration" if recovery else "runtime_summary"
    predecessor_preview_path = preview_path + old["id"] + "&view=" + prior_view
    successor_preview_path = preview_path + artifact["id"] + "&view=runtime_summary"
    if paired_preview:
        # Each capture freezes business intent at the beginning of a slow
        # runtime read. Start the two complete reads together, but still
        # reject different intent, new issues or an invalid baseline below.
        checkpoint("capture_preview_pair", artifact_id=artifact["id"], preview_capture_mode="paired_read_only")
        with ThreadPoolExecutor(max_workers=2) as pool:
            old_read = pool.submit(api, "GET", predecessor_preview_path)
            new_read = pool.submit(api, "GET", successor_preview_path)
            before = old_read.result()
            evidence["predecessor_runtime_summary"] = validate_runtime_summary(before)
            preview = new_read.result()
    else:
        checkpoint("capture_predecessor", artifact_id=artifact["id"])
        before = api("GET", predecessor_preview_path)
        if not recovery:
            evidence["predecessor_runtime_summary"] = validate_runtime_summary(before)
        checkpoint("capture_successor")
        preview = api("GET", successor_preview_path)
    evidence["successor_runtime_summary"] = validate_runtime_summary(preview)
    checkpoint("validate_preview", preview_comparison=dns_availability_recovery.preview_evidence(before, preview, preview))
    recovery_preview = None
    if recovery:
        after = api("GET", "/v1/admin/platform-config/routes/project?producer_policy_artifact_id=" + artifact["id"] + "&view=configuration")
        recovery_preview = dns_availability_recovery.preview_evidence(before, after, preview)
        checkpoint("validate_preview", preview_comparison=recovery_preview)
        coverage = dns_availability_recovery.validate_preview(before, after, preview, config["projection_policy"], changed_hostname)
    else:
        coverage = validate_preview(before, preview)
    if availability:
        coverage = validate_availability_preview(preview, config["projection_policy"], changed_hostname)
    elif business:
        coverage = validate_business_preview(preview, config["projection_policy"], changed_hostname)
        if "business_retirement" in config:
            coverage = validate_business_retirement_preview(before, preview, config, changed_hostname)
    checkpoint("revalidate_baseline")
    if config.get("business_anchor_mode") == "latest_verified_same_baseline":
        try:
            baseline(config, api)
        except BaselineChanged as error:
            raise BusinessBaselineChanged("business baseline advanced during preview") from error
    else:
        config = wait_verified_baseline(config, api)
    precondition = config["precondition"]
    evidence.update(resolved_precondition=precondition, coverage=coverage)
    if recovery_preview is not None:
        evidence['preview_comparison'] = recovery_preview
    if config.get("business_anchor_mode") == "latest_verified_same_baseline":
        evidence.update(resolved_policy_digest=digest(config["projection_policy"]), resolved_dns_anchors=next(route["business_exploration"]["initial_dns_publications"] for route in config["projection_policy"]["dns_query_policy"]["physical_routes"] if route["hostname"] == changed_hostname))
    checkpoint("activate_producer")
    key = "producer-reconfiguration/" + digest({"artifact_id": artifact["id"], "content_hash": artifact["content_hash"], "precondition": precondition})
    api("POST", "/v1/admin/artifacts/" + artifact["id"] + "/release", {"release_channel": "shadow", "producer_reconfiguration": precondition, "idempotency_key": key, "reason": "Declarative per-host availability policy with preserved explicit constraints" if availability else "Declarative universal dynamic quality policy with preserved explicit constraints"})
    checkpoint("confirm_producer")
    current = selected(api, SCOPE, "shadow")
    if not exact(current.get("artifact", {}), "policy_snapshot", SCOPE, successor):
        raise ValueError("producer activation not confirmed")
    checkpoint("producer_activated", producer_activated=True, authority=authority_identity(current), completed_at=now().isoformat())
    return evidence


def wait_verified_baseline(config, api):
    if config["precondition"]["operation"] == "dns_availability_recovery":
        config = dns_availability_recovery.resolve_baseline(config, api)
        dns_availability_recovery.baseline(config, api)
        return config
    # Allow both gray rollout and full verification to finish. Only the
    # same producer may advance, and every observation rechecks the fence.
    waits = 18 if config.get("baseline_mode") == "latest_verified_same_policy" else 0
    for attempt in range(waits + 1):
        try:
            resolved = resolve_baseline(config, api)
            full = baseline(resolved, api)
            gray = selected(api, "global", "gray", "release_set").get("release")
            if gray and gray.get("verification_state") != "failed" and timestamp(gray["released_at"]) > timestamp(full["release"]["released_at"]):
                raise BaselinePending("a newer gray publication is still in progress")
            return resolved
        except BaselinePending:
            if attempt == waits:
                raise
            time.sleep(30)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("declaration")
    parser.add_argument("--validate-only", action="store_true")
    parser.add_argument("--evidence")
    args = parser.parse_args()
    raw = Path(args.declaration).read_bytes()
    if len(raw) > 1 << 20:
        raise ValueError("declaration exceeds bound")
    config = validate(json.loads(raw))
    if args.validate_only:
        print(canonical({"valid": True, "declaration_digest": digest(config)}))
        return
    token = os.environ.pop("FUGUE_API_KEY", "")
    if not token or not args.evidence:
        raise ValueError("configuration credential and evidence path required")
    def save(value):
        Path(args.evidence).write_text(canonical(value) + "\n")
    print(canonical(publish(config, ConfigurationAPI(config["origin"], token, response_limit=128 << 20, timeout=120, connect_address=config.get("api_connect_address")), save)))


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        raise SystemExit("dynamic quality reconfiguration stopped: " + str(error)) from None
