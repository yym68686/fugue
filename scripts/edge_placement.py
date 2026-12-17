"""Immutable placement requests, shared by CI selection and the fenced writer."""
import hashlib
import json
from pathlib import Path
import re

INTENT = Path("deploy/environments/production/edge-placement/intent.json")
DIGEST = re.compile(r"sha256:[0-9a-f]{64}")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def digest(value):
    return "sha256:" + hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def validate(intent):
    fields = {"schema", "generation", "dnsZone", "nodes"}
    mode = intent.get("mode")
    if intent.get("schema") == "fugue.edge-placement/v2":
        fields.add("mode")
        require(mode in ("apply", "verify", "resume", "retire"), "invalid placement mode")
        if mode == "resume":
            fields.add("previous")
            previous = intent["previous"]
            require(set(previous) == {"run", "attempt", "operation"} and
                    re.fullmatch("[1-9][0-9]*", previous["run"]) and type(previous["attempt"]) is int and
                    previous["attempt"] == 1 and DIGEST.fullmatch(previous["operation"]), "invalid placement predecessor")
    else:
        require(intent.get("schema") == "fugue.edge-placement/v1", "unknown placement schema")
    require(set(intent) == fields and type(intent["generation"]) is int and
            intent["generation"] > 0 and isinstance(intent["nodes"], list) and intent["nodes"],
            "invalid Edge placement intent")
    require(re.fullmatch(r"[a-z0-9][-a-z0-9.]{0,251}[a-z0-9]", intent["dnsZone"]), "invalid DNS zone")
    for target in intent["nodes"]:
        if "runtime" in target:
            require(re.fullmatch(r"[a-zA-Z0-9][-_.a-zA-Z0-9]{0,252}", target["runtime"]), "invalid runtime")
        optional = {"runtime"}
        if mode == "retire" or (mode is None and "retireIdleDriver" in target):
            require(target["fromLightweight"] and target["lightweight"] and
                    DIGEST.fullmatch(target["retireIdleDriver"]), "driver retirement requires converged lightweight Edge and an exact pin")
            optional.add("retireIdleDriver")
        elif mode in ("resume", "apply"):
            optional.add("expectedRevision")
            require(DIGEST.fullmatch(target["expectedRevision"]) and target["fromLightweight"] != target["lightweight"],
                    "a write requires a pinned predecessor and a real transition")
        elif mode == "verify":
            require(target["fromLightweight"] == target["lightweight"], "verification cannot request a transition")
        require(set(target) - optional == {"node", "nodeUID", "machine", "updater", "group", "dns", "app", "builds", "lightweight",
                                "fromLightweight"}
                and all(type(target[k]) is bool for k in ("dns", "app", "builds", "lightweight", "fromLightweight"))
                and all(re.fullmatch(r"[a-zA-Z0-9][-_.a-zA-Z0-9]{0,252}", target[k])
                        for k in ("node", "nodeUID", "machine", "updater", "group")), "invalid placement target")
    for key in ("node", "nodeUID", "machine", "updater"):
        require(len({t[key] for t in intent["nodes"]}) == len(intent["nodes"]), "duplicate " + key)


def plan(intent, previous):
    validate(intent)
    require(intent["schema"] == "fugue.edge-placement/v2", "legacy placement intent is read-only")
    require(intent["generation"] == previous.get("generation", 0) + 1, "stale placement generation")
    if intent["mode"] == "resume":
        require(previous.get("mode") in ("apply", "resume"), "no resumable operation")
        operation = previous["previous"]["operation"] if previous["mode"] == "resume" else digest(previous)
        original = {t["nodeUID"]: t for t in previous["nodes"]}
        require(intent["previous"]["operation"] == operation and intent["dnsZone"] == previous["dnsZone"] and
                all(original.get(t["nodeUID"]) == t for t in intent["nodes"]), "resume changed the original scope")
    else:
        operation = digest(intent)
    return {"generation": intent["generation"], "mode": intent["mode"], "operation": operation,
            "intentDigest": digest(intent), "targets": intent["nodes"]}


def recovery_rows(intent, previous, archive, revision):
    ref = intent["previous"]
    require(archive["schema"] == "fugue.edge-placement-result/v1" and archive["run"] == ref["run"] and
            archive["attempt"] == ref["attempt"] and archive["commit"] == revision and
            archive["intentDigest"] == digest(previous) and archive["operation"] == ref["operation"] and
            archive["generation"] == previous["generation"] and archive["mode"] == previous["mode"] and
            [row["target"] for row in archive["nodes"]] == previous["nodes"], "unbound recovery evidence")
    return {row["target"]["nodeUID"]: row for row in archive["nodes"]}


def recovery(intent, previous, base, read_archive):
    """Walk immutable first attempts. A later interrupted read cannot erase an earlier write."""
    from scripts.select_production_maintenance import git, read
    evidence = {t["nodeUID"]: {"untouched": True} for t in intent["nodes"]}
    while intent["mode"] == "resume":
        plan(intent, previous)
        revision = git("log", "-1", "--format=%H", base, "--", str(INTENT)).strip()
        archive = read_archive(intent["previous"], revision)
        rows = recovery_rows(intent, previous, archive, revision)
        for uid, item in evidence.items():
            row = rows[uid]
            if row["status"] == "not_started":
                require(row["write"] == "none" and row["lastConfirmed"] == "declared"
                        and not any(k in row for k in ("attemptedAt", "savedAt", "baseline", "policyRevision", "witness")),
                        "contradictory unstarted placement")
                continue
            item["untouched"] = False
            if row["write"] in ("confirmed", "observed"):
                saved = row["policyRevision"]
                require(DIGEST.fullmatch(saved) and item.setdefault("savedRevision", saved) == saved,
                        "inconsistent saved revisions")
            if row["write"] in ("confirmed", "unknown"):
                baseline = row["baseline"]
                require(row.get("attemptedAt") and DIGEST.fullmatch(baseline) and "baseline" not in item,
                        "ambiguous original placement write")
                item.update(baseline=baseline, run=archive["run"], attempt=archive["attempt"])
        if previous["mode"] == "apply":
            break
        intent, base = previous, revision + "^"
        previous = read(base, str(INTENT))
    return evidence
