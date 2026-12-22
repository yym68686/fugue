"""Check the closed-loop fixture's final per-transaction byte observations."""
from collections import Counter
from datetime import datetime
import gzip
import hashlib
import json
from pathlib import Path
import re
import sys
import tarfile


def matches_terminal(fact, row):
    if not row or row["phase"] not in ("ok", "abort"):
        return False
    if row["response_forwarded"] != fact["bytes_out"]:
        return False
    if row["phase"] == "ok":
        return (fact["status_code"] == row["http_status"] == 200
                and row["request_forwarded"] == fact["bytes_in"])

    # A partial upload keeps its declared length in bytes_in. The filter
    # reports only bytes forwarded. A missing origin status becomes 502 in
    # finishStream, including when the request stopped before the headers.
    summary = json.loads(fact["summary_json"])
    if fact["bytes_in"] > 0 and "request_body_read_bytes" not in summary:
        return False
    actual = summary.get("request_body_read_bytes", 0)
    status = row.get("http_status") or 502
    return (0 <= actual <= fact["bytes_in"] and actual == row["request_forwarded"]
            and status == fact["status_code"])


def instance_receipts(directory):
    latest = {}

    def observe(item):
        key = item["transaction"]
        old = latest.get(key)
        if old and item["sequence"] == old["sequence"] and item != old:
            raise ValueError("same transaction and sequence have conflicting facts")
        if not old or item["sequence"] > old["sequence"]:
            latest[key] = item

    collected = directory / "input/collected"
    if collected.exists():
        with collected.open() as f:
            for line in f:
                for item in json.loads(line)["receipts"]:
                    observe(item)
    with tarfile.open(directory / "receipts.tar.gz", "r:gz") as archive:
        for entry in archive:
            if entry.isdir():
                continue
            if not entry.isfile() or not entry.name.endswith(".wal"):
                raise ValueError("unexpected or unresolved receipt file")
            for line in archive.extractfile(entry):
                checksum, data = line.rstrip(b"\n").split(b" ", 1)
                if hashlib.sha256(data).hexdigest().encode() != checksum:
                    raise ValueError("invalid journal checksum")
                for item in json.loads(data):
                    observe(item)
    return latest


def service_match(fact, summary, origin):
    # The Service path emits Worker request facts. Only direct instance
    # dispatches have transfer receipts. Use the receiver's application to
    # check each forwarded byte count and origin request ID independently.
    if not (fact["status_code"] == 200 and fact["origin_connected"] and
            summary.get("origin_wrote_request") and not fact.get("error_type") and
            origin == [fact["bytes_in"], fact["bytes_out"]]):
        return False
    if fact["method"] == "POST":
        return (origin == [1456108, 10] and summary.get("request_body_complete") and
                summary.get("request_body_read_bytes") == origin[0])
    return fact["method"] == "GET" and origin[0] == 0 and origin[1] > 0


def admission_timing(event):
    # Export fixed numeric fields only, never the transaction ID or log.
    result = {}
    for name in ("acquire_ms", "journal_ms", "recheck_ms"):
        value = event.get(name)
        if type(value) is int and value >= 0:
            result[name] = value
    if event.get("observed_at"):
        observed = datetime.fromisoformat(event["observed_at"].replace("Z", "+00:00"))
        result["observed_ms"] = int(observed.timestamp() * 1000)
    return result


def reconcile(directory, route="instance"):
    if route not in ("instance", "service"):
        raise ValueError("unknown capacity path")
    service = route == "service"
    latest = {} if service else instance_receipts(directory)
    origins = json.loads((directory / "input/origin.json").read_text()) if service else {}
    # No pool was used when the private handoff was withdrawn. Require
    # an explicit, zero-byte terminal. Missing counters are not zeroes.
    withdrawn = {key for key, row in latest.items()
                 if row["phase"] == "withdrawn" and row["sequence"] == 2
                 and row.get("request_forwarded") == row.get("response_forwarded") == 0
                 and row.get("http_status", 0) == 0}
    facts = set()
    dispatches = set()
    rejection_reasons = Counter()
    rejection_limits = Counter()
    journal_failures = set()
    admission = {}
    rejected = 0
    aborted = 0
    mismatched = 0
    with gzip.open(directory / "edge.gz", "rt") as stream:
        for line in stream:
            if not line.startswith("{"):
                continue
            obj = json.loads(line)
            if obj.get("event_type") == "edge_transfer_admission":
                key = obj["transaction"]
                if obj["outcome"] == "journal_failed":
                    journal_failures.add(key)
                admission[key] = admission_timing(obj)
                continue
            if obj.get("event_type") != "request_fact":
                continue
            if obj["status_code"] == 503 and obj.get("trace_id") not in latest:
                capacity = json.loads(obj.get("summary_json") or "{}").get("edge_capacity") or {}
                for field, counts in (("reason", rejection_reasons), ("limit", rejection_limits)):
                    label = capacity.get(field)
                    if not isinstance(label, str) or not re.fullmatch("[a-z_]{1,40}", label):
                        label = "unclassified"
                    counts[label] += 1
                rejected += 1
                continue
            identifier = obj["trace_id"]
            if identifier in facts:
                raise ValueError("duplicate terminal fact")
            facts.add(identifier)
            if service:
                summary = json.loads(obj["summary_json"])
                dispatch = summary["edge_request_id"]
                if not dispatch or dispatch in dispatches:
                    raise ValueError("invalid or repeated Service dispatch ID")
                dispatches.add(dispatch)
                if not service_match(obj, summary, origins.get(dispatch)):
                    mismatched += 1
                continue
            row = latest.get(identifier)
            if row and row["phase"] == "abort":
                aborted += 1
            if not matches_terminal(obj, row):
                mismatched += 1
    # A proxy can also return an unclaimed offer without triggering
    # the policy server's slow-admission log. Preserve this distinction.
    for key in withdrawn:
        row = latest[key]
        timing = admission.setdefault(key, {})
        if row.get("started") and row.get("updated"):
            start = datetime.fromisoformat(row["started"].replace("Z", "+00:00"))
            end = datetime.fromisoformat(row["updated"].replace("Z", "+00:00"))
            timing["start_ms"] = int(start.timestamp() * 1000)
            timing["elapsed_ms"] = int((end - start).total_seconds() * 1000)
    for key, timing in admission.items():
        timing["withdrawn"] = key in withdrawn
        timing["journal_failed"] = key in journal_failures
    result = json.loads((directory / "input/result").read_text())
    stats = (directory / "final").read_text().splitlines()
    # Even a fully accounted rejection fails the load objective. A failed
    # journal write may leave a pending row, which still needs reconciliation.
    rejected += len(withdrawn) + len(journal_failures)
    gap = result["n"] + result["post"] - len(facts) - rejected
    check = {"withdrawn": len(withdrawn), "journalFailures": len(journal_failures), "countGap": gap,
             "transactions": len(facts), "phases": Counter(u["phase"] for u in latest.values()),
             "rejected": rejected, "aborted": aborted, "mismatched": mismatched, "peakBytes": int(stats[-3])}
    running, code, killed = stats[-1].split()
    events = dict(line.split() for line in stats[:-3])
    if running not in ("true", "false") or killed not in ("true", "false"):
        raise ValueError("invalid container exit state")
    shutdown = {"running": running == "true", "exitCode": int(code), "oomKilled": killed == "true",
                "oomKills": int(events["oom_kill"])}
    failures = []
    if service:
        check["originResponses"] = len(origins)
        if mismatched or dispatches != set(origins) or int(stats[-2]) != 0 or journal_failures:
            failures.append("service_dispatch")
    elif mismatched or facts != set(latest) - withdrawn or journal_failures.intersection(latest):
        failures.append("receipts")
    if gap:
        failures.append("request_count")
    if rejected:
        failures.append("rejected")
    if aborted:
        failures.append("aborted")
    if shutdown["running"] or shutdown["exitCode"] or shutdown["oomKilled"] or shutdown["oomKills"]:
        failures.append("shutdown")
    print(json.dumps({"route": route, "accounting": check, "client": result, "shutdown": shutdown,
                      "admissionTimings": list(admission.values()),
                      "rejectionReasons": rejection_reasons, "rejectionLimits": rejection_limits,
                      "failures": failures}, sort_keys=True))
    if failures:
        raise ValueError("failed capacity checks " + ", ".join(failures))


if __name__ == "__main__":
    reconcile(Path(sys.argv[1]), sys.argv[2] if len(sys.argv) > 2 else "instance")
