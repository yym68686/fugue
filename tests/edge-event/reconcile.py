"""Check the closed-loop fixture's final per-transaction byte observations."""
from collections import Counter
import gzip
import hashlib
import json
from pathlib import Path
import sys
import tarfile


def reconcile(directory):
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
    facts = set()
    rejected = 0
    mismatched = 0
    with gzip.open(directory / "edge.gz", "rt") as stream:
        for line in stream:
            if not line.startswith("{"):
                continue
            obj = json.loads(line)
            if obj.get("event_type") != "request_fact":
                continue
            if obj["status_code"] == 503:
                rejected += 1
                continue
            identifier = obj["trace_id"]
            if identifier in facts:
                raise ValueError("duplicate terminal fact")
            facts.add(identifier)
            row = latest.get(identifier)
            if (not row or row["phase"] != "ok" or obj["status_code"] != 200 or row["http_status"] != 200
                    or row["request_forwarded"] != obj["bytes_in"] or row["response_forwarded"] != obj["bytes_out"]):
                mismatched += 1
    result = json.loads((directory / "input/result").read_text())
    stats = (directory / "final").read_text().splitlines()
    check = {"transactions": len(facts), "phases": Counter(u["phase"] for u in latest.values()),
             "rejected": rejected, "mismatched": mismatched, "peakBytes": int(stats[-3])}
    print(json.dumps({"accounting": check, "client": result}, sort_keys=True))
    if (mismatched or rejected or facts != set(latest) or len(facts) != result["n"] + result["post"]
            or stats[-1] != "false 0 false" or "oom_kill 0" not in stats):
        raise ValueError("unconfirmed transactions, rejected requests or unhealthy shutdown")


if __name__ == "__main__":
    reconcile(Path(sys.argv[1]))
