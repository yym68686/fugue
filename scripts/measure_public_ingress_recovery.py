"""Read-only, pinned-address recovery measurements for one independent site."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import hashlib
import http.client
import json
from pathlib import Path
import re
import ssl
import time

from scripts.renew_platform_wildcard import config


SAMPLE_INTERVAL = 1
SOCKET_TIMEOUT = 2
SCHEMA = "fugue.ingress-recovery-site/v1"


def probe(context, address, name, path, timeout):
    started = time.monotonic_ns()
    row = {"address": address, "host": name, "started_ns": started, "status": None, "fingerprint": None}
    connection = http.client.HTTPSConnection(name, timeout=timeout, context=context)
    # No proxy, resolver, redirect, certificate bypass, pre-existing socket,
    # business credentials, or caller-selected SNI distinct from Host.
    connect = connection._create_connection
    connection._create_connection = lambda endpoint, *args, **kwargs: connect((address, endpoint[1]), *args, **kwargs)
    try:
        connection.connect()
        row["fingerprint"] = hashlib.sha256(connection.sock.getpeercert(binary_form=True)).hexdigest()
        connection.request("GET", path, headers={"Connection": "close", "User-Agent": "fugue-ingress-rehearsal/1"})
        row["status"] = connection.getresponse().status
    except (OSError, http.client.HTTPException) as error:
        row["error"] = type(error).__name__
    finally:
        connection.close()
        row["finished_ns"] = time.monotonic_ns()
    return row


def targets(declared):
    hosts = [(declared["probe_host"], declared["probe_path"])]
    hosts += [(item["host"], item["path"]) for item in declared.get("additional_probes", ())]
    if len(declared["edge_addresses"]) < 2 or len(hosts) < 2:
        raise ValueError("rehearsal requires multiple ingress addresses and application probes")
    return [(address, name, path) for address in declared["edge_addresses"] for name, path in hosts]


class SiteMeasurement:
    """One site's monotonic clock: no subtraction of different hosts' clocks."""

    def __init__(self, pins, *, mode, successor=None):
        self.mode = mode
        self.pins = frozenset(pins)
        self.successor = successor
        self.baseline = False
        self.failure_start = None
        self.healthy_samples = 0
        self.last_healthy_start = None
        self.invalid = False

    def observe(self, rows):
        if not rows:
            raise ValueError("missing ingress samples")
        healthy = all(row["status"] == 200 and row["fingerprint"] in self.pins for row in rows)
        if not self.baseline:
            self.baseline = healthy and not (self.mode == "rotation" and
                                             any(row["fingerprint"] == self.successor for row in rows))
            self.healthy_samples += int(self.baseline)
            if self.baseline:
                self.last_healthy_start = min(row["started_ns"] for row in rows)
            else:
                self.invalid = True
            return None
        if not healthy:
            if self.failure_start is None:
                # Include the sampling gap and failed connection timeout,
                # not just the time after our prober reported an error.
                self.failure_start = self.last_healthy_start
            return None
        self.healthy_samples += 1
        if self.mode == "recovery" and self.failure_start is not None:
            return (max(row["finished_ns"] for row in rows) - self.failure_start + 999_999) // 1_000_000
        self.last_healthy_start = min(row["started_ns"] for row in rows)
        return None

    def finish(self, duration, next_fingerprint_seen, recovery_ms=None):
        if self.invalid:
            result = "invalid_baseline"
        elif self.mode == "rotation":
            if self.failure_start is not None:
                result = "interruption_observed"
            elif not next_fingerprint_seen:
                result = "successor_not_observed_on_all_paths"
            else:
                result = "no_interruption_observed"
        elif self.mode == "baseline":
            result = "interruption_observed" if self.failure_start is not None else "baseline_healthy"
        elif recovery_ms is None:
            result = "recovery_not_observed" if self.failure_start is not None else "fault_not_observed"
        else:
            result = "measured"
        return {"result": result, "samples_ok": self.healthy_samples, "duration_seconds": duration,
                "recovery_upper_bound_ms": recovery_ms,
                "within_10_seconds": None if recovery_ms is None else recovery_ms <= 10_000}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("declaration", type=Path)
    parser.add_argument("--trial", required=True)
    parser.add_argument("--site", required=True)
    parser.add_argument("--mode", choices=["baseline", "rotation", "recovery"], required=True)
    parser.add_argument("--fingerprint", action="append", required=True)
    parser.add_argument("--successor")
    parser.add_argument("--seconds", type=int, default=45)
    args = parser.parse_args()
    if (not all(re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", x) for x in (args.trial, args.site)) or
            not 5 <= args.seconds <= 120 or not 1 <= len(set(args.fingerprint)) == len(args.fingerprint) <= 4 or
            any(not re.fullmatch(r"[a-f0-9]{64}", x) for x in args.fingerprint) or
            (args.mode == "rotation" and (args.successor not in args.fingerprint or len(args.fingerprint) < 2)) or
            (args.mode != "rotation" and args.successor is not None)):
        parser.error("invalid trial, site, observation window or certificate pins")
    plan_hash = hashlib.sha256(args.declaration.read_bytes()).hexdigest()
    endpoints = targets(config(args.declaration))
    if hashlib.sha256(args.declaration.read_bytes()).hexdigest() != plan_hash:
        parser.error("probe declaration changed while reading")
    ctx = ssl.create_default_context()
    measurement = SiteMeasurement(args.fingerprint, mode=args.mode, successor=args.successor)
    started = time.monotonic()
    result, successor = None, False
    trial = {"trial": args.trial, "site": args.site, "mode": args.mode, "declaration_sha256": plan_hash,
             "fingerprints": sorted(args.fingerprint), "successor": args.successor}
    with ThreadPoolExecutor(max_workers=len(endpoints)) as pool:
        while time.monotonic() - started < args.seconds:
            round_start = time.monotonic()
            rows = list(pool.map(lambda item: probe(ctx, *item, SOCKET_TIMEOUT), endpoints))
            # Monotonic times are local to this station; UTC is only for
            # correlation. Rows describe actual handshakes and responses.
            print(json.dumps({**trial, "observed_at": datetime.now(timezone.utc).isoformat(), "samples": rows}), flush=True)
            result = measurement.observe(rows)
            successor = all(row["fingerprint"] == args.successor and row["status"] == 200 for row in rows)
            if measurement.invalid or result is not None:
                break
            time.sleep(max(0, SAMPLE_INTERVAL - (time.monotonic() - round_start)))
    summary = measurement.finish(round(time.monotonic() - started, 3), successor, result)
    print(json.dumps({**trial, "schema": SCHEMA, "authorizes_traffic": False, **summary}), flush=True)
    return 0 if summary["result"] in ("baseline_healthy", "measured", "no_interruption_observed") and summary["within_10_seconds"] is not False else 1


if __name__ == "__main__":
    raise SystemExit(main())
