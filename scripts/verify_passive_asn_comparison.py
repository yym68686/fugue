"""Validate one already-observed, read-only Passive ASN comparison snapshot."""

import argparse
import json
from pathlib import Path
import time

from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_observation_worker_enrollment import parse_passive_metrics


def verify_snapshot(raw, now, *, owner):
    if owner != "api":
        raise ProvisionError("API must retain the Passive ASN checkpoint")
    rows = parse_passive_metrics(raw)

    def fresh(key, age):
        value = rows.get(key, 0)
        if value <= 0 or not -5 <= now - value <= age:
            raise ProvisionError("Passive ASN comparison metrics are missing or stale")
        return value

    def backend(role, state):
        return rows.get(f'backends{{role="{role}",state="{state}"}}', -1)

    if rows.get('status{status="complete"}') != 1 or rows.get('classification{status="matched"}') != 1:
        raise ProvisionError("Passive ASN has not completed a meaningful comparison")
    front, dns = backend("front", "expected"), backend("dns", "expected")
    wire, asn = backend("dns", "wire_verified"), backend("dns", "asn_verified")
    if (front < 1 or dns < 1 or backend("front", "read") != front or backend("dns", "read") != dns
            or not 0 <= asn <= wire <= dns):
        raise ProvisionError("Passive ASN did not read all expected DNS and Front backends")
    complete_at = fresh("last_complete_timestamp_seconds", 65)
    reference_at = fresh("reference_timestamp_seconds", 6 * 60 + 24)
    checked_at = fresh("credential_checked_timestamp_seconds", 65)
    if (not reference_at <= checked_at <= complete_at <= checked_at + 25
            or rows.get("credential_usable") != 1 or len(rows) != 12):
        raise ProvisionError("Passive ASN comparison snapshot is not internally consistent")
    return {"owner": owner, "completedAt": complete_at, "referenceAt": reference_at,
            "frontReads": front, "dnsReads": dns, "dnsWireVerified": wire, "dnsASNVerified": asn,
            "classification": "matched", "dnsDecisionParity": "not_checked",
            "continuousCredentialRenewal": "not_checked"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("metrics", type=Path)
    parser.add_argument("--observed-owner", required=True, help="owner independently read from the same production check")
    args = parser.parse_args()
    try:
        with args.metrics.open("rb") as snapshot:
            raw = snapshot.read(16_385).decode("ascii")
        print(json.dumps(verify_snapshot(raw, int(time.time()), owner=args.observed_owner), sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"Passive ASN comparison refused: {err}\n")
    except (OSError, UnicodeError):
        parser.exit(1, "Passive ASN comparison snapshot is unreadable\n")


if __name__ == "__main__":
    main()
