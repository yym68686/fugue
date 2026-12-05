"""Compare two independent, read-only route recovery schedule results."""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re


DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
IDENTITY = re.compile(r"[!-~]{1,128}")
TIME = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,9})?Z")
BINDING = {"release_id", "release_version", "release_fence", "policy_id",
           "policy_digest", "dns_policy_digest", "static_intent_digest"}
SCHEDULE = {"declarations", "due", "input_digest", "due_digest"}


def read_result(path):
    def unique(pairs):
        obj = dict(pairs)
        if len(obj) != len(pairs):
            raise ValueError("duplicate key in schedule result")
        return obj

    with path.open("rb") as handle:
        raw = handle.read(8193)
    if len(raw) > 8192:
        raise ValueError("schedule result exceeds its bound")
    return json.loads(raw, object_pairs_hook=unique)


def matches(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def valid_int(value, low, high):
    return type(value) is int and low <= value <= high


def validate(result):
    if not isinstance(result, dict) or result.keys() != {"binding", "at", "schedule"}:
        raise ValueError("invalid schedule result fields")
    binding = result["binding"]
    if (not isinstance(binding, dict) or binding.keys() != BINDING
            or not all(matches(IDENTITY, binding[name]) for name in ("release_id", "policy_id"))
            or not all(valid_int(binding[name], 1, (1 << 63) - 1) for name in ("release_version", "release_fence"))
            or not all(matches(DIGEST, binding[name]) for name in
                       ("policy_digest", "dns_policy_digest", "static_intent_digest"))):
        raise ValueError("invalid schedule release binding")
    at = result["at"]
    if not matches(TIME, at):
        raise ValueError("invalid schedule evaluation time")
    # Validate the calendar without rounding the nanosecond text used in the
    # comparison or depending on Python's fractional-second parser.
    seconds = datetime.fromisoformat(at[:19]).replace(tzinfo=timezone.utc)
    if seconds == datetime.min.replace(tzinfo=timezone.utc) and not at[19:-1].strip(".0"):
        raise ValueError("invalid schedule evaluation time")
    schedule = result["schedule"]
    if (not isinstance(schedule, dict) or schedule.keys() != SCHEDULE
            or not valid_int(schedule["declarations"], 0, 1 << 31)
            or not valid_int(schedule["due"], 0, schedule["declarations"])
            or not all(matches(DIGEST, schedule[name]) for name in ("input_digest", "due_digest"))):
        raise ValueError("invalid schedule summary")
    return binding, at, schedule


def compare(api, guardian):
    binding, at, schedule = validate(api)
    other_binding, other_at, other = validate(guardian)
    if binding != other_binding or at != other_at:
        raise ValueError("comparisons do not name the same release and evaluation time")
    if (schedule["declarations"], schedule["input_digest"]) != (other["declarations"], other["input_digest"]):
        raise ValueError("comparisons used different checkpoint inputs")
    if (schedule["due"], schedule["due_digest"]) != (other["due"], other["due_digest"]):
        raise ValueError("route recovery scheduling decisions do not match")
    if schedule["due"] == 0:
        raise ValueError("no due declarations; there was no actual scheduling decision to compare")
    return {"schema": "fugue.route-recovery-schedule-comparison/v1",
            "binding": binding, "at": at, "schedule": schedule}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("api", type=Path)
    parser.add_argument("guardian", type=Path)
    args = parser.parse_args()
    try:
        left, right = read_result(args.api), read_result(args.guardian)
    except (OSError, RecursionError, ValueError):
        parser.exit(1, "Route recovery comparison refused: cannot read the two bounded results\n")
    try:
        print(json.dumps(compare(left, right), sort_keys=True))
    except ValueError as exc:
        parser.exit(1, f"Route recovery comparison refused: {exc}\n")


if __name__ == "__main__":
    main()
