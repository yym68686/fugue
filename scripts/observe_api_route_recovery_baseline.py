"""Observe the active route recovery schedule from an exact settled API image."""

import argparse
import json
from pathlib import Path
import re

from scripts import verify_route_recovery_schedule_comparison as schedule
from scripts.provision_guardian_route_recovery_preview import PreviewProvision
from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_observation_writer_handoff import verify_workload


SCHEMA = "fugue.api-route-recovery-baseline-request/v1"
API_COMPONENT = {
    "deployment": "fugue-fugue-api",
    "container": "api",
    "replicas": 2,
}
IMAGE = re.compile(r"ghcr\.io/yym68686/fugue-api@sha256:[a-f0-9]{64}")
REVISION = re.compile(r"[a-f0-9]{40}")


def target(raw):
    if (not isinstance(raw, dict) or raw.keys() != {"schema", "revision", "image", "request"}
            or raw["schema"] != SCHEMA or not schedule.matches(REVISION, raw["revision"])
            or not schedule.matches(IMAGE, raw["image"]) or not schedule.valid_int(raw["request"], 1, 999_999_999)):
        raise ProvisionError("invalid API route recovery baseline declaration")
    return {**API_COMPONENT, "revision": raw["revision"], "image": raw["image"]}


def runtime_options(template, component):
    container = next(c for c in template["spec"]["containers"] if c["name"] == component["container"])
    env = container.get("env", [])
    capacity = [v for v in env if v["name"] == "FUGUE_EDGE_CAPACITY_OBSERVER"]
    checkpoints = [v for v in env if v["name"] == "FUGUE_ROUTE_RECOVERY_CHECKPOINT"]
    internal = capacity == [{"name": "FUGUE_EDGE_CAPACITY_OBSERVER", "value": "internal"}] and not checkpoints
    if not internal and capacity != [{"name": "FUGUE_EDGE_CAPACITY_OBSERVER", "value": "external"}] or checkpoints not in (
        [], [{"name": "FUGUE_ROUTE_RECOVERY_CHECKPOINT", "value": "fenced"}],
    ):
        raise ProvisionError("API route recovery runtime settings are unknown")


def observe(provision, component, check_workload=verify_workload):
    def settled():
        return check_workload(provision, component, verify_template=runtime_options)

    before = settled()
    raw = provision.kube("exec", before[2][0][0], "-c", component["container"], "--",
                         "/usr/local/bin/fugue-api", "route-recovery-baseline")
    result = json.loads(raw, object_pairs_hook=schedule.unique_keys)
    _, _, decisions = schedule.validate(result)
    if settled() != before:
        raise ProvisionError("API release or ready Pods changed during the route schedule observation")
    return {"schema": "fugue.api-route-recovery-baseline/v1", "apiRevision": component["revision"],
            "apiImage": component["image"], "hasDueWork": decisions["due"] > 0, "baseline": result}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("declaration", type=Path)
    parser.add_argument("--observe", action="store_true")
    args = parser.parse_args()
    try:
        component = target(json.loads(args.declaration.read_text(), object_pairs_hook=schedule.unique_keys))
        if args.observe:
            config = Path("deploy/releases/guardian/route-preview-database.json")
            provision = PreviewProvision(json.loads(config.read_text()))
            print(json.dumps(observe(provision, component), sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"API route recovery baseline refused: {err}\n")
    except (KeyError, TypeError, ValueError, OSError, StopIteration, RecursionError):
        parser.exit(1, "API route recovery baseline refused: malformed declaration or schedule\n")


if __name__ == "__main__":
    main()
