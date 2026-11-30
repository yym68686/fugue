"""Observe durable work on an already deployed observation worker; never apply changes."""

import argparse
from datetime import datetime, timezone
import json
from math import ceil
from pathlib import Path
import time
from urllib.parse import urlencode

from scripts.apply_observation_sample_retention_handoff import (
    all_active, COLLECTOR_EXPRESSION as SAMPLE_METRICS, read_progress as sample_progress, verify_policy,
)
from scripts.apply_observation_writer_handoff import ready_collector_paths, verify_collector, verify_committed_progress
from scripts.apply_quality_evidence_retention_handoff import (
    COLLECTOR_EXPRESSION as EVIDENCE_METRICS, read_progress as evidence_progress,
)
from scripts.provision_observation_worker_database import Provision, ProvisionError
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import (
    COMMIT, IMAGE, NAME, matches, observe_database, verify_workload,
)

CONVERGENCE_SECONDS = 24 * 60 * 60
CONVERGENCE_STEP_SECONDS = 60
ROLLUP_JOB = "fugue-observation-worker"
EVIDENCE_JOB = "fugue-quality-evidence-retention"
SAMPLE_JOB = "fugue-observation-sample-retention"


def parse_request(data):
    if not isinstance(data, dict) or data.keys() not in ({"worker", "notBefore"}, {"worker", "notBefore", "convergenceFrom"}):
        raise ValueError("invalid recovery observation declaration")
    worker = data["worker"]
    if (not isinstance(worker, dict) or worker.keys() != {"deployment", "container", "image", "revision", "replicas"}
            or not matches(worker["deployment"], NAME) or worker["container"] != "observation-worker"
            or not matches(worker["image"], IMAGE) or not matches(worker["revision"], COMMIT)
            or type(worker["replicas"]) is not int or worker["replicas"] != 1):
        raise ValueError("invalid recovery worker identity")
    cutoff = datetime.fromisoformat(data["notBefore"])
    if cutoff.tzinfo is None:
        raise ValueError("recovery cutoff must include a UTC offset")
    convergence_from = None
    if "convergenceFrom" in data:
        convergence_from = datetime.fromisoformat(data["convergenceFrom"])
        if convergence_from.tzinfo is None or convergence_from < cutoff:
            raise ValueError("convergence must begin after the version cutoff and include a UTC offset")
    return worker, cutoff, convergence_from


def convergence_queries(pod):
    def metric(name, job, **labels):
        selectors = {"job": job, "pod": pod, **labels}
        values = ",".join(f"{key}={json.dumps(value)}" for key, value in selectors.items())
        return f"{name}{{{values}}}"

    checks = {}
    for job in (ROLLUP_JOB, EVIDENCE_JOB, SAMPLE_JOB):
        up = metric("up", job)
        checks[f"{job}-ready"] = f"({up} == 1) and (time() - timestamp({up}) < 90)"
    owner = metric("fugue_edge_quality_rollup_persisted_writer_owner", ROLLUP_JOB, owner="worker")
    watermark = metric("fugue_edge_quality_rollup_committed_window_end_timestamp_seconds", ROLLUP_JOB, window="5m")
    success = metric("fugue_edge_quality_rollup_last_success_timestamp_seconds", ROLLUP_JOB)
    checks["rollup-progress"] = (
        f"({owner} == 1) and on(pod) ((time() - {watermark} >= 0) and (time() - {watermark} <= 900)) "
        f"and on(pod) ((time() - {success} >= 0) and (time() - {success} <= 360))"
    )
    evidence_owner = metric("fugue_quality_evidence_retention_writer_owner", EVIDENCE_JOB, owner="worker")
    evidence_time = metric("fugue_quality_evidence_retention_completed_timestamp_seconds", EVIDENCE_JOB)
    checks["quality-retention-progress"] = (
        f"({evidence_owner} == 1) and on(pod) ((time() - {evidence_time} >= 0) and (time() - {evidence_time} <= 360))"
    )
    for target in ("network", "performance", "resource-usage"):
        sample_owner = metric("fugue_observation_sample_retention_writer_owner", SAMPLE_JOB, owner="worker", target=target)
        sample_time = metric("fugue_observation_sample_retention_completed_timestamp_seconds", SAMPLE_JOB, target=target)
        checks[f"sample-{target}-progress"] = (
            f"({sample_owner} == 1) and on(pod,target) ((time() - {sample_time} >= 0) and (time() - {sample_time} <= 360))"
        )
    return checks


def verify_convergence(provision, scrape, pod, start, now):
    if not matches(pod, NAME):
        raise ProvisionError("could not pin the convergence metrics to the live Pod")
    interval = CONVERGENCE_STEP_SECONDS
    start_seconds = ceil(start.timestamp())
    expected = set(range(start_seconds, start_seconds + CONVERGENCE_SECONDS + interval, interval))
    end_seconds = max(expected)
    if now < end_seconds:
        raise ProvisionError("the requested 24-hour production convergence window has not elapsed")
    checks = convergence_queries(pod)
    collectors = ready_collector_paths(provision, scrape)
    if not collectors:
        raise ProvisionError("no ready collector for convergence history")
    for collector in collectors:
        for check, query in checks.items():
            params = urlencode({"query": query, "start": start_seconds, "end": end_seconds, "step": interval})
            response = json.loads(provision.kube("get", "--raw", collector + "/query_range?" + params))
            data = response.get("data", {})
            result = data.get("result", [])
            if response.get("status") != "success" or response.get("warnings") or data.get("resultType") != "matrix" or len(result) != 1:
                raise ProvisionError(f"production convergence series missing: {check}")
            series = result[0]
            points = series.get("values", [])
            if (series.get("metric", {}).get("pod") != pod or len(points) != len(expected)
                    or {ts for ts, value in points if value == "1"} != expected):
                raise ProvisionError(f"production convergence history has gaps or unhealthy samples: {check}")
    return {"from": datetime.fromtimestamp(start_seconds, timezone.utc).isoformat(),
            "through": datetime.fromtimestamp(end_seconds, timezone.utc).isoformat(),
            "stepSeconds": interval, "samplesPerCheck": len(expected),
            "checkedSignals": sorted(checks), "collectorCount": len(collectors)}


def maintenance_active(samples, evidence):
    return all_active(samples) and (
        evidence["owner"] == "worker" and evidence["fence"] is True and evidence["transferAt"]
    )


def maintenance_advanced(now, before):
    return (now["transferAt"] == before["transferAt"]
            and now["completedPasses"] > before["completedPasses"]
            and now["completedAt"] is not None and before["completedAt"] is not None
            and datetime.fromisoformat(now["completedAt"]) > datetime.fromisoformat(before["completedAt"]))


def verify_recovery(provision, worker, cutoff, scrape, policy, *, retention_wait_seconds=90, convergence_from=None):
    live = verify_workload(provision, worker)
    rollback = checked_rollback(provision, "observation-worker", worker)
    primary = provision.find_primary()
    policy_identity = verify_policy(provision, policy)
    before = observe_database(provision, primary[0])
    samples = sample_progress(provision, primary[0])
    evidence = evidence_progress(provision, primary[0])
    if before["owner"] != "worker" or not maintenance_active(samples, evidence):
        raise ProvisionError("durable observation ownership or retention fence is missing")
    # Demand fresh commits in this observation, not just a current Ready Pod
    # and old durable counters from an earlier release.
    observed = max(time.time(), cutoff.timestamp())
    rollup = verify_committed_progress(provision, {"worker": worker}, primary, before, observed)
    deadline = time.monotonic() + retention_wait_seconds
    while True:
        last_samples = sample_progress(provision, primary[0])
        last_evidence = evidence_progress(provision, primary[0])
        if not maintenance_active(last_samples, last_evidence):
            raise ProvisionError("durable observation ownership or retention fence changed")
        if (all(maintenance_advanced(row, samples[key]) for key, row in last_samples.items())
                and maintenance_advanced(last_evidence, evidence)):
            break
        if time.monotonic() >= deadline:
            raise ProvisionError("not all retention lanes advanced under the same durable ownership")
        time.sleep(5)
    if rollup["podUID"] != live[2][0][1]:
        raise ProvisionError("rollup success came from a different Pod")
    for expression in (None, SAMPLE_METRICS, EVIDENCE_METRICS):
        verify_collector(provision, scrape, [name for name, _ in live[2]], expression)
    convergence = None
    if convergence_from is not None:
        pod, pod_uid = live[2][0]
        live_pod = provision.get("pod", pod)
        if live_pod["metadata"]["uid"] != pod_uid or datetime.fromisoformat(live_pod["status"]["startTime"]) > convergence_from:
            raise ProvisionError("the exact serving Pod did not cover the requested convergence window")
        convergence = verify_convergence(provision, scrape, pod, convergence_from, time.time())
    if (provision.find_primary() != primary or verify_workload(provision, worker) != live
            or checked_rollback(provision, "observation-worker", worker) != rollback
            or verify_policy(provision, policy) != policy_identity):
        raise ProvisionError("database, worker, policy or rollback changed during observation")
    return {"worker": worker, "rollback": {"revision": rollback[0], "image": rollback[1]},
            "rollup": {"before": before, "after": rollup},
            "sampleRetention": {"before": samples, "after": last_samples},
            "qualityEvidence": {"before": evidence, "after": last_evidence},
            **({"convergence": convergence} if convergence is not None else {}),
            "ownershipChanged": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("database", "observation", "scrape", "policy"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    try:
        worker, cutoff, convergence_from = parse_request(json.loads(args.observation.read_text()))
        result = verify_recovery(Provision(json.loads(args.database.read_text())), worker, cutoff,
                                 json.loads(args.scrape.read_text()), json.loads(args.policy.read_text()),
                                 convergence_from=convergence_from)
    except ProvisionError as err:
        parser.exit(1, f"observation worker recovery check stopped: {err}\n")
    except (KeyError, TypeError, ValueError, OSError, AttributeError):
        parser.exit(1, "observation worker recovery check received missing or malformed evidence\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
