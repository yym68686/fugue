"""Witness a backup execution worker rollout without mutating production."""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import time

from scripts.apply_backup_execution_handoff import COMPONENT, observe, verify_worker_template
from scripts.prepare_backup_inventory_credentials import verify_api_key
from scripts.provision_backup_execution import ExecutionProvision
from scripts.provision_observation_worker_database import NAME, UID, ProvisionError
from scripts.verify_observation_rollback_floor import DIGEST, checked_rollback
from scripts.verify_observation_writer_handoff import COMMIT, declares_artifact, matches, verify_workload


TARGETS = {
    "api": ("fugue-fugue-api", "api", 2, "fugue-api"),
    COMPONENT: ("fugue-" + COMPONENT, COMPONENT, 1, "fugue-" + COMPONENT),
}


def artifact(receipt, component, revision):
    deployment, container, replicas, repository = TARGETS[component]
    digests = [receipt[key] for key in ("topDigest", "platformManifestDigest", "configDigest")]
    image = receipt["immutableRef"]
    if (receipt["apiVersion"] != "release.fugue.dev/v2" or receipt["kind"] != "ImmutableComponentArtifactReceipt"
            or receipt["component"] != component or not matches(revision, COMMIT)
            or any(receipt[key] != revision for key in ("sourceSha", "configSha", "ociRevision"))
            or not all(matches(digest, DIGEST) for digest in digests)
            or image != f"ghcr.io/yym68686/{repository}@{digests[0]}"):
        raise ProvisionError(f"artifact does not identify the admitted {component} image")
    return {"deployment": deployment, "container": container, "replicas": replicas, "revision": revision,
            "image": image, "runtimeDigests": digests}


def predecessor(receipt, execution, revision):
    target = artifact(receipt, COMPONENT, revision)
    forward = execution["forward"]
    if (execution["component"] != COMPONENT or execution["configSha"] != revision
            or forward["present"] is not True or forward["configSha"] != revision
            or forward["ociRevision"] != revision or forward["imageRef"] != target["image"]
            or any(not matches(receipt[key], DIGEST) or receipt[key] != execution[plan_key]
                   for key, plan_key in (("receiptDigest", "artifactDigest"), ("planDigest", "releasePlanDigest"),
                                         ("intentDigest", "intentDigest")))):
        raise ProvisionError("worker receipt differs from the predecessor execution plan")
    return target


def wait_for_worker_drain(provision, target, seconds=480):
    # Kubernetes may report one replica before the old Pod finishes its
    # termination grace period. Never wait through a change of predecessor.
    deadline = time.monotonic() + seconds
    while True:
        deployment = provision.get("deployment", target["deployment"])
        if deployment["metadata"].get("deletionTimestamp") or not declares_artifact(deployment["spec"]["template"], target):
            raise ProvisionError("backup execution predecessor changed while draining")
        if deployment["spec"]["replicas"] != target["replicas"]:
            raise ProvisionError("backup execution predecessor replica target changed")
        status = deployment["status"]
        if (status.get("observedGeneration") == deployment["metadata"]["generation"]
                and not status.get("terminatingReplicas")
                and all(status.get(key) == target["replicas"] for key in
                        ("replicas", "updatedReplicas", "readyReplicas", "availableReplicas"))):
            return
        if time.monotonic() >= deadline:
            raise ProvisionError("backup execution predecessor is still draining")
        time.sleep(10)


def executor(provision, component, target, verify_template):
    def verify_running(template, expected):
        verify_template(template, expected)
        if template.get("kind") == "Pod":
            image = [status.get("imageID", "") for status in template["status"]["containerStatuses"]
                     if status.get("name") == expected["container"]]
            if len(image) != 1 or image[0].rsplit("@", 1)[-1].removeprefix("containerd://") not in expected["runtimeDigests"]:
                raise ProvisionError(f"{component} Pod is not running the admitted image")

    uid, generation, pods = verify_workload(provision, target, verify_template=verify_running)
    rollback = checked_rollback(provision, component, target, verify_template=verify_template)
    if component == COMPONENT:
        pod, _ = pods[0]
        if not matches(pod, NAME):
            raise ProvisionError("backup execution Pod name is invalid")
        path = f"/api/v1/namespaces/{provision.config['namespace']}/pods/{pod}:9090/proxy/readyz"
        if provision.kube("get", "--raw", path) != "ok":
            raise ProvisionError("backup execution worker readiness endpoint failed")
    return {"revision": target["revision"], "image": target["image"], "uid": uid, "generation": generation,
            "pods": [list(pod) for pod in pods], "rollback": list(rollback)}


def timestamp(text):
    value = datetime.fromisoformat(text)
    if value.utcoffset() is None:
        raise ProvisionError("backup execution evidence has an unqualified timestamp")
    return value


def durable_owner(state):
    if state["owner"] != "worker":
        raise ProvisionError("backup execution ownership is not assigned to the worker")
    return timestamp(state["transferredAt"])


def committed_scan(state, workload, epoch, after):
    if not state["scanAfterTransfer"] or state["scanAt"] is None:
        return False
    scanned = timestamp(state["scanAt"])
    if (not matches(state["scanPod"], UID) or scanned < epoch or scanned > datetime.now(timezone.utc)):
        raise ProvisionError("backup execution scan evidence is invalid")
    return (after is None or scanned > after) and any(uid == state["scanPod"] for _, uid in workload["pods"])


def verify_maintenance_template(template, _target):
    switches = [item for item in template["spec"]["containers"][0]["env"]
                if item["name"] == "FUGUE_BACKUP_MAINTENANCE_CAPABILITIES"]
    if switches != [{"name": "FUGUE_BACKUP_MAINTENANCE_CAPABILITIES", "value": "true"}]:
        raise ProvisionError("worker template lacks the backup maintenance capability switch")


def observe_maintenance(provision, primary):
    lines = provision.sql(primary[0], f"""
BEGIN READ ONLY;
SET LOCAL statement_timeout='3s';
{provision.identity_sql()}
SELECT json_build_object('observedAt',clock_timestamp(),'transferredAt',owner.updated_at,
    'handoffPreviewCompleted',EXISTS (SELECT 1 FROM public.fugue_meta probe
        JOIN public.fugue_storage_maintenance_jobs preview ON preview.id=probe.value
        WHERE probe.key='backup-maintenance-handoff/job/v1' AND probe.updated_at=owner.updated_at
            AND preview.kind='retention' AND preview.scope_id='' AND preview.status='succeeded'
            AND preview.body->>'execute'='false' AND preview.body->'result'->>'preview'='true'
            AND (preview.body->>'created_at')::timestamptz=owner.updated_at),
    'lastRetention',(SELECT json_build_object('createdAt',job.body->'created_at','finishedAt',job.updated_at)
        FROM public.fugue_storage_maintenance_jobs job
        WHERE job.kind='retention' AND job.scope_id='' AND job.status='succeeded'
            AND job.body->>'execute'='true' AND job.updated_at>=owner.updated_at
        ORDER BY job.updated_at DESC LIMIT 1))
FROM public.fugue_meta owner
WHERE owner.key='backup-maintenance-writer/v1' AND owner.value='worker';
COMMIT;
""").splitlines()
    if len(lines) != 2 or lines[0] != "1":
        raise ProvisionError("active backup maintenance ownership could not be read")
    state = json.loads(lines[1])
    if timestamp(state["transferredAt"]) > timestamp(state["observedAt"]):
        raise ProvisionError("backup maintenance ownership timestamp is invalid")
    return state


def retention_advanced(state, epoch, floor):
    if timestamp(state["transferredAt"]) != epoch:
        raise ProvisionError("backup maintenance ownership changed during the rollout")
    retention = state["lastRetention"]
    if retention is None:
        return False
    created = timestamp(retention["createdAt"])
    finished = timestamp(retention["finishedAt"])
    return floor < created <= finished <= timestamp(state["observedAt"])


def wait_for_scan(provision, primary, current_worker, epoch, observed, after, seconds):
    deadline = time.monotonic() + seconds
    while not committed_scan(observed, current_worker, epoch, after):
        if time.monotonic() >= deadline:
            raise ProvisionError("the pinned worker Pod did not commit a queue scan")
        time.sleep(4)
        if list(provision.find_primary()) != primary:
            raise ProvisionError("database primary changed during the worker rollout witness")
        observed = observe(provision, primary)
        if durable_owner(observed) != epoch:
            raise ProvisionError("backup execution ownership changed while observing the rollout")
    return observed


def verify_protection(provision, worker, seconds=180):
    """A combined schema and worker release may also update the API independently."""
    def template(resource, target):
        verify_worker_template(resource, target)
        verify_maintenance_template(resource, target)

    wait_for_worker_drain(provision, worker)
    current = executor(provision, COMPONENT, worker, template)
    primary = list(provision.find_primary())
    state = observe(provision, primary)
    state = wait_for_scan(provision, primary, current, durable_owner(state), state, None, seconds)
    if (list(provision.find_primary()) != primary or provision.enabled_state() != "worker"
            or provision.maintenance_owner(primary) != "worker"
            or executor(provision, COMPONENT, worker, template) != current):
        raise ProvisionError("backup ownership, primary or worker changed after the capability upgrade")
    return {"revision": current["revision"], "executionOwner": state["owner"], "maintenanceOwner": "worker",
            "scanAt": state["scanAt"], "scanFromCurrentPod": True}


def verify(provision, api, worker, previous, before=None, *, seconds=180,
           maintenance_standby=False, maintenance_rollback=False, maintenance_active=False, maintenance_seconds=1020):
    if maintenance_rollback and not maintenance_standby:
        raise ProvisionError("a maintenance rollback release requires standby ownership")
    if maintenance_active and maintenance_standby:
        raise ProvisionError("active and standby maintenance witnesses cannot be combined")
    if maintenance_rollback and before is None:
        # The baseline's older rollback can lack maintenance. Verify its live
        # template now, and verify that exact revision's rollback template after.
        verify_workload(provision, previous, verify_template=verify_maintenance_template)

    def worker_template(template, target):
        verify_worker_template(template, target)
        if maintenance_active or (maintenance_standby and worker != previous and (target == worker or maintenance_rollback)):
            verify_maintenance_template(template, target)

    current_api = executor(provision, "api", api, verify_api_key)
    current_worker = executor(provision, COMPONENT, worker, worker_template)
    primary = list(provision.find_primary())
    observed = observe(provision, primary)
    epoch = durable_owner(observed)
    if provision.enabled_state() != "worker":
        raise ProvisionError("backup execution database capability is unavailable")
    required_owner = "worker" if maintenance_active else "api" if maintenance_standby else None
    if required_owner and provision.maintenance_owner(primary) != required_owner:
        raise ProvisionError(f"backup maintenance rollout requires {required_owner} ownership")
    # The time floor is read from PostgreSQL after every old Pod has left and
    # the replacement is ready. A completion from the old Pod cannot pass it.
    maintenance = observe_maintenance(provision, primary) if maintenance_active else None
    maintenance_floor = timestamp(maintenance["observedAt"]) if maintenance_active else None
    after = None
    if before is None:
        if worker != previous:
            raise ProvisionError("baseline worker differs from the pinned predecessor")
    else:
        old = before["worker"]
        old_identity = [previous["revision"], previous["image"]]
        if (before["schema"] != "fugue.backup-execution-worker-rollout/v1"
                or (required_owner and before.get("maintenanceOwner") != required_owner)
                or before["api"] != current_api or before["database"] != primary
                or [old["revision"], old["image"]] != old_identity
                or worker["revision"] == old["revision"] or current_worker["rollback"] != old_identity
                or current_worker["uid"] != old["uid"] or current_worker["generation"] <= old["generation"]
                or {uid for _, uid in current_worker["pods"]} & {uid for _, uid in old["pods"]}):
            raise ProvisionError("worker rollout did not preserve its API, database and rollback target")
        baseline = before["state"]
        if durable_owner(baseline) != epoch or not committed_scan(baseline, old, epoch, None):
            raise ProvisionError("worker rollout changed the ownership epoch or lacks a baseline scan")
        after = timestamp(baseline["scanAt"])

    observed = wait_for_scan(provision, primary, current_worker, epoch, observed, after, seconds)

    if maintenance_active and before is not None:
        maintenance_epoch = timestamp(before["maintenance"]["transferredAt"])
        maintenance_deadline = time.monotonic() + maintenance_seconds
        while not (retention_advanced(maintenance, maintenance_epoch, maintenance_floor)
                   and maintenance["handoffPreviewCompleted"] is True):
            if time.monotonic() >= maintenance_deadline:
                raise ProvisionError("the handoff preview or a new global retention job did not complete after worker replacement")
            time.sleep(12)
            if list(provision.find_primary()) != primary:
                raise ProvisionError("database primary changed before the backup retention witness")
            maintenance = observe_maintenance(provision, primary)

    if (list(provision.find_primary()) != primary or provision.enabled_state() != "worker"
            or (required_owner and provision.maintenance_owner(primary) != required_owner)
            or executor(provision, "api", api, verify_api_key) != current_api
            or executor(provision, COMPONENT, worker, worker_template) != current_worker):
        raise ProvisionError("API, worker or database changed during the worker rollout witness")
    result = {"schema": "fugue.backup-execution-worker-rollout/v1", "api": current_api,
              "worker": current_worker, "database": primary, "state": observed}
    if required_owner:
        result["maintenanceOwner"] = required_owner
    if maintenance_active:
        result["maintenance"] = maintenance
        if before is not None:
            result["maintenanceObservationFloor"] = maintenance_floor.isoformat()
    if maintenance_rollback and before is not None:
        result["maintenanceRollback"] = current_worker["rollback"]
    return result


def rollout_inputs(phase, env):
    selected = json.loads(env["ROLLOUT_SELECTION"])
    if selected["selected"] != "true" or phase not in ("before", "after"):
        raise ProvisionError("expected an explicitly selected worker rollout")
    modes = {}
    for name in ("maintenance_standby", "maintenance_rollback", "maintenance_active"):
        if selected[name] not in ("true", "false"):
            raise ProvisionError("invalid maintenance mode in worker rollout")
        modes[name] = selected[name] == "true"
    temp = Path(env["RUNNER_TEMP"])
    directory = Path("deploy/releases") / COMPONENT
    previous = temp / "backup-execution-predecessor-artifact/artifact-receipt.json"
    after = phase == "after"
    return argparse.Namespace(
        database=directory / "database.json", intent=directory / "intent.json",
        api_receipt=temp / "backup-execution-api-artifact/fugue-api-artifact-receipt.json",
        api_revision=selected["api_revision"], predecessor_receipt=previous,
        worker_receipt=temp / "fugue-component-artifact/fugue-backup-execution-worker-artifact-receipt.json" if after else previous,
        worker_revision=env["GITHUB_SHA"] if after else selected["previous"],
        before=temp / "fugue-backup-execution-before-rollout.json" if after else None,
        **modes,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("before", "after", "protection"))
    phase = parser.parse_args().phase
    try:
        def load(path):
            return json.loads(path.read_text())

        if phase == "protection":
            receipt = Path(os.environ["RUNNER_TEMP"]) / "fugue-component-artifact" / f"fugue-{COMPONENT}-artifact-receipt.json"
            worker = artifact(load(receipt), COMPONENT, os.environ["GITHUB_SHA"])
            provision = ExecutionProvision(load(Path("deploy/releases") / COMPONENT / "database.json"))
            print(json.dumps(verify_protection(provision, worker), sort_keys=True))
            return

        args = rollout_inputs(phase, os.environ)
        intent = load(args.intent)
        revision = intent["expectedPreviousOciRevision"]
        previous = predecessor(load(args.predecessor_receipt), load(args.predecessor_receipt.with_name("execution-plan.json")), revision)
        if (intent["apiVersion"] != "release.fugue.dev/v2" or intent["kind"] != "ProductionComponentIntent"
                or intent["component"] != COMPONENT or intent["expectedPreviousPresent"] is not True
                or intent["expectedPreviousConfigSha"] != revision or intent["expectedPreviousManifestSha"] != revision
                or intent["expectedPreviousImageDigest"] != previous["runtimeDigests"][0]):
            raise ProvisionError("rollout does not pin the predecessor configuration and image")
        provision = ExecutionProvision(load(args.database))
        if not args.before:
            wait_for_worker_drain(provision, previous)
        result = verify(provision, artifact(load(args.api_receipt), "api", args.api_revision),
                        artifact(load(args.worker_receipt), COMPONENT, args.worker_revision), previous,
                        load(args.before) if args.before else None, maintenance_standby=args.maintenance_standby,
                        maintenance_rollback=args.maintenance_rollback, maintenance_active=args.maintenance_active)
        print(json.dumps(result, sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"backup execution rollout observation stopped: {err}\n")
    except (AttributeError, IndexError, KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "backup execution rollout received missing or malformed evidence\n")


if __name__ == "__main__":
    main()
