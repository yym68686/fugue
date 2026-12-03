"""Capture the read-only prerequisites for the first observation enrollment."""

import argparse
import json
from pathlib import Path

from scripts.provision_observation_worker_database import Provision, ProvisionError, UID
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import COMMIT, matches, verify_workload


NAMESPACE = "fugue-system"
WORKER = "fugue-observation-worker"
IMAGE = r"ghcr\.io/yym68686/fugue-observation-worker@sha256:[a-f0-9]{64}"
SOURCE = "fugue.passive-asn-observer-enrollment/v1"


def load_declaration(value):
    if (not isinstance(value, dict) or value.keys() != {
            "schema", "clusterUID", "namespaceUID", "worker", "rollback"}
            or value["schema"] != SOURCE or value["clusterUID"] == value["namespaceUID"]
            or not all(matches(value[key], UID) for key in ("clusterUID", "namespaceUID"))):
        raise ProvisionError("invalid diagnostic canary cluster declaration")
    worker, rollback = value["worker"], value["rollback"]
    for obj, keys in ((worker, {"revision", "image", "workloadUID", "accountUID"}), (rollback, {"revision", "image"})):
        if (not isinstance(obj, dict) or obj.keys() != keys or not matches(obj["revision"], COMMIT)
                or not matches(obj["image"], IMAGE)):
            raise ProvisionError("unbound worker or rollback artifact")
    if (not all(matches(worker[k], UID) for k in ("workloadUID", "accountUID"))
            or any(worker[k] == rollback[k] for k in ("revision", "image"))):
        raise ProvisionError("invalid diagnostic canary workload incarnation or rollback")
    return value


def verify_cluster(provision, release):
    for name, uid in (("kube-system", release["clusterUID"]), (NAMESPACE, release["namespaceUID"])):
        ns = provision.get("namespace", name)
        metadata = ns["metadata"]
        if (metadata["name"] != name or metadata["uid"] != uid or metadata.get("deletionTimestamp")
                or ns["status"]["phase"] != "Active"):
            raise ProvisionError("the enrollment cluster or namespace incarnation changed")


def verify_standby_template(template, _):
    spec = template["spec"]
    if (spec.get("serviceAccountName") != WORKER or spec.get("automountServiceAccountToken") is not False
            or any(s.get("serviceAccountToken") is not None for volume in spec.get("volumes", [])
                   for s in volume.get("projected", {}).get("sources", []))
            or any(spec.get(k) for k in ("hostNetwork", "hostPID", "hostIPC", "initContainers", "ephemeralContainers"))
            or any(volume.get("hostPath") for volume in spec.get("volumes", [])) or len(spec["containers"]) != 1):
        raise ProvisionError("the live observation worker is not an unenrolled standby")
    container = spec["containers"][0]
    if (container.get("envFrom") or container.get("securityContext", {}).get("privileged")
            or any(v.get("name", "").startswith("FUGUE_OBSERVATION_PASSIVE_ASN_SHADOW_") for v in container.get("env", []))):
        raise ProvisionError("the worker's production shadow is already configured")


def observe_workload(provision, release):
    expected = release["worker"]
    config = {"deployment": WORKER, "container": "observation-worker", "replicas": 1,
              "revision": expected["revision"], "image": expected["image"]}
    uid, generation, pods = verify_workload(provision, config, verify_template=verify_standby_template)
    if uid != expected["workloadUID"]:
        raise ProvisionError("the observation worker Deployment changed incarnation")
    account = provision.get("serviceaccount", WORKER)
    meta = account["metadata"]
    if (meta["uid"] != expected["accountUID"] or meta.get("deletionTimestamp") or meta["namespace"] != NAMESPACE
            or account.get("automountServiceAccountToken") is not False or account.get("secrets")):
        raise ProvisionError("the observation worker account is not an exact token-free standby")
    name, pod_uid = pods[0]
    pod = provision.get("pod", name)
    verify_standby_template(pod, config)
    statuses = pod["status"].get("containerStatuses", [])
    if (pod["metadata"]["uid"] != pod_uid or pod["metadata"].get("deletionTimestamp")
            or len(statuses) != 1 or statuses[0].get("name") != config["container"]
            or statuses[0].get("ready") is not True or not statuses[0].get("containerID")
            or statuses[0].get("state", {}).get("running") is None
            or statuses[0].get("imageID", "").removeprefix("docker-pullable://") != config["image"]):
        raise ProvisionError("the active worker does not run the exact enrolled image")
    rollback = release["rollback"]
    if checked_rollback(provision, "observation-worker", config) != (rollback["revision"], rollback["image"]):
        raise ProvisionError("the worker does not have the declared rollback floor")
    return {"generation": generation, "pod": name, "podUID": pod_uid}


def observe_custody(provision, primary):
    role = provision.config["role"]  # Validated PostgreSQL identifier.
    records = provision.sql(primary[0], f"""
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout = '3s';
{provision.identity_sql()}
SELECT 1 / CASE WHEN fugue_passive_asn.owner_v1() = 'api'
  AND NOT has_function_privilege('{role}', 'fugue_passive_asn.classification_witness_v1()', 'EXECUTE')
  AND NOT has_function_privilege('{role}', 'fugue_passive_asn.classification_samples_v1(text[],text,timestamptz)', 'EXECUTE')
  AND NOT has_function_privilege('{role}', 'fugue_passive_asn.samples_v1(text[],timestamptz,timestamptz,integer)', 'EXECUTE')
  AND NOT has_function_privilege('{role}', 'fugue_passive_asn.save_checkpoint_v1(text)', 'EXECUTE')
  AND NOT has_function_privilege('{role}', 'fugue_passive_asn.record_samples_v1(jsonb)', 'EXECUTE')
  THEN 1 ELSE 0 END;
COMMIT;
""").splitlines()
    if records != ["1", "1"]:
        raise ProvisionError("the API does not hold Passive ASN custody with no worker grants")


def observe(provision, declaration):
    if provision.config["namespace"] != NAMESPACE:
        raise ProvisionError("unsupported diagnostic canary namespace")
    release = load_declaration(declaration)
    verify_cluster(provision, release)
    primary = provision.find_primary()
    worker = observe_workload(provision, release)
    observe_custody(provision, primary)
    if observe_workload(provision, release) != worker or provision.find_primary() != primary:
        raise ProvisionError("canary prerequisites changed while gathering evidence")
    verify_cluster(provision, release)
    return {"custody": "api", "passiveASNDataGrants": False, "worker": worker}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("declaration", type=Path)
    args = parser.parse_args()
    try:
        result = observe(Provision(json.loads(args.database.read_text())), json.loads(args.declaration.read_text()))
        print(json.dumps(result, sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"diagnostic enrollment preflight stopped: {err}\n")
    except (KeyError, TypeError, ValueError, OSError, AttributeError):
        parser.exit(1, "diagnostic enrollment preflight received invalid release evidence\n")


if __name__ == "__main__":
    main()
