"""Verify the exact TLS issuer deployment and persisted owner."""

import argparse
import json
from pathlib import Path
import time

from scripts.provision_observation_worker_database import NAME, ProvisionError
from scripts.provision_tls_issuer import SECRET, TLSProvision
from scripts.verify_observation_writer_handoff import COMMIT, IMAGE, matches, verify_workload


COMPONENT = "tls-issuer"
DEPLOYMENT = "fugue-" + COMPONENT
DIGEST = r"sha256:[a-f0-9]{64}"
REPOSITORY = "ghcr.io/yym68686/" + DEPLOYMENT
LAST_PASS = "fugue_tls_issuer_last_completed_pass_timestamp_seconds "
LAST_ACTIVE = "fugue_tls_issuer_last_active_pass_timestamp_seconds "


def component_from_receipt(receipt, source):
    image = receipt["immutableRef"]
    digests = [receipt[k] for k in ("topDigest", "platformManifestDigest", "configDigest")]
    if (receipt["apiVersion"] != "release.fugue.dev/v2" or receipt["kind"] != "ImmutableComponentArtifactReceipt"
            or receipt["component"] != COMPONENT or not matches(source, COMMIT) or not matches(image, IMAGE)
            or not all(receipt[k] == source for k in ("sourceSha", "configSha", "ociRevision"))
            or not all(matches(digest, DIGEST) for digest in digests) or image != f"{REPOSITORY}@{digests[0]}"):
        raise ProvisionError("TLS issuer receipt does not bind the exact image and source")
    return {"deployment": DEPLOYMENT, "container": COMPONENT, "replicas": 1, "revision": source,
            "image": image, "runtimeDigests": digests}


def verify_template(template, component):
    spec = template["spec"]
    if (spec.get("automountServiceAccountToken") is not False or spec.get("hostNetwork")
            or spec.get("hostPID") or spec.get("hostIPC") or spec.get("initContainers")
            or spec.get("ephemeralContainers") or spec.get("volumes")
            or len(spec["containers"]) != 1):
        raise ProvisionError("TLS issuer has unexpected workload privileges")
    container = spec["containers"][0]
    credential = {"name": "FUGUE_TLS_ISSUER_DATABASE_URL",
                  "valueFrom": {"secretKeyRef": {"name": SECRET, "key": "database-url"}}}
    if (container["env"] != [credential, {"name": "GOMEMLIMIT", "value": "96MiB"}]
            or container.get("envFrom") or container.get("volumeMounts")
            or container.get("securityContext") != {"allowPrivilegeEscalation": False,
                "readOnlyRootFilesystem": True, "capabilities": {"drop": ["ALL"]}}
            or spec.get("securityContext", {}).get("runAsNonRoot") is not True):
        raise ProvisionError("TLS issuer has unexpected credentials or sandbox")
    if template.get("kind") == "Pod":
        statuses = template["status"].get("containerStatuses", [])
        if (len(statuses) != 1 or statuses[0].get("name") != COMPONENT
                or statuses[0].get("imageID", "").rsplit("@", 1)[-1].removeprefix("containerd://")
                not in component["runtimeDigests"]):
            raise ProvisionError("TLS issuer Pod is not running the exact image")


def observe_owner(provision, primary):
    outcome = provision.sql(primary[0], f"""
BEGIN READ ONLY;
SET LOCAL statement_timeout = '3s';
{provision.identity_sql()}
SELECT json_build_object('owner', fugue_tls_issuer.writer_v1(),
    'policyGeneration', (fugue_tls_issuer.policy_v1()->>'generation')::bigint,
    'transferUnix', EXTRACT(EPOCH FROM m.updated_at)::bigint,
    'fenced', metadata.relowner = r.oid AND NOT pg_has_role(d.datdba, r.oid, 'MEMBER')
        AND NOT has_table_privilege(d.datdba, metadata.oid, 'TRUNCATE,TRIGGER')
        AND EXISTS (SELECT FROM pg_trigger t JOIN pg_proc p ON p.oid=t.tgfoid
            WHERE t.tgrelid=metadata.oid AND t.tgname='fugue_tls_issuer_writer_v1'
                AND t.tgenabled='A' AND t.tgtype=31 AND p.proowner=r.oid AND NOT p.prosecdef
                AND p.oid=to_regprocedure('fugue_tls_issuer.guard_legacy_state_v1()')))
FROM pg_database d JOIN pg_roles r ON r.rolname=current_user AND r.rolsuper
JOIN pg_class metadata ON metadata.oid='public.fugue_meta'::regclass
LEFT JOIN public.fugue_meta m ON m.key='tls-issuance/v1/writer'
WHERE d.datname=current_database();
COMMIT;
""").splitlines()
    if len(outcome) != 2 or outcome[0] != "1":
        raise ProvisionError("TLS issuer database identity could not be confirmed")
    result = json.loads(outcome[1])
    if (result["owner"] not in {"api", "worker"}
            or (result["owner"] == "worker") != bool(result["fenced"] and result["transferUnix"])):
        raise ProvisionError("invalid persisted TLS executor")
    return result


def active_metrics(provision, pod, owner):
    if not matches(pod, NAME):
        raise ProvisionError("invalid TLS issuer Pod name")
    path = f"/api/v1/namespaces/{provision.config['namespace']}/pods/{pod}:9090/proxy"
    if provision.kube("get", "--raw", path + "/readyz") != "ok":
        raise ProvisionError("TLS issuer does not serve readiness")
    metrics = provision.kube("get", "--raw", path + "/metrics").splitlines()
    if (len(metrics) != 4 or "fugue_tls_issuer_store_available 1" not in metrics
            or f"fugue_tls_issuer_owns_execution {int(owner == 'worker')}" not in metrics):
        raise ProvisionError("TLS issuer health did not agree with the database owner")
    timestamps = []
    for field in (LAST_ACTIVE, LAST_PASS):
        values = [line[len(field):] for line in metrics if line.startswith(field)]
        if len(values) != 1 or not matches(values[0], r"0|[1-9][0-9]{0,11}"):
            raise ProvisionError("TLS issuer pass metrics are malformed")
        timestamps.append(int(values[0]))
    return tuple(timestamps)


def observe_release(provision, component, *, expected_owner=None, after=0):
    primary = provision.find_primary()
    workload = verify_workload(provision, component, verify_template=verify_template)
    state = observe_owner(provision, primary)
    if expected_owner is not None and state["owner"] != expected_owner:
        raise ProvisionError("TLS issuer observed a different persisted writer")
    deadline = time.monotonic() + 80
    while True:
        active, completed = active_metrics(provision, workload[2][0][0], state["owner"])
        last = active if state["owner"] == "worker" else completed
        if state["owner"] == "api" and active != 0:
            raise ProvisionError("standby TLS issuer entered an active pass")
        if last > after and -3 <= time.time() - last <= 80:
            break
        if time.monotonic() >= deadline:
            raise ProvisionError("TLS issuer did not observe a fresh pass in its declared mode")
        time.sleep(4)
    if (provision.find_primary() != primary or observe_owner(provision, primary) != state
            or verify_workload(provision, component, verify_template=verify_template) != workload):
        raise ProvisionError("TLS issuer workload or owner changed during verification")
    return {**state, "worker": component, "pods": workload[2], "lastCompletedPass": completed,
            "lastActivePass": active,
            "writerTransferred": state["owner"] == "worker"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("receipt", type=Path)
    parser.add_argument("source")
    args = parser.parse_args()
    try:
        provision = TLSProvision(json.loads(args.database.read_text()))
        component = component_from_receipt(json.loads(args.receipt.read_text()), args.source)
        print(json.dumps(observe_release(provision, component), sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"TLS issuer release verification stopped: {err}\n")
    except (AttributeError, KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "TLS issuer release verification received missing or malformed evidence\n")


if __name__ == "__main__":
    main()
