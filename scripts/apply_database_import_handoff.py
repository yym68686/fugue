"""Transfer the database import queue to its isolated, verified worker."""

import argparse
import hashlib
import ipaddress
import json
from pathlib import Path
import subprocess
import time

from scripts.observe_database_import_handoff import observe_handoff, observe_registry_gc, observe_runtimes
from scripts.provision_database_import_worker import DEFINER, INSTALLER, ROLE, SCHEMA, ImportProvision
from scripts.provision_observation_worker_database import ProvisionError, ProvisionLockBusy, UID
from scripts.verify_database_import_standby import (
    QUEUE_POLL_METRIC, STANDBY_METRICS, component_from_receipt, queue_poll_time,
    read_worker_metrics, verify_standby, verify_template, wait_for_standby_poll,
)
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import COMMIT, NAME, matches, verify_workload


ACTIVATION = INSTALLER.with_name("app_database_import_activate.sql")
WRITER_KEY = "app-database-import/v1/writer"
LOCK_MESSAGES = ("database import executor has not drained", "database import queue still has a running attempt")
ACTIVE_METRICS = (STANDBY_METRICS - {"fugue_database_import_worker_owns_execution 0"}) | {
    "fugue_database_import_worker_owns_execution 1",
}
CONTROLLER_NETWORK_PATH = "internal/controller/postgres_ingress.go"
WORKER_LABELS = {"app.kubernetes.io/name": "fugue-database-import-worker",
                 "app.kubernetes.io/component": "database-import-worker"}


def activation_sql(provision, uid):
    if not matches(uid, UID):
        raise ProvisionError("invalid database import credential UID")
    marker = f"{SCHEMA}:{uid}:{hashlib.sha256(INSTALLER.read_bytes()).hexdigest()}"
    source = ACTIVATION.read_text()
    boundary = "\nDO $activation$\n"
    if source.count(boundary) != 1:
        raise ProvisionError("unexpected database import activation transaction")
    guard = f"""
{provision.identity_sql()}
SELECT 1 / CASE WHEN EXISTS (
    SELECT FROM pg_namespace n JOIN pg_roles r ON r.oid=n.nspowner
    WHERE n.nspname='{ROLE}' AND r.rolsuper AND obj_description(n.oid,'pg_namespace')='{marker}'
) AND 2 = (
    SELECT count(*) FROM pg_roles r WHERE r.rolname IN ('{ROLE}', '{DEFINER}')
      AND shobj_description(r.oid,'pg_authid')='{marker}' AND r.rolcanlogin=(r.rolname='{ROLE}')
      AND NOT (r.rolinherit OR r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolbypassrls OR r.rolreplication)
      AND NOT EXISTS (SELECT FROM pg_auth_members m WHERE r.oid IN (m.roleid,m.member))
) THEN 1 ELSE 0 END;
"""
    return source.replace(boundary, "\n" + guard + boundary, 1)


def read_active_boundary(provision, primary):
    records = provision.sql(primary[0], f"""
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout='3s';
{provision.identity_sql()}
SELECT json_build_object('owner', fugue_app_db_import_worker.owner_v1(),
    'transferUnix', EXTRACT(EPOCH FROM m.updated_at)::bigint,
    'fenced', q.relowner = r.oid AND metadata.relowner = r.oid
      AND NOT pg_has_role(d.datdba, r.oid, 'MEMBER')
      AND NOT has_any_column_privilege(d.datdba, q.oid, 'UPDATE')
      AND NOT has_table_privilege(d.datdba, q.oid, 'DELETE,TRUNCATE,TRIGGER')
      AND NOT has_table_privilege(d.datdba, metadata.oid, 'TRUNCATE,TRIGGER')
      AND has_table_privilege(d.datdba, q.oid, 'SELECT') AND has_table_privilege(d.datdba, q.oid, 'INSERT')
      AND 2 = (SELECT count(*) FROM pg_trigger t JOIN pg_proc p ON p.oid=t.tgfoid
        WHERE t.tgenabled='A' AND p.proowner=r.oid AND NOT p.prosecdef AND (
          (t.tgrelid=q.oid AND t.tgname='fugue_app_db_import_writer_v1' AND t.tgtype=23
             AND p.oid=to_regprocedure('fugue_app_db_import_fence.guard_job_writes_v1()')) OR
          (t.tgrelid=metadata.oid AND t.tgname='fugue_app_db_import_meta_v1' AND t.tgtype=31
             AND p.oid=to_regprocedure('fugue_app_db_import_fence.guard_metadata_v1()')))))
FROM pg_database d JOIN pg_roles r ON r.rolname=current_user AND r.rolsuper
JOIN pg_class q ON q.oid='public.fugue_app_database_import_jobs'::regclass
JOIN pg_class metadata ON metadata.oid='public.fugue_meta'::regclass
LEFT JOIN public.fugue_meta m ON m.key='{WRITER_KEY}'
WHERE d.datname=current_database();
COMMIT;
""").splitlines()
    if len(records) != 2 or records[0] != "1":
        raise ProvisionError("database import boundary could not confirm its primary")
    state = json.loads(records[1])
    if state["owner"] == "api" and state["fenced"] is False:
        return None
    if state["owner"] != "worker" or state["fenced"] is not True or not state["transferUnix"]:
        raise ProvisionError("database import persisted owner and effective privileges disagree")
    return state


def check_runtime_boundaries(runtimes, registry):
    if any(item[mode]["schemaReplayCompatible"] is not True
           for item in runtimes.values() for mode in ("live", "rollback")):
        raise ProvisionError("a running or rollback schema consumer predates the compatibility floor")
    if registry["present"] and registry["runsStoreMaintenance"]:
        raise ProvisionError("registry GC still has an unverified Store bootstrap image")


def check_controller_network_rollback(runtimes, floor):
    for mode in ("live", "rollback"):
        revision = runtimes["controller"][mode]["revision"]
        checks = (("merge-base", "--is-ancestor", floor, revision),
                  ("diff", "--quiet", floor, revision, "--", CONTROLLER_NETWORK_PATH))
        if any(subprocess.run(["git", *arguments], capture_output=True, timeout=10).returncode
               for arguments in checks):
            raise ProvisionError("Controller runtime or rollback lacks the rehearsed database import network policy")


def active_database_targets(provision, primary):
    records = provision.sql(primary[0], f"""
BEGIN READ ONLY;
SET LOCAL statement_timeout='3s';
{provision.identity_sql()}
SELECT json_build_object('namespace', 'fg-' || left(coalesce(nullif(trim(both '-' from
      regexp_replace(lower(b.tenant_id) COLLATE "C", '[^a-z0-9]+', '-', 'g')), ''), 'item'), 32),
  'id', b.id, 'tenant', b.tenant_id, 'project', b.project_id, 'ownerApp', coalesce(b.owner_app_id, ''),
  'cluster', b.spec_json#>>'{{postgres,service_name}}',
  'endpoint', coalesce(nullif(btrim(b.spec_json#>>'{{postgres,endpoint_service_name}}'),''),
                       btrim(b.spec_json#>>'{{postgres,service_name}}')))
FROM public.fugue_backing_services b JOIN public.fugue_tenants t ON t.id=b.tenant_id
WHERE b.type='postgres' AND b.provisioner='managed' AND b.status='active' AND t.status='active'
  AND coalesce(b.spec_json#>>'{{postgres,suspended}}','false') <> 'true'
ORDER BY b.tenant_id, b.id;
COMMIT;
""").splitlines()
    if not records or records[0] != "1":
        raise ProvisionError("managed PostgreSQL inventory could not confirm its primary")
    targets = [json.loads(record) for record in records[1:]]
    if not targets or any(not all(matches(target[key], NAME) for key in ("namespace", "cluster", "endpoint"))
                          for target in targets):
        raise ProvisionError("no verifiable active managed PostgreSQL endpoint inventory")
    return targets


def policy_allows_worker(policy, cluster, namespace):
    spec = policy["spec"]
    if (spec["podSelector"] != {"matchLabels": {"cnpg.io/cluster": cluster}}
            or "Ingress" not in spec.get("policyTypes", [])):
        return False
    peer = {"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": namespace}},
            "podSelector": {"matchLabels": WORKER_LABELS}}
    return any({"protocol": "TCP", "port": 5432} in rule.get("ports", []) and peer in rule.get("from", [])
               for rule in spec.get("ingress", []))


PROBE_SCRIPT = '''
if ! command -v pg_isready >/dev/null 2>&1; then
  printf 'client_missing\\n'
  exit 0
fi
check() {
  # The worker uses a numeric UID and need not have a local passwd entry.
  # This identity tests server readiness without a tenant credential.
  PGPASSFILE=/dev/null pg_isready -q -t 4 -U fugue_probe -d postgres -h "$1" -p 5432
  case $? in
    0) printf 'accepting\\n' ;;
    1) printf 'rejecting\\n' ;;
    2) printf 'no_response\\n' ;;
    3) printf 'invalid_probe\\n' ;;
    *) printf 'client_error\\n' ;;
  esac
}
unset PGPASSWORD
if id -un >/dev/null 2>&1; then printf 'local_user\\n'; else printf 'numeric_uid\\n'; fi
for address do check "$address"; done
'''


def probe_target(provision, pod, target, container="database-import-worker"):
    namespace, cluster, endpoint = (target[key] for key in ("namespace", "cluster", "endpoint"))
    services = json.loads(provision.kube("get", "--raw", f"/api/v1/namespaces/{namespace}/services"))["items"]
    host = f"{endpoint}.{namespace}.svc.cluster.local"
    service = next((item for item in services if item["metadata"]["name"] == endpoint), None)
    if service is None:
        return {"service": "absent"}
    spec = service["spec"]
    if (service["metadata"].get("deletionTimestamp") or spec.get("selector", {}).get("cnpg.io/cluster") != cluster
            or spec.get("clusterIP") in (None, "None")
            or not any(port.get("port") == 5432 and port.get("protocol") == "TCP" for port in spec.get("ports", []))):
        return {"service": "unexpected_binding"}
    service_ip = str(ipaddress.ip_address(spec["clusterIP"]))
    try:
        lines = provision.kube("exec", pod, "-c", container, "--", "/bin/sh", "-c", PROBE_SCRIPT,
                               "probe", host, service_ip).splitlines()
    except ProvisionError:
        return {"service": "bound", "probe": "exec_unavailable"}
    status = {"accepting", "rejecting", "no_response", "invalid_probe", "client_error"}
    if lines == ["client_missing"]:
        return {"service": "bound", "probe": "client_missing"}
    if len(lines) != 3 or lines[0] not in {"local_user", "numeric_uid"} or not set(lines[1:]) <= status:
        raise ProvisionError("worker returned an invalid PostgreSQL reachability observation")
    return {"service": "bound", "workerIdentity": lines[0], "dnsProbe": lines[1], "clusterIPProbe": lines[2]}


def external_policy_provenance(policies):
    managers = set()
    for policy in policies:
        meta = policy["metadata"]
        annotations = meta.get("annotations", {})
        if "meta.helm.sh/release-name" in annotations:
            managers.add("helm")
        if "argocd.argoproj.io/tracking-id" in annotations:
            managers.add("argocd")
        if meta.get("ownerReferences"):
            managers.add("ownedByResource")
        if "kubectl.kubernetes.io/last-applied-configuration" in annotations:
            managers.add("clientSideApply")
        for field in meta.get("managedFields", []):
            if field.get("fieldsV1", {}).get("f:spec") is not None:
                manager = field.get("manager", "")
                if manager.startswith("kubectl"):
                    managers.add("kubectl")
                elif manager in {"helm", "argocd-controller", "kustomize-controller", "fugue-controller"}:
                    managers.add(manager)
                else:
                    managers.add("otherManager")
    return sorted(managers)


def external_policy_parity(evidence, legacy_count):
    if legacy_count < 1 or len(evidence["api"]) != legacy_count:
        return "unverified"
    probes = [evidence["worker"], *evidence["api"]]
    if any(item.get("service") != "bound" for item in probes):
        return "unverified"
    results = {(item.get("dnsProbe"), item.get("clusterIPProbe")) for item in probes}
    if results == {("accepting", "accepting")}:
        return "reachable"
    if results == {("no_response", "no_response")}:
        return "unreachable"
    return "unverified"


def check_target_network(provision, primary, pod, *, observe_only=False, legacy_pods=()):
    targets = active_database_targets(provision, primary)
    counts = dict.fromkeys(("admitted", "externalIngress", "platformPolicyMissing", "platformPolicyStale",
                           "policyIdentityConflict", "clusterIdentityMismatch", "clusterUnavailable"), 0)
    probe = None
    external_probes = []
    external_parity = dict.fromkeys(("reachable", "unreachable", "unverified"), 0)
    for target in targets:
        namespace, cluster = (target[key] for key in ("namespace", "cluster"))
        workloads = json.loads(provision.kube("get", "--raw",
            f"/apis/postgresql.cnpg.io/v1/namespaces/{namespace}/clusters"))["items"]
        workload = next((item for item in workloads if item["metadata"]["name"] == cluster), None)
        if (workload is None or workload["metadata"].get("deletionTimestamp")
                or workload["status"].get("readyInstances", 0) < 1):
            counts["clusterUnavailable"] += 1
            continue
        labels = workload["metadata"].get("labels", {})
        required_labels = {"app.kubernetes.io/managed-by": "fugue", "fugue.pro/backing-service-id": target["id"],
                           "fugue.pro/tenant-id": target["tenant"], "fugue.pro/project-id": target["project"],
                           "fugue.pro/owner-app-id": target["ownerApp"]}
        if any(labels.get(key, "") != value for key, value in required_labels.items()):
            counts["clusterIdentityMismatch"] += 1
            continue
        policies = json.loads(provision.kube("get", "--raw",
            f"/apis/networking.k8s.io/v1/namespaces/{namespace}/networkpolicies"))["items"]
        platform_name = "fugue-pg-ingress-" + cluster
        platform = next((p for p in policies if p["metadata"]["name"] == platform_name), None)
        external = [p for p in policies if p["metadata"]["name"] != platform_name
                    and p["spec"]["podSelector"].get("matchLabels", {}).get("cnpg.io/cluster") == cluster
                    and (not p["spec"].get("policyTypes") or "Ingress" in p["spec"]["policyTypes"])]
        if platform and platform["metadata"].get("labels", {}).get("network.fugue.dev/postgres-service-id") != target["id"]:
            counts["policyIdentityConflict"] += 1
            continue
        candidates = external if external else [platform] if platform else []
        if not any(policy_allows_worker(policy, cluster, provision.config["namespace"]) for policy in candidates):
            reason = "externalIngress" if external else "platformPolicyStale" if platform else "platformPolicyMissing"
            counts[reason] += 1
            if reason == "externalIngress" and legacy_pods:
                external_probe = {"policyWriters": external_policy_provenance(external),
                                  "policyCount": len(external),
                                  "worker": probe_target(provision, pod, target),
                                  "api": [probe_target(provision, name, target, "api") for name, _ in legacy_pods]}
                parity = external_policy_parity(external_probe, len(legacy_pods))
                external_parity[parity] += 1
                external_probes.append({**external_probe, "parity": parity})
            continue
        counts["admitted"] += 1
        if probe is None:
            probe = probe_target(provision, pod, target)
    reached = probe is not None and probe.get("dnsProbe") == probe.get("clusterIPProbe") == "accepting"
    report = {"managedPostgresPolicies": counts["admitted"], "workerReachabilityProbes": int(reached),
              "networkProbe": probe, "networkPolicyCounts": counts}
    if external_probes:
        report["externalPolicyProbes"] = external_probes
        report["externalPolicyParity"] = external_parity
    # Preserve operator-managed policies. Admit only when every legacy API
    # replica and the worker agree at both entry points for each such target.
    blocked = (len(targets) - counts["admitted"] - counts["clusterUnavailable"]
               - external_parity["reachable"] - external_parity["unreachable"])
    if not observe_only and (blocked or not reached):
        raise ProvisionError(f"managed PostgreSQL reachability check failed: {json.dumps(report, sort_keys=True)}")
    return report


def wait_for_active_poll(provision, worker, primary, state, *, after_poll=0, attempts=16):
    live = verify_workload(provision, worker, verify_template=verify_template)
    pod, uid = live[2][0]
    lkg_revision, lkg_image = checked_rollback(provision, "database-import-worker", worker,
                                               verify_template=verify_template)
    for attempt in range(attempts):
        metrics = read_worker_metrics(provision, pod)
        last_poll = queue_poll_time(metrics)
        if last_poll is not None:
            metrics.remove(f"{QUEUE_POLL_METRIC} {last_poll}")
        fresh_poll = (last_poll is not None and last_poll > max(state["transferUnix"], after_poll)
                      and -3 <= time.time() - last_poll <= 20)
        if metrics == ACTIVE_METRICS and fresh_poll:
            if (provision.find_primary() != primary or read_active_boundary(provision, primary) != state
                    or verify_workload(provision, worker, verify_template=verify_template) != live):
                raise ProvisionError("database import worker or primary changed during confirmation")
            return {**state, "worker": worker, "workerPod": pod, "workerPodUID": uid,
                    "workerRollback": {"revision": lkg_revision, "image": lkg_image},
                    "lastQueuePoll": last_poll, "writerTransferred": True}
        if attempt + 1 < attempts:
            time.sleep(4)
    raise ProvisionError("no fresh active worker poll; check the durable owner before retrying")


def verify_released_worker(provision, worker):
    primary = provision.find_primary()
    state = read_active_boundary(provision, primary)
    if state is not None:
        return wait_for_active_poll(provision, worker, primary, state)
    standby = verify_standby(provision, worker)
    standby["lastQueuePoll"] = wait_for_standby_poll(provision, worker, standby)
    return standby


def observe_network(provision, worker, floor):
    report = observe_handoff(provision, worker, floor)
    standby = report["standby"]
    network = check_target_network(provision, tuple(standby["primary"]), standby["pods"][0][0], observe_only=True,
                                   legacy_pods=report["runtimes"]["api"]["live"]["pods"])
    if observe_handoff(provision, worker, floor) != report:
        raise ProvisionError("the standby evidence changed during the network observation")
    return {**report, "network": network}


def apply(provision, worker, floor, worker_rollback, controller_network_floor, *, record_boundary=None):
    primary = provision.find_primary()
    lkg_revision, _ = checked_rollback(provision, "database-import-worker", worker, verify_template=verify_template)
    if lkg_revision != worker_rollback:
        raise ProvisionError("worker rollback differs from the rehearsed release")
    active = read_active_boundary(provision, primary)
    if active is None:
        standby = observe_handoff(provision, worker, floor)
        check_runtime_boundaries(standby["runtimes"], standby["registryGC"])
        check_controller_network_rollback(standby["runtimes"], controller_network_floor)
        db = standby["database"]
        if (db["runtimeRoleRestricted"] is not True or db["queueOwner"] != db["runtimeRole"]
                or db["metadataOwner"] != db["runtimeRole"] or db["hasRunningImport"]):
            raise ProvisionError("legacy import execution has not drained or its runtime identity changed")
        if tuple(standby["standby"]["primary"]) != primary:
            raise ProvisionError("database primary changed during admission")
        pod = standby["standby"]["pods"][0][0]
        poll = queue_poll_time(read_worker_metrics(provision, pod))
        if poll is None or not -3 <= time.time() - poll <= 20:
            raise ProvisionError("the standby worker is not polling its queue")
        check_target_network(provision, primary, pod, legacy_pods=standby["runtimes"]["api"]["live"]["pods"])
        uid, _ = provision.credential(provision.get("secret", provision.config["secret"]))
        if (provision.find_primary() != primary
                or verify_workload(provision, worker, verify_template=verify_template)[2] != standby["standby"]["pods"]
                or observe_runtimes(provision, floor) != standby["runtimes"]
                or observe_registry_gc(provision) != standby["registryGC"]):
            raise ProvisionError("a verified workload or database primary changed before activation")
        try:
            provision.sql(primary[0], activation_sql(provision, uid), busy_messages=LOCK_MESSAGES)
        except ProvisionLockBusy as err:
            raise ProvisionError("database import transfer waited for in-flight activity; retry after it drains") from err
        active = read_active_boundary(provision, primary)
        if active is None:
            raise ProvisionError("database import transfer did not persist")
    if record_boundary is not None:
        record_boundary.write_text(json.dumps({**active, "worker": worker, "writerTransferred": True}, sort_keys=True) + "\n")
    runtimes = observe_runtimes(provision, floor)
    check_runtime_boundaries(runtimes, observe_registry_gc(provision))
    check_controller_network_rollback(runtimes, controller_network_floor)
    verified = wait_for_active_poll(provision, worker, primary, active)
    network = check_target_network(provision, primary, verified["workerPod"], legacy_pods=runtimes["api"]["live"]["pods"])
    if observe_runtimes(provision, floor) != runtimes:
        raise ProvisionError("a verified runtime changed during the active import network comparison")
    return {**verified, **network}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("worker_receipt", type=Path)
    parser.add_argument("worker_revision")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--apply", nargs=3, metavar=("SCHEMA_REPLAY_FLOOR", "WORKER_ROLLBACK", "CONTROLLER_NETWORK_FLOOR"))
    mode.add_argument("--verify-release", action="store_true")
    mode.add_argument("--observe-network", metavar="SCHEMA_REPLAY_FLOOR")
    parser.add_argument("--boundary-receipt", type=Path)
    args = parser.parse_args()
    try:
        provision = ImportProvision(json.loads(args.database.read_text()))
        worker = component_from_receipt(json.loads(args.worker_receipt.read_text()), args.worker_revision)
        if args.apply is not None:
            if not all(matches(value, COMMIT) for value in args.apply):
                raise ProvisionError("invalid import rollback declaration")
            result = apply(provision, worker, *args.apply, record_boundary=args.boundary_receipt)
        else:
            if args.boundary_receipt is not None:
                raise ProvisionError("boundary receipts require a database import transfer")
            result = (observe_network(provision, worker, args.observe_network) if args.observe_network
                      else verify_released_worker(provision, worker))
        print(json.dumps(result, sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"database import transfer stopped: {err}\n")
    except (AttributeError, KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError):
        parser.exit(1, "database import transfer stopped on missing or malformed evidence\n")


if __name__ == "__main__":
    main()
