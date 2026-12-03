"""Observe freshness and ownership of the production Passive ASN inputs."""

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from scripts.provision_observation_worker_database import Provision, ProvisionError
from scripts.verify_observation_writer_handoff import COMMIT, matches, verify_workload
from scripts.verify_observation_rollback_floor import DIGEST


SCHEMA = "fugue.passive-asn-input-observation/v1"
DEPLOYMENT = "fugue-fugue-controller"
REPOSITORY = "ghcr.io/yym68686/fugue-controller"
CERTIFICATE_API = "certificates.k8s.io/v1beta1"


def load_release(raw):
    if (not isinstance(raw, dict) or raw.keys() != {"schema", "revision", "imageDigest", "request"}
            or raw["schema"] != SCHEMA or not matches(raw["revision"], COMMIT)
            or not matches(raw["imageDigest"], DIGEST)
            or type(raw["request"]) is not int or raw["request"] < 1):
        raise ProvisionError("invalid Passive ASN observation declaration")
    return {"deployment": DEPLOYMENT, "container": "controller", "replicas": 2,
            "revision": raw["revision"], "image": REPOSITORY + "@" + raw["imageDigest"]}


def check_enabled(template, workload):
    container, = [c for c in template["spec"]["containers"] if c["name"] == workload["container"]]
    for name in ("FUGUE_CONTROLLER_LEADER_ELECTION_ENABLED", "FUGUE_CONTROLLER_PASSIVE_ASN_INPUT_PUBLISHER"):
        if [v for v in container.get("env", []) if v["name"] == name] != [{"name": name, "value": "true"}]:
            raise ProvisionError("Controller input publisher or leader election is not enabled")


def observe_workload(provision, workload):
    live = verify_workload(provision, workload, verify_template=check_enabled)
    digest = workload["image"].split("@", 1)[1]
    for name, uid in live[2]:
        pod = provision.get("pod", name)
        container, = [c for c in pod["status"]["containerStatuses"] if c["name"] == workload["container"]]
        image = container.get("imageID", "")
        for prefix in ("docker-pullable://", "containerd://", "docker://"):
            if image.startswith(prefix):
                image = image[len(prefix):]
                break
        if (pod["metadata"]["uid"] != uid or pod["metadata"].get("deletionTimestamp")
                or container.get("ready") is not True or image not in (digest, workload["image"])):
            raise ProvisionError("Controller Pod runtime image did not match")
    lease = provision.get("lease", DEPLOYMENT)
    holder = lease["spec"]["holderIdentity"]
    renewed = datetime.fromisoformat(lease["spec"]["renewTime"].replace("Z", "+00:00"))
    age = (datetime.now(timezone.utc) - renewed).total_seconds()
    duration = lease["spec"]["leaseDurationSeconds"]
    if (lease["metadata"].get("deletionTimestamp") or holder not in dict(live[2])
            or type(duration) is not int or not 0 < duration <= 60 or not -2 <= age <= duration):
        raise ProvisionError("Controller lease holder is not one of the verified Pods")
    return live, (lease["metadata"]["uid"], holder, lease["spec"]["leaseTransitions"]), renewed


def observe_database(provision, primary):
    text = provision.sql(primary, f"""
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout = '3s';
{provision.identity_sql()}
WITH route_authority AS (
  SELECT generation, state_json->>'route_authority' AS mode
  FROM public.fugue_edge_activation
  WHERE singleton AND generation > 0
    AND state_json->>'route_authority' IN ('legacy', 'active-epoch')
), projection AS (
  SELECT i.observed_at FROM fugue_passive_asn.route_inventory i
  JOIN route_authority a ON a.generation = i.activation_generation AND a.mode = 'active-epoch'
  WHERE i.singleton
  UNION ALL
  SELECT i.observed_at FROM fugue_passive_asn.legacy_route_inventory i
  JOIN route_authority a ON a.generation = i.activation_generation AND a.mode = 'legacy'
  WHERE i.singleton
)
SELECT json_build_object(
  'owner', fugue_passive_asn.owner_v1(),
  'routeAuthority', (SELECT mode FROM route_authority),
  'routeGeneration', (SELECT generation FROM route_authority),
  'mappingAuthorityPresent', EXISTS (SELECT FROM public.fugue_platform_artifact_releases
     WHERE artifact_kind = 'policy_snapshot' AND scope_key = 'platform-config-producer'
       AND release_channel = 'shadow' AND status = 'active'),
  'inventory', (SELECT extract(epoch FROM observed_at)::bigint FROM projection),
  'mapping', (SELECT extract(epoch FROM observed_at)::bigint FROM fugue_passive_asn.client_mapping),
  'inventoryFresh', EXISTS (SELECT FROM fugue_passive_asn.route_inventory_v1()),
  'mappingFresh', EXISTS (SELECT FROM fugue_passive_asn.client_mapping_v1())
);
COMMIT;
""")
    identity, raw = text.splitlines()
    value = json.loads(raw)
    if identity != "1":
        raise ProvisionError("database system identity did not match")
    issues = []
    if value["owner"] != "api":
        issues.append("ownership is not API")
    valid_route = (value["routeAuthority"] in ("active-epoch", "legacy")
                   and type(value["routeGeneration"]) is int and value["routeGeneration"] > 0)
    for name, has_authority in (("inventory", valid_route), ("mapping", value["mappingAuthorityPresent"] is True)):
        if not has_authority:
            issues.append(f"{name} source authority absent")
        if value[name] is None:
            issues.append(f"{name} projection absent")
        elif type(value[name]) is not int or value[name] <= 0 or value[name + "Fresh"] is not True:
            issues.append(f"{name} projection stale or authority binding invalid")
    if issues:
        raise ProvisionError("; ".join(issues))
    return value


def certificate_api_discovery(provision):
    """Discovery is informational: it does not prove a feature gate or signer works."""
    try:
        groups = json.loads(provision.kube("get", "--raw", "/apis"))
        if groups["kind"] != "APIGroupList":
            return "unknown"
        advertised = any(
            version["groupVersion"] == CERTIFICATE_API
            for group in groups["groups"] if group["name"] == "certificates.k8s.io"
            for version in group["versions"]
        )
        if not advertised:
            return "not-advertised"
        resources = json.loads(provision.kube("get", "--raw", "/apis/" + CERTIFICATE_API))
        if resources["kind"] != "APIResourceList" or resources["groupVersion"] != CERTIFICATE_API:
            return "unknown"
        entry = [resource for resource in resources["resources"] if resource["name"] == "podcertificaterequests"]
        if not entry:
            return "not-advertised"
        if (len(entry) != 1 or entry[0]["kind"] != "PodCertificateRequest"
                or entry[0]["namespaced"] is not True or "create" not in entry[0]["verbs"]):
            return "unknown"
        return "advertised"
    except (ProvisionError, KeyError, TypeError, ValueError):
        return "unknown"


def verify(provision, workload, wait=time.sleep):
    live, lease, first_renewal = observe_workload(provision, workload)
    primary = provision.find_primary()
    first = observe_database(provision, primary[0])
    wait(24)  # Each publisher ticks every 15 seconds with a 5-second query budget.
    last = observe_database(provision, primary[0])
    last_live, last_lease, last_renewal = observe_workload(provision, workload)
    if (provision.find_primary() != primary or (last_live, last_lease) != (live, lease)
            or last_renewal <= first_renewal):
        raise ProvisionError("Controller or primary identity changed or the Controller lease stalled")
    if any(last[key] != first[key] for key in ("routeAuthority", "routeGeneration")):
        raise ProvisionError("route authority or generation changed between samples")
    if any(last[key] <= first[key] for key in ("inventory", "mapping")):
        raise ProvisionError("the projections did not both advance")
    return {"schema": SCHEMA, "controller": workload, "generation": live[1],
            "readyPods": len(live[2]), "owner": last["owner"],
            "routeAuthority": last["routeAuthority"], "routeGeneration": last["routeGeneration"],
            "inventoryObservedAtUnix": last["inventory"], "mappingObservedAtUnix": last["mapping"],
            "podCertificateRequestDiscovery": certificate_api_discovery(provision)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("observation", type=Path)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--database", type=Path)
    mode.add_argument("--validate", action="store_true")
    args = parser.parse_args()
    try:
        workload = load_release(json.loads(args.observation.read_text()))
        if not args.validate:
            provision = Provision(json.loads(args.database.read_text()))
            print(json.dumps(verify(provision, workload), sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"Passive ASN input observation refused: {err}\n")
    except (KeyError, TypeError, ValueError, OSError, AttributeError):
        parser.exit(1, "Passive ASN input observation received missing or malformed evidence\n")


if __name__ == "__main__":
    main()
