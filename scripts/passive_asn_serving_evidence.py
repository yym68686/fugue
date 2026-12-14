"""Read exact selected Pod identities for a reviewed production Service set."""

from contextlib import contextmanager
from dataclasses import dataclass
from ipaddress import ip_address
import json
import time
from typing import NamedTuple

from scripts import reconcile_dns_transport as dns_transport
from scripts import reconcile_front_probe_transport as transport
from scripts import stage_front_serving_transport as front_stage
from scripts.passive_asn_inventory_access import valid_node
from scripts.provision_observation_worker_database import NAME, UID, ProvisionError
from scripts.verify_observation_writer_handoff import COMMIT, IMAGE, controlled_by, matches


COMPARISON_REFERENCE_MAX_AGE_SECONDS = 6 * 60 + 24
BACKEND_CONTAINERS = {"front": "edge-front", "dns": "dns"}


class AdmissionGap(ProvisionError):
    """The serving authorities resolved, but their diagnostic bindings did not."""

    def __init__(self, message, targets=()):
        super().__init__(message)
        self.targets = tuple(targets)


@dataclass(frozen=True)
class Target:
    role: str
    service: str
    service_uid: str
    workload_uid: str
    node: str
    group: str = ""
    container: str = ""
    image: str = ""
    service_version: str = ""


class ServingPod(NamedTuple):
    service_uid: str
    service_version: str
    pod_uid: str
    pod_version: str
    slice_ids: tuple
    workload_uid: str


def current_reference(provision, primary, now):
    """Read only the committed reference time, never the classifier digests."""
    records = provision.sql(primary, f"""
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout = '3s';
{provision.identity_sql()}
WITH witness AS MATERIALIZED (SELECT fugue_passive_asn.classification_witness_v1() AS doc)
SELECT floor(extract(epoch FROM (doc->>'observed_at')::timestamptz))::bigint
FROM witness
WHERE doc->'meaningful' = 'true'::jsonb AND fugue_passive_asn.owner_v1() = 'api';
COMMIT;
""").splitlines()
    if (len(records) != 2 or records[0] != "1" or len(records[1]) > 12
            or not records[1].isascii() or not records[1].isdecimal()):
        raise ProvisionError("no meaningful incumbent Passive ASN reference")
    reference = int(records[1])
    if reference <= 0 or not -5 <= now - reference <= COMPARISON_REFERENCE_MAX_AGE_SECONDS:
        raise ProvisionError("incumbent Passive ASN reference is stale")
    return reference


@contextmanager
def stable_reference(provision, clock=time.time):
    primary = provision.find_primary()
    reference = current_reference(provision, primary[0], int(clock()))
    yield primary[0], reference
    if provision.find_primary() != primary or current_reference(provision, primary[0], int(clock())) != reference:
        raise ProvisionError("Passive ASN primary or reference changed during fleet preflight")


def ready_fleet(provision, backends, *, approved_dns_nodes, clock=time.time):
    """Resolve the selected Pods against one stable committed reference."""
    with stable_reference(provision, clock) as (primary, reference):
        fleet = discover(provision, primary, reference, backends, approved_dns_nodes=approved_dns_nodes)
    return reference, fleet


def verify_ready_fleet(provision, backends, *, approved_dns_nodes, clock=time.time):
    reference, fleet = ready_fleet(provision, backends, approved_dns_nodes=approved_dns_nodes, clock=clock)
    return {"referenceAt": reference, "fronts": len(fleet["front"]), "dns": len(fleet["dns"])}


def authority_snapshot(provision, primary, reference_at):
    """Resolve candidate nodes from the current verified inputs, never the standby fleet."""
    if type(reference_at) is not int or reference_at <= 0:
        raise ProvisionError("Passive ASN comparison reference is invalid")
    lines = provision.sql(primary, f"""
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout = '3s';
{provision.identity_sql()}
WITH witness AS MATERIALIZED (
 SELECT (fugue_passive_asn.classification_witness_v1()->>'observed_at')::timestamptz AS observed_at
)
SELECT json_build_object(
  'front', (SELECT coalesce(json_agg(json_build_object('id', n->>'id',
        'edge_group_id', n->>'edge_group_id', 'public_ipv4', n->>'public_ipv4',
        'public_ipv6', n->>'public_ipv6') ORDER BY n->>'id'), '[]'::json)
    FROM fugue_passive_asn.route_inventory_v1() AS i, jsonb_array_elements(i.nodes) AS n
    WHERE n->>'healthy' = 'true' AND n->>'draining' = 'false'
      AND coalesce(n->>'route_bundle_version', '') <> ''
      AND (coalesce(n->>'public_ipv4', '') <> '' OR coalesce(n->>'public_ipv6', '') <> '')
      AND greatest((n->>'last_seen_at')::timestamptz, (n->>'last_heartbeat_at')::timestamptz)
          >= (SELECT observed_at FROM witness) - interval '90 seconds'),
  'dns', (SELECT coalesce(json_agg(p->>'node_id' ORDER BY p->>'node_id'), '[]'::json)
    FROM fugue_passive_asn.client_mapping_v1() AS m, jsonb_array_elements(m.policies) AS p),
  'reference', (SELECT observed_at >= to_timestamp({reference_at})
                   AND observed_at < to_timestamp({reference_at} + 1) FROM witness),
  'ready', EXISTS (SELECT FROM fugue_passive_asn.route_inventory_v1())
           AND EXISTS (SELECT FROM fugue_passive_asn.client_mapping_v1())
           AND fugue_passive_asn.owner_v1() = 'api'
);
COMMIT;
""").splitlines()
    if len(lines) != 2 or lines[0] != "1" or len(lines[1]) > 131_072:
        raise ProvisionError("Passive ASN authority snapshot is missing or outside its bound")
    parsed = json.loads(lines[1])
    if parsed.get("ready") is not True or parsed.get("reference") is not True:
        raise ProvisionError("Passive ASN authority or comparison reference changed")
    fronts, dns = parsed["front"], parsed["dns"]
    if (not isinstance(fronts, list) or not 1 <= len(fronts) <= 32
            or not isinstance(dns, list) or not 1 <= len(dns) <= 8
            or not all(valid_node(node) for node in dns)
            or any(not isinstance(row, dict) or not valid_node(row.get("id"))
                   or not isinstance(row.get("edge_group_id"), str) or not row["edge_group_id"] for row in fronts)
            or len(set(dns)) != len(dns) or len({r["id"] for r in fronts}) != len(fronts)):
        raise ProvisionError("Passive ASN authority has incomplete or ambiguous candidates")
    return fronts, dns


def select_transport(services, role, addresses):
    """Select the unique published listener for this role and node."""
    addresses = set(addresses)
    if not addresses:
        raise ProvisionError("Passive ASN serving candidate has no public address")
    candidates = []
    for service in services:
        spec, meta = service["spec"], service["metadata"]
        if addresses.isdisjoint(spec.get("externalIPs") or ()):
            continue
        labels, annotations = meta.get("labels", {}), meta.get("annotations", {})
        ports = spec.get("ports", [])
        if role == "front":
            if not any(p["port"] == 443 and p.get("protocol") == "TCP" for p in ports):
                continue
            manager = front_stage.MANAGER
            projected = transport.service_projection(spec)
            if annotations.get("transport.fugue.dev/phase") != "serving":
                raise ProvisionError("Passive ASN Front transport is not serving")
        else:
            manager = dns_transport.MANAGER
            if labels.get("app.kubernetes.io/managed-by") != manager or not any(p["port"] == 53 for p in ports):
                continue
            projected = transport.service_projection(spec, probe=True)
            if (len(spec.get("externalIPs", [])) != 1 or len(ports) != 2 or
                    {p.get("protocol") for p in ports if p["port"] == 53} != {"TCP", "UDP"}
                    or spec.get("internalTrafficPolicy") != "Local"):
                raise ProvisionError("Passive ASN DNS transport is outside the node-local contract")
        gen = annotations.get("transport.fugue.dev/generation", "")
        if (meta.get("deletionTimestamp") or labels.get("app.kubernetes.io/managed-by") != manager
                or not isinstance(gen, str) or len(gen) > 19 or not gen.isascii() or not gen.isdecimal()
                or not 0 < int(gen) < 2**63
                or spec.get("type") != "ClusterIP" or spec.get("externalTrafficPolicy") != "Local"
                or spec.get("publishNotReadyAddresses") or not spec.get("selector")
                or annotations.get("transport.fugue.dev/digest") != transport.digest(projected)):
            raise ProvisionError("Passive ASN serving transport differs from its published declaration")
        candidates.append(service)
    if len(candidates) != 1:
        raise ProvisionError("Passive ASN serving transport is missing or ambiguous")
    return candidates[0]


def resolve_targets(provision, primary, reference_at, backends, *, approved_dns_nodes):
    """Bind independently observed serving endpoints to the already admitted fleet."""
    fronts, dns = authority_snapshot(provision, primary, reference_at)
    if (type(approved_dns_nodes) not in (list, tuple) or not 1 <= len(approved_dns_nodes) <= 8
            or not all(map(valid_node, approved_dns_nodes)) or len(dns) != len(approved_dns_nodes)
            or set(dns) != set(approved_dns_nodes)):
        raise ProvisionError("signed DNS mapping differs from the Worker inventory grant")
    listing = json.loads(provision.kube("get", "services", "-o", "json"))
    services = listing["items"]
    if (listing.get("metadata", {}).get("continue") or not isinstance(services, list)
            or not 1 <= len(services) <= 512):
        raise ProvisionError("Passive ASN Service inventory is incomplete or outside its bound")
    targets, admission_gaps = [], []

    def select(role, node, addresses, group=""):
        service = select_transport(services, role, addresses)
        meta = service["metadata"]
        # Only bounded, canonical object names from this namespace may appear
        # in release logs. Don't expose selectors, addresses or credentials.
        if (meta.get("namespace") != provision.config["namespace"]
                or not matches(meta.get("name"), NAME) or not matches(meta.get("uid"), UID)):
            raise ProvisionError("Passive ASN serving transport has an invalid identity")
        selector = service["spec"]["selector"]
        admitted = [binding for binding, labels in backends if binding["role"] == role
                    and (not group or selector.get("fugue.io/edge-group-id", group) == group)
                    and all(labels["matchLabels"].get(k, v) == v for k, v in selector.items())
                    and labels["matchLabels"]["app.kubernetes.io/component"] == selector.get("app.kubernetes.io/component")]
        if len(admitted) != 1:
            admission_gaps.append((Target(role, meta["name"], meta["uid"], "", node, group,
                                          service_version=meta["resourceVersion"]), len(admitted)))
            return
        target = admitted[0]
        targets.append(Target(role, meta["name"], meta["uid"], target["uid"], node, group,
                              target["container"], target["image"], meta["resourceVersion"]))

    for row in fronts:
        select("front", row["id"], [row[k] for k in ("public_ipv4", "public_ipv6") if row.get(k)], row["edge_group_id"])
    for name in dns:
        node = json.loads(provision.kube("get", "node", name, "-o", "json"))
        if node["metadata"]["name"] != name or node["metadata"].get("deletionTimestamp"):
            raise ProvisionError("Passive ASN DNS Node changed")
        select("dns", name, [row["address"] for row in node["status"].get("addresses", [])])
    return targets, sorted(admission_gaps, key=lambda row: (row[0].role, row[0].service))


def discover(provision, primary, reference_at, backends, *, approved_dns_nodes):
    targets, gaps = resolve_targets(provision, primary, reference_at, backends, approved_dns_nodes=approved_dns_nodes)
    if gaps:
        missing = [(target, "ambiguous admission" if count else "no admission") for target, count in gaps]
        gaps = ", ".join(f"{target.role}/{target.service} ({reason})" for target, reason in missing)
        raise AdmissionGap("Passive ASN serving Services do not select a uniquely admitted backend: " + gaps, missing)
    return observe(provision, targets)


def selected_pod(provision, target):
    namespace = provision.config["namespace"]

    def metadata(obj, expected_name=None, expected_uid=None):
        meta = obj["metadata"]
        if (meta.get("namespace") != namespace or meta.get("deletionTimestamp")
                or not matches(meta.get("name"), NAME) or not matches(meta.get("uid"), UID)
                or not meta.get("resourceVersion") or (expected_name is not None and meta["name"] != expected_name)
                or (expected_uid is not None and meta["uid"] != expected_uid)):
            raise ProvisionError("Passive ASN serving identity changed")
        return meta

    svc = provision.get("service", target.service)
    svc_meta = metadata(svc, target.service, target.service_uid)
    selector = svc["spec"].get("selector")
    if not selector or target.service_version and svc_meta["resourceVersion"] != target.service_version:
        raise ProvisionError("Passive ASN serving Service selection changed")
    listing = json.loads(provision.kube("get", "endpointslices", "-l", "kubernetes.io/service-name=" + target.service,
                                      "-o", "json"))
    slices = listing.get("items")
    if listing.get("metadata", {}).get("continue") or not isinstance(slices, list) or not 1 <= len(slices) <= 2:
        raise ProvisionError("Passive ASN serving EndpointSlice inventory is ambiguous")
    pod_reference = None
    slice_ids = []
    addresses = set()
    families = set()
    for slice_ in slices:
        meta = metadata(slice_)
        endpoints = slice_.get("endpoints")
        family = slice_.get("addressType")
        if (meta.get("labels", {}).get("kubernetes.io/service-name") != target.service
                or not controlled_by(slice_, "Service", target.service_uid)
                or family not in {"IPv4", "IPv6"} or family in families
                or not isinstance(endpoints, list) or len(endpoints) != 1):
            raise ProvisionError("Passive ASN serving EndpointSlice is not uniquely selected")
        families.add(family)
        ep = endpoints[0]
        ref = ep["targetRef"]
        if (ref.get("kind") != "Pod" or ref.get("namespace") != namespace or ep.get("nodeName") != target.node
                or ep.get("conditions") != {"ready": True, "serving": True, "terminating": False}
                or not matches(ref.get("name"), NAME) or not matches(ref.get("uid"), UID)
                or not isinstance(ep.get("addresses"), list) or len(ep["addresses"]) != 1):
            raise ProvisionError("Passive ASN Service does not point to a ready local serving Pod")
        address = ip_address(ep["addresses"][0])
        if family != f"IPv{address.version}" or pod_reference not in (None, (ref["name"], ref["uid"])):
            raise ProvisionError("Passive ASN Service selects different Pods across address families")
        addresses.add(address)
        pod_reference = (ref["name"], ref["uid"])
        slice_ids.append((meta["uid"], meta["resourceVersion"]))

    pod = provision.get("pod", pod_reference[0])
    meta = metadata(pod, *pod_reference)
    state, spec = pod["status"], pod["spec"]
    pod_addresses = {ip_address(addr["ip"]) for addr in state.get("podIPs", [])}
    pod_addresses.add(ip_address(state["podIP"]))
    ready = any(condition.get("type") == "Ready" and condition.get("status") == "True"
                for condition in state.get("conditions", []))
    if (spec.get("nodeName") != target.node or spec.get("hostNetwork") or not ready
            or (target.group and meta.get("labels", {}).get("fugue.io/edge-group-id") != target.group)
            or state.get("phase") != "Running" or not addresses <= pod_addresses
            or any(meta.get("labels", {}).get(key) != value for key, value in selector.items())):
        raise ProvisionError("Passive ASN serving Pod does not match the reviewed workload")
    return svc_meta, pod, tuple(sorted(slice_ids))


def active_image(pod, name):
    images = [c.get("image") for c in pod["spec"].get("containers", []) if c["name"] == name]
    processes = [c for c in pod["status"].get("containerStatuses", []) if c["name"] == name]
    if (len(images) != 1 or not matches(images[0], IMAGE) or len(processes) != 1
            or processes[0].get("ready") is not True or not processes[0].get("containerID")
            or processes[0].get("state", {}).get("running") is None
            or processes[0].get("imageID", "").removeprefix("docker-pullable://") != images[0]):
        return None
    return images[0]


def observe_admission_gap(provision, target):
    """Identify the selected process without treating it as admitted."""
    service, pod, slices = selected_pod(provision, target)
    pod_meta = pod["metadata"]
    owners = [ref for ref in pod_meta.get("ownerReferences", []) if ref.get("controller") is True]
    if (len(owners) != 1 or owners[0].get("kind") != "DaemonSet" or owners[0].get("apiVersion") != "apps/v1"
            or not matches(owners[0].get("uid"), UID) or not matches(owners[0].get("name"), NAME)):
        raise ProvisionError("Passive ASN serving Pod has no exact DaemonSet owner")
    owner = owners[0]
    workload = provision.get("daemonset", owner["name"])
    meta = workload["metadata"]
    generation = meta.get("generation")
    if (meta.get("namespace") != provision.config["namespace"] or meta.get("name") != owner["name"]
            or meta.get("uid") != owner["uid"] or meta.get("deletionTimestamp")
            or type(generation) is not int or generation < 1
            or workload["status"].get("observedGeneration") != generation):
        raise ProvisionError("Passive ASN serving DaemonSet identity changed")
    container = BACKEND_CONTAINERS[target.role]
    image = active_image(pod, container)
    if image is None:
        raise ProvisionError("Passive ASN serving container is not running the pinned image")
    template = workload["spec"]["template"]
    if [c.get("image") for c in template["spec"]["containers"] if c["name"] == container] != [image]:
        raise ProvisionError("Passive ASN serving DaemonSet image differs from the selected Pod")
    annotations = pod_meta.get("annotations", {})
    template_annotations = template["metadata"].get("annotations", {})
    revisions = {}
    for key, annotation in (("ociRevision", "fugue.pro/oci-revision"),
                            ("configRevision", "fugue.pro/production-config-sha")):
        if annotations.get(annotation) != template_annotations.get(annotation):
            raise ProvisionError("Passive ASN serving DaemonSet revision differs from the selected Pod")
        if matches(annotations.get(annotation), COMMIT):
            revisions[key] = annotations[annotation]
    return {
        "role": target.role, "service": target.service, "serviceUID": service["uid"],
        "serviceResourceVersion": service["resourceVersion"],
        "transportGeneration": int(service["annotations"]["transport.fugue.dev/generation"]),
        "daemonSet": meta["name"], "daemonSetUID": meta["uid"],
        "daemonSetGeneration": generation, "pod": pod_meta["name"], "podUID": pod_meta["uid"],
        "image": image, "diagnosticRenewerPresent": any(
            c["name"] == "diagnostic-renewer" for c in pod["spec"]["containers"]),
        "podResourceVersion": pod_meta["resourceVersion"], "endpointSliceVersions": slices, **revisions,
    }


def observe(provision, targets):
    """Snapshot active transport Services, never infer them from dormant workloads.

    The release supplies the complete target set from the current route and
    DNS mapping authorities. This function checks endpoint selection, not the
    authorities or mTLS reads, and does not have a mutation path.
    """
    if (not isinstance(targets, (tuple, list)) or not 2 <= len(targets) <= 40
            or any(not isinstance(row, Target) or row.role not in {"front", "dns"}
                   or not matches(row.service, NAME) or not matches(row.service_uid, UID)
                   or not matches(row.workload_uid, UID) or not valid_node(row.node) for row in targets)
            or len({row.service for row in targets}) != len(targets)
            or len({row.service_uid for row in targets}) != len(targets)):
        raise ProvisionError("invalid Passive ASN serving Service set")
    snapshots = {"front": [], "dns": []}
    pods = set()
    for target in targets:
        svc_meta, pod, slice_ids = selected_pod(provision, target)
        meta = pod["metadata"]
        if meta["uid"] in pods or not controlled_by(pod, "DaemonSet", target.workload_uid):
            raise ProvisionError("Passive ASN serving Pod does not match the reviewed workload")
        if target.container and active_image(pod, target.container) != target.image:
            raise ProvisionError("Passive ASN serving container is not running the admitted image")
        pods.add(meta["uid"])
        snapshots[target.role].append(ServingPod(svc_meta["uid"], svc_meta["resourceVersion"], meta["uid"],
                                                 meta["resourceVersion"], slice_ids, target.workload_uid))
    if not 1 <= len(snapshots["front"]) <= 32 or not 1 <= len(snapshots["dns"]) <= 8:
        raise ProvisionError("Passive ASN serving fleet is incomplete or outside bounds")
    return {role: tuple(sorted(rows)) for role, rows in snapshots.items()}
