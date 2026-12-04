"""Read exact selected Pod identities for a reviewed production Service set."""

from dataclasses import dataclass
from ipaddress import ip_address
import json

from scripts.passive_asn_inventory_access import valid_node
from scripts.provision_observation_worker_database import NAME, UID, ProvisionError
from scripts.verify_observation_writer_handoff import controlled_by, matches


@dataclass(frozen=True)
class Target:
    role: str
    service: str
    service_uid: str
    workload_uid: str
    node: str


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
    namespace = provision.config["namespace"]
    snapshots = {"front": [], "dns": []}
    pods = set()

    def metadata(obj, expected_name=None, expected_uid=None):
        meta = obj["metadata"]
        if (meta.get("namespace") != namespace or meta.get("deletionTimestamp")
                or not matches(meta.get("name"), NAME) or not matches(meta.get("uid"), UID)
                or not meta.get("resourceVersion") or (expected_name is not None and meta["name"] != expected_name)
                or (expected_uid is not None and meta["uid"] != expected_uid)):
            raise ProvisionError("Passive ASN serving identity changed")
        return meta

    for target in targets:
        svc = provision.get("service", target.service)
        svc_meta = metadata(svc, target.service, target.service_uid)
        selector = svc["spec"].get("selector")
        if not selector:
            raise ProvisionError("Passive ASN serving Service has no selector")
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
        if (meta["uid"] in pods or not controlled_by(pod, "DaemonSet", target.workload_uid)
                or spec.get("nodeName") != target.node or spec.get("hostNetwork") or not ready
                or state.get("phase") != "Running" or not addresses <= pod_addresses
                or any(meta.get("labels", {}).get(key) != value for key, value in selector.items())):
            raise ProvisionError("Passive ASN serving Pod does not match the reviewed workload")
        pods.add(meta["uid"])
        snapshots[target.role].append((svc_meta["uid"], svc_meta["resourceVersion"], meta["uid"],
                                       meta["resourceVersion"], tuple(sorted(slice_ids))))
    if not 1 <= len(snapshots["front"]) <= 32 or not 1 <= len(snapshots["dns"]) <= 8:
        raise ProvisionError("Passive ASN serving fleet is incomplete or outside bounds")
    return {role: tuple(sorted(rows)) for role, rows in snapshots.items()}
