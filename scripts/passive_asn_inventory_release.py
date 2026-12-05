"""Apply and compensate only the Kubernetes reads of one Passive ASN release."""

from copy import deepcopy
import json

from scripts import observe_passive_asn_enrollment_prerequisites as gate
from scripts import passive_asn_inventory_access as access
from scripts.provision_observation_worker_database import ProvisionError, UID
from scripts.verify_observation_writer_handoff import COMMIT, matches


ATOM = "fugue.pro/passive-asn-comparison-atom"
RBAC = "/apis/rbac.authorization.k8s.io/v1"


class InventoryRelease:
    """The release caller must independently verify the Worker and serving fleet.

    Rollback may run after process replacement or a lost create response. It
    exclusively removes the atom's exact objects, in binding-first order.
    """

    def __init__(self, provision, enrollment, dns_nodes, revision):
        self.enrollment = gate.load_declaration(enrollment)
        if provision.config["namespace"] != gate.NAMESPACE or not matches(revision, COMMIT):
            raise ProvisionError("unbound Passive ASN inventory release")
        self.provision = provision
        self.uid = self.enrollment["worker"]["accountUID"]
        self.namespace = gate.NAMESPACE
        self.marker = revision + "/" + self.uid
        if not isinstance(dns_nodes, (tuple, list)):
            raise ProvisionError("expected the reviewed Passive ASN DNS nodes")
        self.dns_nodes = tuple(dns_nodes)
        # The plan is derived from reviewed names, not whatever identity might
        # be live when compensation must run.
        declared = {"kind": "ServiceAccount", "automountServiceAccountToken": False,
                    "metadata": {"name": access.WORKER, "namespace": self.namespace, "uid": self.uid}}
        self.objects = access.plan(self.namespace, declared, self.uid, self.dns_nodes)
        for obj in self.objects:
            obj["metadata"]["annotations"] = {ATOM: self.marker}

    def cluster(self):
        gate.verify_cluster(self.provision, self.enrollment)

    def account(self):
        account = self.provision.get("serviceaccount", access.WORKER)
        access.plan(self.namespace, account, self.uid, self.dns_nodes)
        return account

    def effective(self, enabled):
        def review(request):
            return json.loads(self.provision.kube("create", "-f", "-", "-o", "json", body=json.dumps(request)))

        access.verify_permissions(self.namespace, self.account(), self.uid, self.dns_nodes,
                                  enabled=enabled, review=review)
        self.account()

    def current(self, expected):
        return self.provision.get(expected["kind"].lower(), expected["metadata"]["name"], optional=True)

    def verify_object(self, live, expected):
        meta = live["metadata"]
        identity = expected["metadata"]
        if (live.get("kind") != expected["kind"] or live.get("apiVersion") != expected["apiVersion"]
                or meta.get("name") != identity["name"] or meta.get("namespace", "") != identity.get("namespace", "")
                or meta.get("annotations", {}).get(ATOM) != self.marker or meta.get("deletionTimestamp")
                or meta.get("ownerReferences") or meta.get("finalizers") or not matches(meta.get("uid"), UID)
                or not isinstance(meta.get("resourceVersion"), str) or not meta["resourceVersion"]):
            raise ProvisionError("Passive ASN inventory object does not belong to the exact release")
        payload = deepcopy({k: v for k, v in live.items() if k not in ("metadata", "kind", "apiVersion")})
        for subject in payload.get("subjects", ()):
            # ServiceAccount subjects in the core group may omit their empty API group.
            if subject.get("apiGroup") == "":
                subject.pop("apiGroup")
        if payload != {k: v for k, v in expected.items() if k not in ("metadata", "kind", "apiVersion")}:
            raise ProvisionError("Passive ASN inventory object is not the reviewed read grant")
        return {"uid": meta["uid"], "resourceVersion": meta["resourceVersion"]}

    def verify(self, *, enabled):
        if type(enabled) is not bool:
            raise ProvisionError("expected explicit Passive ASN inventory release mode")
        self.cluster()
        snapshot = []
        for expected in self.objects:
            live = self.current(expected)
            if enabled != (live is not None):
                raise ProvisionError("Passive ASN inventory objects did not converge")
            snapshot.append(self.verify_object(live, expected) if enabled else None)
        self.effective(enabled)
        for expected, pinned in zip(self.objects, snapshot, strict=True):
            live = self.current(expected)
            if (live is not None) != enabled or (enabled and self.verify_object(live, expected) != pinned):
                raise ProvisionError("Passive ASN inventory objects changed during verification")
        self.cluster()

    def grant(self):
        self.verify(enabled=False)
        try:
            for expected in self.objects:
                self.cluster()
                self.account()
                raw = self.provision.kube("create", "-f", "-", "-o", "json", body=json.dumps(expected))
                self.verify_object(json.loads(raw), expected)
            self.verify(enabled=True)
        except (KeyError, OSError, TypeError, ValueError, ProvisionError):
            try:
                self.compensate()
            except (KeyError, OSError, TypeError, ValueError, ProvisionError):
                raise ProvisionError("Passive ASN inventory grant failed and revocation is unproven") from None
            raise ProvisionError("Passive ASN inventory grant failed; immediate cleanup found no remaining grant") from None

    def compensate(self):
        failures = []
        for expected in reversed(self.objects):
            try:
                self.cluster()
                live = self.current(expected)
                if live is None:
                    continue
                preconditions = self.verify_object(live, expected)
                meta = expected["metadata"]
                scope = "/namespaces/" + meta["namespace"] if "namespace" in meta else ""
                path = f'{RBAC}{scope}/{expected["kind"].lower()}s/{meta["name"]}'
                options = {"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": preconditions}
                self.provision.kube("delete", "--raw", path, "-f", "-", body=json.dumps(options))
            except (KeyError, OSError, TypeError, ValueError, ProvisionError):
                failures.append(expected["kind"])
        if failures:
            raise ProvisionError("Passive ASN inventory revocation is unproven for " + ", ".join(failures))
        self.verify(enabled=False)
