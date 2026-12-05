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

    Each journal UID names independent RBAC objects. Rollback exclusively
    removes those objects in binding-first order. A late create may leave an
    inert object, but cannot act on a future trial or grant any access itself.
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

    def objects_for(self, journal_uid):
        if not matches(journal_uid, UID):
            raise ProvisionError("Passive ASN inventory requires the exact journal UID")
        objects = deepcopy(self.objects)
        suffix = "-" + journal_uid.replace("-", "")
        for obj in objects:
            obj["metadata"]["name"] += suffix
            obj["metadata"]["annotations"][ATOM] += "/" + journal_uid
            if "roleRef" in obj:
                obj["roleRef"]["name"] += suffix
        return objects

    def verify_object(self, live, expected):
        meta = live["metadata"]
        identity = expected["metadata"]
        if (live.get("kind") != expected["kind"] or live.get("apiVersion") != expected["apiVersion"]
                or meta.get("name") != identity["name"] or meta.get("namespace", "") != identity.get("namespace", "")
                or meta.get("annotations", {}).get(ATOM) != identity["annotations"][ATOM] or meta.get("deletionTimestamp")
                or meta.get("ownerReferences") or meta.get("finalizers") or not matches(meta.get("uid"), UID)
                or not isinstance(meta.get("resourceVersion"), str) or not meta["resourceVersion"]):
            raise ProvisionError("Passive ASN inventory object does not belong to the exact release")
        payload = deepcopy({k: v for k, v in live.items() if k not in ("metadata", "kind", "apiVersion")})
        if expected.get("subjects") == [] and "subjects" not in payload:
            # Kubernetes omits the empty optional subjects array on readback.
            payload["subjects"] = []
        for subject in payload.get("subjects", ()):
            # ServiceAccount subjects in the core group may omit their empty API group.
            if subject.get("apiGroup") == "":
                subject.pop("apiGroup")
        if payload != {k: v for k, v in expected.items() if k not in ("metadata", "kind", "apiVersion")}:
            raise ProvisionError("Passive ASN inventory object is not the reviewed read grant")
        return {"uid": meta["uid"], "resourceVersion": meta["resourceVersion"]}

    @staticmethod
    def inert(expected):
        return {**expected, "subjects": []} if "subjects" in expected else expected

    def verify(self, *, enabled, journal_uid=None):
        if type(enabled) is not bool or (enabled and journal_uid is None):
            raise ProvisionError("expected explicit Passive ASN inventory release mode")
        objects = self.objects if journal_uid is None else self.objects_for(journal_uid)
        self.cluster()
        snapshot = []
        for expected in objects:
            live = self.current(expected)
            if enabled != (live is not None):
                raise ProvisionError("Passive ASN inventory objects did not converge")
            snapshot.append(self.verify_object(live, expected) if enabled else None)
        self.effective(enabled)
        for expected, pinned in zip(objects, snapshot, strict=True):
            live = self.current(expected)
            if (live is not None) != enabled or (enabled and self.verify_object(live, expected) != pinned):
                raise ProvisionError("Passive ASN inventory objects changed during verification")
        self.cluster()

    def grant(self, journal_uid, require_open):
        self.verify(enabled=False)
        stage = "build inventory"
        try:
            for expected in self.objects_for(journal_uid):
                stage = "create " + expected["kind"]
                self.cluster()
                self.account()
                # A create may arrive after cleanup, so it must never grant
                # the Worker access. Activation requires a separate CAS.
                require_open()
                inert = self.inert(expected)
                raw = self.provision.kube("create", "-f", "-", "-o", "json", body=json.dumps(inert))
                identity = self.verify_object(json.loads(raw), inert)
                if "subjects" not in expected:
                    continue
                stage = "activate " + expected["kind"]
                require_open()
                patch = [{"op": "test", "path": f"/metadata/{key}", "value": value}
                         for key, value in identity.items()]
                patch.append({"op": "add", "path": "/subjects", "value": expected["subjects"]})
                raw = self.provision.kube("patch", expected["kind"].lower(), expected["metadata"]["name"], "--type=json",
                                          "-p", json.dumps(patch), "-o", "json")
                active = self.verify_object(json.loads(raw), expected)
                if active["uid"] != identity["uid"] or active["resourceVersion"] == identity["resourceVersion"]:
                    raise ProvisionError("Passive ASN inventory activation did not advance the exact binding")
            stage = "verify effective reads"
            self.verify(enabled=True, journal_uid=journal_uid)
        except (KeyError, OSError, TypeError, ValueError, ProvisionError):
            # Only the coordinator may first close the journal and then clean up.
            raise ProvisionError(f"Passive ASN inventory grant failed: {stage}") from None

    def compensate(self, journal_uid):
        failures = []
        for expected in reversed(self.objects_for(journal_uid)):
            try:
                self.cluster()
                live = self.current(expected)
                if live is None:
                    continue
                # A partially applied grant may still have an empty binding.
                reviewed = self.inert(expected) if "subjects" in expected and not live.get("subjects") else expected
                preconditions = self.verify_object(live, reviewed)
                meta = expected["metadata"]
                scope = "/namespaces/" + meta["namespace"] if "namespace" in meta else ""
                path = f'{RBAC}{scope}/{expected["kind"].lower()}s/{meta["name"]}'
                options = {"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": preconditions}
                self.provision.kube("delete", "--raw", path, "-f", "-", body=json.dumps(options))
            except (KeyError, OSError, TypeError, ValueError, ProvisionError):
                failures.append(expected["kind"])
        if failures:
            raise ProvisionError("Passive ASN inventory revocation is unproven for " + ", ".join(failures))
        self.verify(enabled=False, journal_uid=journal_uid)
