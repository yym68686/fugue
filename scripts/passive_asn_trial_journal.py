"""Persist one exact Passive ASN access attempt before either temporary grant."""

from hashlib import sha256
import json
import re

from scripts.provision_observation_worker_database import ProvisionError, UID
from scripts.verify_observation_writer_handoff import matches


NAME = "fugue-passive-asn-comparison-trial"
KEY = "trial.json"
STATE = "fugue.pro/passive-asn-trial-phase"
STATE_PATH = "/metadata/annotations/fugue.pro~1passive-asn-trial-phase"
ATTEMPT = r"[1-9][0-9]{0,19}/[1-9][0-9]{0,8}"


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def require_absent(provision):
    if provision.get("configmap", NAME, optional=True) is not None:
        raise ProvisionError("an existing Passive ASN trial journal requires recovery before comparison")


class TrialJournal:
    """An immutable record plus a one-way CAS from open to closed.

    A lost create reply leaves a recoverable record and grants nothing.
    Closed custody blocks further calls that could arm access. Requests
    already past the check are fenced separately by each resource authority.
    """

    def __init__(self, inventory, attempt):
        if not isinstance(attempt, str) or not re.fullmatch(ATTEMPT, attempt):
            raise ProvisionError("Passive ASN trial needs an exact Actions run and attempt")
        self.inventory = inventory
        self.provision = inventory.provision
        self.namespace = inventory.namespace
        self.pinned = {
            "schema": "fugue.passive-asn-trial-journal/v2",
            "runAttempt": attempt,
            "clusterUID": inventory.enrollment["clusterUID"],
            "namespaceUID": inventory.enrollment["namespaceUID"],
            "inventoryDigest": sha256(canonical(inventory.objects).encode()).hexdigest(),
            "databaseBinding": self.provision.binding,
        }

    def object(self, secret_uid):
        if not matches(secret_uid, UID):
            raise ProvisionError("Passive ASN trial needs the exact database credential incarnation")
        return {"apiVersion": "v1", "kind": "ConfigMap", "immutable": True,
                "metadata": {"name": NAME, "namespace": self.namespace, "annotations": {STATE: "open"}},
                "data": {KEY: canonical({**self.pinned, "secretUID": secret_uid})}}

    def extract(self, obj):
        try:
            meta = obj["metadata"]
            phase = meta["annotations"][STATE]
            record = json.loads(obj["data"][KEY])
            if obj["data"] != self.object(record["secretUID"])["data"]:
                raise ValueError
            if (obj["apiVersion"] != "v1" or obj["kind"] != "ConfigMap"
                    or obj.get("immutable") is not True or obj.get("binaryData")
                    or (meta["name"], meta["namespace"]) != (NAME, self.namespace) or phase not in ("open", "closed")
                    or meta.get("deletionTimestamp") or meta.get("ownerReferences") or meta.get("finalizers")
                    or not matches(meta["uid"], UID) or not isinstance(meta["resourceVersion"], str)
                    or not meta["resourceVersion"]):
                raise ValueError
            return record, {"uid": meta["uid"], "resourceVersion": meta["resourceVersion"], "phase": phase}
        except (KeyError, TypeError, ValueError) as exc:
            raise ProvisionError("Passive ASN trial journal differs from the exact recovery identity") from exc

    def current(self):
        self.inventory.cluster()
        live = self.provision.get("configmap", NAME, optional=True)
        return None if live is None else self.extract(live)

    def arm(self, secret_uid):
        self.inventory.cluster()
        data = self.object(secret_uid)
        raw = self.provision.kube("create", "-f", "-", "-o", "json", body=canonical(data))
        record, custody = self.extract(json.loads(raw))
        if record["secretUID"] != secret_uid or custody["phase"] != "open" or self.current() != (record, custody):
            raise ProvisionError("Passive ASN trial journal did not retain the exact grant identity")
        return record, custody

    def require_current(self, expected):
        if self.current() != expected:
            raise ProvisionError("Passive ASN trial journal changed before access operation")

    def require_open(self, expected):
        if expected[1]["phase"] != "open":
            raise ProvisionError("Passive ASN trial journal is already closed")
        self.require_current(expected)

    def close(self, expected):
        self.require_current(expected)
        record, identity = expected
        if identity["phase"] == "closed":
            return expected
        patch = [
            {"op": "test", "path": "/metadata/uid", "value": identity["uid"]},
            {"op": "test", "path": "/metadata/resourceVersion", "value": identity["resourceVersion"]},
            {"op": "test", "path": STATE_PATH, "value": "open"},
            {"op": "replace", "path": STATE_PATH, "value": "closed"},
        ]
        raw = self.provision.kube("patch", "configmap", NAME, "--type=json", "-p", canonical(patch), "-o", "json")
        result = self.extract(json.loads(raw))
        if (result[0] != record or result[1]["uid"] != identity["uid"] or result[1]["phase"] != "closed"
                or result[1]["resourceVersion"] == identity["resourceVersion"] or self.current() != result):
            raise ProvisionError("Passive ASN trial closure is unproven")
        return result

    def clear(self, expected):
        self.require_current(expected)
        _, custody = expected
        if custody["phase"] != "closed":
            raise ProvisionError("Passive ASN trial journal must be closed before release")
        options = {"apiVersion": "v1", "kind": "DeleteOptions",
                   "preconditions": {key: custody[key] for key in ("uid", "resourceVersion")}}
        self.provision.kube("delete", "--raw", f"/api/v1/namespaces/{self.namespace}/configmaps/{NAME}",
                            "-f", "-", body=canonical(options))
        self.inventory.cluster()
        if self.provision.get("configmap", NAME, optional=True) is not None:
            raise ProvisionError("Passive ASN trial journal release is unproven")
