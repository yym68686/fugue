"""Reconcile the Automation Shadow worker's SELECT-only ClickHouse account."""

import argparse
import base64
import hashlib
import json
from pathlib import Path
import re
import secrets

from scripts.provision_automation_shadow_worker import ShadowProvision
from scripts.provision_observation_worker_database import ProvisionError, PASSWORD, UID


USER_PREFIX = "fugue_automation_shadow_reader_"
SECRET = "fugue-automation-shadow-worker-analytics"
ANNOTATION = "fugue.pro/automation-shadow-analytics-binding"
CLICKHOUSE = "fugue-fugue-observability-clickhouse"
DATABASE = "fugue_observability"
COLUMNS = ("app_id", "edge_id", "request_id", "runtime_id", "status_code", "trace_id", "ts")


class AnalyticsProvision(ShadowProvision):
    def query(self, pod, query):
        return self.kube("exec", "-i", pod, "-c", "clickhouse", "--",
                         "clickhouse-client", "--multiquery", body=query)

    def active_pod(self):
        deployment = self.get("deployment", CLICKHOUSE)
        pods = json.loads(self.kube("get", "pods", "-l", "app.kubernetes.io/component=observability-clickhouse", "-o", "json"))
        matches = []
        for pod in pods["items"]:
            meta, status = pod["metadata"], pod["status"]
            if meta.get("deletionTimestamp") or not any(c.get("type") == "Ready" and c.get("status") == "True"
                                                       for c in status.get("conditions", [])):
                continue
            replica = next((owner for owner in meta.get("ownerReferences", []) if owner.get("controller") is True
                            and owner.get("kind") == "ReplicaSet"), None)
            if replica is None:
                continue
            owner = self.get("replicaset", replica["name"])["metadata"]
            if owner["uid"] != replica["uid"] or not any(item.get("kind") == "Deployment"
                    and item.get("uid") == deployment["metadata"]["uid"] and item.get("controller") is True
                    for item in owner.get("ownerReferences", [])):
                continue
            matches.append((meta["name"], meta["uid"]))
        if len(matches) != 1:
            raise ProvisionError("require exactly one ready observability ClickHouse Pod")
        return matches[0]

    def analytics_secret(self, user, password):
        host = f"{CLICKHOUSE}.{self.config['namespace']}.svc"
        dsn = f"http://{user}:{password}@{host}:8123?database={DATABASE}"
        return {"apiVersion": "v1", "kind": "Secret", "type": "Opaque", "immutable": True,
                "metadata": {"name": SECRET, "namespace": self.config["namespace"],
                             "annotations": {ANNOTATION: self.binding}},
                "data": {"clickhouse-dsn": base64.b64encode(dsn.encode("ascii")).decode("ascii")}}

    def read_credential(self, secret):
        meta = secret["metadata"]
        if (secret.get("immutable") is not True or secret.get("type") != "Opaque"
                or meta.get("deletionTimestamp") or not re.fullmatch(UID, meta.get("uid", ""))
                or meta.get("annotations", {}).get(ANNOTATION) != self.binding
                or set(secret.get("data", {})) != {"clickhouse-dsn"}):
            raise ProvisionError("analytics credential is not bound to this declaration")
        dsn = base64.b64decode(secret["data"]["clickhouse-dsn"], validate=True).decode("ascii")
        match = re.match(r"http://(" + USER_PREFIX + r"[a-f0-9]{24}):(" + PASSWORD + r")@", dsn)
        if match is None or self.analytics_secret(*match.groups())["data"] != secret["data"]:
            raise ProvisionError("analytics credential does not match the declared endpoint")
        return match.groups()

    def user_state(self, pod, user):
        return self.query(pod, f"""
SELECT storage FROM system.users WHERE name = '{user}' FORMAT TSVRaw;
""").strip()

    def run(self):
        pod, pod_uid = self.active_pod()
        secret = self.get("secret", SECRET, optional=True)
        if secret is None:
            user = USER_PREFIX + secrets.token_hex(12)
            if self.user_state(pod, user):
                raise ProvisionError("analytics user exists without its original Secret")
            payload = json.dumps(self.analytics_secret(user, secrets.token_hex(32)))
            self.kube("create", "--dry-run=server", "-f", "-", "-o", "name", body=payload)
            self.kube("create", "-f", "-", "-o", "name", body=payload)
            secret = self.get("secret", SECRET)
        user, password = self.read_credential(secret)
        if self.active_pod() != (pod, pod_uid):
            raise ProvisionError("analytics Pod changed before provisioning")
        state = self.user_state(pod, user)
        if state and state != "local_directory":
            raise ProvisionError("analytics user is owned by another credential")
        # Recreate only the randomly named identity stored in the immutable
        # Secret. Send the verifier via stdin so SQL stays out of workflow logs.
        if not state:
            digest = hashlib.sha256(password.encode("ascii")).hexdigest()
            self.query(pod, f"""
CREATE USER IF NOT EXISTS {user} IDENTIFIED WITH sha256_hash BY '{digest}'
SETTINGS readonly = 2 CONST, max_execution_time = 5 MAX 5,
    max_result_bytes = 1048576 MAX 1048576;
""")
        if self.user_state(pod, user) != "local_directory":
            raise ProvisionError("analytics account was not installed with the expected binding")
        grant_query = f"""
SELECT access_type, database, table, column, is_partial_revoke, grant_option
FROM system.grants WHERE user_name = '{user}' ORDER BY column FORMAT TSVRaw;
"""
        grants = self.query(pod, grant_query)
        wanted = "\n".join(f"SELECT\t{DATABASE}\trequest_facts\t{column}\t0\t0" for column in COLUMNS)
        if not grants:
            self.query(pod, f"GRANT SELECT({', '.join(COLUMNS)}) ON {DATABASE}.request_facts TO {user};")
            grants = self.query(pod, grant_query)
        memberships = self.query(pod, f"SELECT count() FROM system.role_grants WHERE user_name = '{user}';")
        if grants != wanted or memberships != "0" or self.active_pod() != (pod, pod_uid):
            raise ProvisionError("analytics account privileges or Pod identity differ")
        print("automation evidence ClickHouse identity has only the declared column grants")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("declaration", type=Path)
    args = parser.parse_args()
    try:
        AnalyticsProvision(json.loads(args.declaration.read_text())).run()
    except ProvisionError as err:
        parser.exit(1, f"automation evidence provisioning refused: {err}\n")
    except (KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "automation evidence provisioning failed on malformed or unavailable input\n")


if __name__ == "__main__":
    main()
