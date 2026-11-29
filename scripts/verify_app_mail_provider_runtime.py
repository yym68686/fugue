"""Read only the deployed source/image binding of the configured mail provider."""

import json
import re

from scripts.provision_observation_worker_database import NAME, ProvisionError
from scripts.verify_observation_writer_handoff import COMMIT, controlled_by, matches


APP_ID = r"[a-z0-9](?:[a-z0-9_.-]{0,61}[a-z0-9])?"
REPO = r"https://github\.com/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+"
DIGEST = r"sha256:[a-f0-9]{64}"
IMAGE_REPOSITORY = r"[a-z0-9.-]+(?::[0-9]+)?(?:/[a-z0-9._-]+)+"
APP_IMAGE = IMAGE_REPOSITORY + "@" + DIGEST
TAGGED_IMAGE = IMAGE_REPOSITORY + r":[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}"
APP_LABEL = "fugue.pro/app-id"
PROVIDER_CTE = """
WITH provider AS (
    SELECT app.id, app.tenant_id, app.spec_json->>'image' AS image,
        CASE WHEN jsonb_exists_any(app.source_json, ARRAY['origin_source','build_source'])
            THEN app.source_json->'build_source' ELSE app.source_json END AS source
    FROM public.fugue_mail_platform_config config
    JOIN public.fugue_apps app ON app.id = config.body->>'mailflare_app_id'
    WHERE config.id = 'platform' AND config.body->>'enabled' = 'true'
)
"""
SELECT_PROVIDER = PROVIDER_CTE + """
SELECT json_build_object('id', id, 'tenant', tenant_id, 'image', image,
    'revision', source->>'commit_sha', 'repository', source->>'repo_url',
    'sourceImage', source->>'resolved_image_ref') FROM provider;
"""
SELECT_BUILD_DIGESTS = PROVIDER_CTE + """
SELECT COALESCE(json_agg(DISTINCT artifact.body->>'digest'), '[]'::json)::text
FROM provider
JOIN public.fugue_operations op ON op.app_id = provider.id AND op.tenant_id = provider.tenant_id
CROSS JOIN LATERAL (SELECT CASE
    WHEN jsonb_exists_any(op.desired_source_json, ARRAY['desired_source','desired_origin_source'])
    THEN op.desired_source_json->'desired_source' ELSE op.desired_source_json END AS source) build
JOIN public.fugue_build_artifacts artifact ON artifact.body->>'operation_id' = op.id
    AND artifact.body->>'app_id' = provider.id AND artifact.body->>'tenant_id' = provider.tenant_id
WHERE op.type = 'import' AND op.status = 'completed' AND op.completed_at IS NOT NULL
    AND op.desired_spec_json->>'image' = provider.image
    AND build.source->>'repo_url' = provider.source->>'repo_url'
    AND build.source->>'commit_sha' = provider.source->>'commit_sha'
    AND build.source->>'resolved_image_ref' = provider.source->>'resolved_image_ref'
    AND artifact.body->>'image_ref' = build.source->>'resolved_image_ref'
    AND NULLIF(artifact.body->>'verified_at', '') IS NOT NULL
    AND NULLIF(artifact.body->>'cluster_node_name', '') IS NOT NULL
    AND NULLIF(artifact.body->>'cache_endpoint', '') IS NOT NULL;
"""


def read_provider_value(provision, primary, query):
    lines = provision.sql(primary, f"""
BEGIN READ ONLY;
SET LOCAL statement_timeout = '3s';
{provision.identity_sql()}
{query}
COMMIT;
""").splitlines()
    if len(lines) != 2 or lines[0] != "1":
        raise ProvisionError("configured mail provider has no source/image record")
    return json.loads(lines[1])


def read_provider_source(provision, primary, *, allow_build_receipt=False):
    value = read_provider_value(provision, primary, SELECT_PROVIDER)
    if not isinstance(value, dict) or not all(matches(value.get(field), APP_ID) for field in ("id", "tenant")):
        raise ProvisionError("configured mail provider app identity is missing or malformed")
    # Classify the failure without emitting raw metadata: a malformed value
    # may contain a credential. Cutover still requires all four witnesses.
    image_expression = (f"(?:{APP_IMAGE}|{TAGGED_IMAGE})" if allow_build_receipt else APP_IMAGE)
    reference = "supported image reference" if allow_build_receipt else "immutable image reference"
    checks = (
        ("repository", REPO, "configured mail provider has no canonical GitHub source repository"),
        ("revision", COMMIT, "configured mail provider has no full Git source revision"),
        ("sourceImage", image_expression, f"configured mail provider build has no {reference}"),
        ("image", image_expression, f"configured mail provider workload has no {reference}"),
    )
    missing = [reason for key, expression, reason in checks if not matches(value.get(key), expression)]
    if missing:
        raise ProvisionError("; ".join(missing))
    pinned = {ref.split("@")[1] for ref in (value["sourceImage"], value["image"]) if matches(ref, APP_IMAGE)}
    if len(pinned) > 1:
        raise ProvisionError("configured mail provider build and runtime image digests differ")
    if all(matches(value[field], APP_IMAGE) for field in ("sourceImage", "image")):
        return {**value, "digest": pinned.pop(), "evidence": "digest-pinned-reference"}

    digests = read_provider_value(provision, primary, SELECT_BUILD_DIGESTS)
    if (not isinstance(digests, list) or len(digests) != 1 or not matches(digests[0], DIGEST)
            or (pinned and set(digests) != pinned)):
        raise ProvisionError("configured mail provider has no unambiguous verified build receipt for the current source and image")
    return {**value, "digest": digests[0], "evidence": "verified-build-receipt"}


def observe_provider_runtime(provision, primary, *, allow_build_receipt=False):
    source = read_provider_source(provision, primary, allow_build_receipt=allow_build_receipt)
    namespace = "fg-" + re.sub(r"[^a-z0-9]+", "-", source["tenant"]).strip("-")[:32]
    if not matches(namespace, NAME):
        raise ProvisionError("configured mail provider namespace is invalid")
    selector = f"{APP_LABEL}={source['id']}"

    def items(kind):
        return json.loads(provision.kube("get", kind, "--namespace", namespace,
                                         "-l", selector, "-o", "json"))["items"]

    deployments = items("deployments")
    ready = {}
    for dep in deployments:
        meta, spec, status = dep["metadata"], dep["spec"], dep.get("status", {})
        replicas = spec.get("replicas")
        if replicas == 0:
            continue
        image_names = [c["name"] for c in spec["template"]["spec"]["containers"]
                       if c["image"] == source["image"]]
        if (meta.get("deletionTimestamp") or not meta.get("uid") or not meta.get("generation")
                or meta.get("labels", {}).get(APP_LABEL) != source["id"]
                or len(image_names) != 1 or type(replicas) is not int or replicas < 1
                or status.get("observedGeneration") != meta.get("generation")
                or any(status.get(key) != replicas for key in
                       ("replicas", "readyReplicas", "updatedReplicas", "availableReplicas"))):
            raise ProvisionError("mail provider deployments are not settled on the bound image")
        ready[meta["uid"]] = (meta["generation"], image_names[0], replicas)
    if not ready:
        raise ProvisionError("no serving deployment for the configured mail provider")

    owners = {}
    for rs in items("replicasets"):
        for uid in ready:
            if controlled_by(rs, "Deployment", uid):
                owners[rs["metadata"]["uid"]] = uid
    observed = {uid: [] for uid in ready}
    expected_digest = source["digest"]
    for pod in items("pods"):
        pod_meta, status = pod["metadata"], pod["status"]
        uid = next((owner for rs, owner in owners.items() if controlled_by(pod, "ReplicaSet", rs)), None)
        if uid is None:
            raise ProvisionError("old or unbound provider Pod is still present")
        name = ready[uid][1]
        containers = [c for c in status.get("containerStatuses", []) if c["name"] == name]
        if (pod_meta.get("deletionTimestamp") or not pod_meta.get("uid") or status.get("phase") != "Running"
                or not any(c.get("type") == "Ready" and c.get("status") == "True"
                           for c in status.get("conditions", []))
                or not any(c.get("name") == name and c.get("image") == source["image"]
                           for c in pod["spec"]["containers"])
                or len(containers) != 1 or containers[0].get("ready") is not True
                or containers[0].get("imageID", "").rsplit("@", 1)[-1].removeprefix("containerd://") != expected_digest):
            raise ProvisionError("mail provider Pod is not ready on the bound image digest")
        observed[uid].append(pod_meta["uid"])
    if any(len(set(observed[uid])) != record[2] for uid, record in ready.items()):
        raise ProvisionError("mail provider Pods do not cover the bound deployment")
    if read_provider_source(provision, primary, allow_build_receipt=allow_build_receipt) != source:
        raise ProvisionError("mail provider source changed during the runtime observation")
    witness = {uid: (ready[uid], sorted(pods)) for uid, pods in observed.items()}
    result = {"repository": source["repository"], "revision": source["revision"], "imageDigest": expected_digest,
              "imageEvidence": source["evidence"], "readyPods": sum(len(pods) for pods in observed.values())}
    return result, witness
