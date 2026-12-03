"""Capture release identity without printing manifests, environment or secrets."""

import hashlib
import json
import re
import subprocess
import sys


SHA = r"[a-f0-9]{40}"
DIGEST = r"sha256:[a-f0-9]{64}"
IMAGE = r"ghcr\.io/yym68686/fugue-api@" + DIGEST
IMAGE_ID = r"(?:(?:docker-pullable|docker|containerd)://)?(?:" + IMAGE + "|" + DIGEST + ")"
API_RECOVERY_LOG = re.compile(
    r"^(?:\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2} )?"
    r"release guardian reconcile api/global: reconcile committed release monitor:\s*(.*)$"
)
API_RECOVERY_STAGES = (
    ("Deployment does not prove the exact in-place successor", "successor_identity"),
    ("lacks declarative ownership of the exact runtime allowlist", "ownership"),
    ("Deployment resources changed during committed verification", "concurrent_resource_update"),
    ("Guardian Deployment fence changed before monitor activation", "concurrent_fence_update"),
    ("committed authority reconciliation ended with status=", "workload_reconciliation"),
    ("immutable published Guardian candidate is unavailable", "candidate_unavailable"),
)


def guardian_recovery_stage(logs):
    # The executor can include Kubernetes errors with arbitrary text.
    # Emit only an enum for the exact component and recovery operation.
    for line in reversed(logs.splitlines()):
        match = API_RECOVERY_LOG.fullmatch(line)
        if match:
            return next((stage for phrase, stage in API_RECOVERY_STAGES if phrase in match[1]),
                        "unclassified")
    return "no_recent_attempt"


def read_guardian_recovery_stage():
    args = ["kubectl", "--request-timeout=12s", "-n", "fugue-system", "logs",
            "deployment/fugue-release-guardian", "--since=30m", "--tail=500", "--limit-bytes=262144"]
    try:
        result = subprocess.run(args, capture_output=True, text=True, errors="replace", timeout=15)
    except (OSError, subprocess.TimeoutExpired):
        return "read_unavailable"
    return guardian_recovery_stage(result.stdout) if result.returncode == 0 else "read_unavailable"


class ObservationError(ValueError):
    """An allowlisted failure reason; never pass through kubectl output."""


class ObservationChanged(ObservationError):
    pass


class IncompleteIdentity(ValueError):
    def __init__(self, detail, report):
        super().__init__(detail)
        self.report = report


def token(value, pattern):
    return value if isinstance(value, str) and re.fullmatch(pattern, value) else None


def get(resource, name=None, *, selector=None):
    args = ["kubectl", "--request-timeout=12s", "-n", "fugue-system", "get", resource]
    if name:
        args.append(name)
    if selector:
        args.extend(("-l", selector))
    try:
        result = subprocess.run([*args, "-o", "json"], capture_output=True, text=True, timeout=15)
    except subprocess.TimeoutExpired:
        raise ObservationError("kubectl timed out") from None
    except OSError:
        raise ObservationError("kubectl could not start") from None
    if result.returncode:
        for marker, reason in (
            ("(NotFound)", "resource not found"),
            ("(Forbidden)", "read forbidden"),
            ("(Unauthorized)", "read unauthorized"),
            ("Unable to connect to the server", "cluster connection unavailable"),
            ("connection refused", "cluster connection unavailable"),
        ):
            if marker in result.stderr:
                raise ObservationError(reason)
        raise ObservationError("kubectl read failed")
    return json.loads(result.stdout)


def canonical_digest(value):
    # The release envelope and health probes contain only the JSON types
    # used here by declarativerelease.CanonicalJSON, without floating point.
    raw = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    for char in "<>&\u2028\u2029":
        raw = raw.replace(char, f"\\u{ord(char):04x}")
    return "sha256:" + hashlib.sha256(raw.encode()).hexdigest()


def canonical_stable_target(data, stable):
    # Settled LKG records are derived from the immutable monitor bundle.
    # They need not have a separate published candidate ConfigMap.
    receipt = json.loads(data["artifact-receipt.json"])
    plan = json.loads(data["release-plan.json"])
    releases = [r for r in plan["releases"] if r["component"] == "api"]
    image = stable["image"]
    if (len(releases) != 1 or not isinstance(releases[0]["health"], list) or
            not image or not stable["configSha"] or
            receipt["component"] != "api" or receipt["configSha"] != stable["configSha"] or
            receipt["immutableRef"] != image or receipt["topDigest"] != image.split("@", 1)[1]):
        raise ValueError("stable monitor artifact or health contract is not bound")
    record = {"apiVersion": "release.fugue.dev/v1", "kind": "ReleaseRecord",
              "component": "api", "group": "global", "configSha": stable["configSha"],
              "imageDigest": receipt["topDigest"], "manifestDigest": stable["manifestDigest"],
              "lkgRecordDigest": stable["recordDigest"],
              "healthContractDigest": canonical_digest(releases[0]["health"]), "recordDigest": ""}
    record["recordDigest"] = canonical_digest(record)
    return record


def guardian_identity(status):
    value = json.loads(status["data"]["status.json"])
    if value.get("component") != "api" or value.get("group") != "global":
        raise ValueError("Guardian status is not bound to the API release")
    state = token(value.get("state"), r"[a-z_]{1,40}")
    if not state:
        raise ValueError("Guardian release state is invalid")
    result = {"state": state}
    for name in ("currentRecordDigest", "targetRecordDigest", "lastSuccessfulLkg",
                 "rolloutReceiptDigest", "rollbackReceiptDigest"):
        raw = value.get(name)
        result[name] = token(raw, DIGEST)
        if not result[name] and (raw or name in ("targetRecordDigest", "lastSuccessfulLkg")):
            raise ValueError("Guardian release status digest reference is invalid")
    return result


def release_records(read, require_unchanged):
    monitor = read("configmap", "fugue-release-monitor-api")
    desired = read("configmap", "fugue-desired-release-api-global")
    status = read("configmap", "fugue-release-status-api-global")
    guardian = guardian_identity(status)
    expected = json.loads(desired["data"]["desired.json"])
    pointer = json.loads(monitor["data"]["state.json"])
    digest = token(pointer["recordDigest"], DIGEST)
    target = token(expected["recordDigest"], DIGEST)
    if not digest or not target:
        raise ValueError("invalid monitor or desired digest")
    stable_name = "fugue-release-record-api-" + digest[7:23]
    if monitor["data"]["recordName"] != stable_name:
        raise ValueError("stable monitor pointer is inconsistent")
    stable = read("configmap", stable_name)
    stable_record = json.loads(stable["data"]["record.json"])
    execution = json.loads(stable["data"]["execution-plan.json"])
    forward = execution["forward"]
    manifest_sha = token(forward["manifestSha"], SHA)
    manifest_digest = token(forward["manifestDigest"], DIGEST)
    if (stable.get("immutable") is not True or stable_record["recordDigest"] != digest or
            stable_record["component"] != "api" or execution["component"] != "api" or
            not manifest_sha or not manifest_digest or stable_record["forwardManifestDigest"] != manifest_digest):
        raise ValueError("stable monitor record is not bound to the expected identity")
    stable_summary = {"recordDigest": digest, "configSha": token(forward["configSha"], SHA),
                      "manifestSha": manifest_sha, "manifestDigest": manifest_digest,
                      "ociRevision": token(forward["ociRevision"], SHA),
                      "image": token(forward["imageRef"], IMAGE)}
    canonical = canonical_stable_target(stable["data"], stable_summary)
    if canonical["recordDigest"] == target:
        candidate, source = canonical, "stable_monitor"
    else:
        target_record = read("configmap", "fugue-guardian-record-api-global-" + target[7:23])
        candidate = json.loads(target_record["data"]["guardian-record.json"])
        if (target_record.get("immutable") is not True or candidate["recordDigest"] != target or
                candidate["component"] != "api" or candidate["group"] != "global"):
            raise ValueError("candidate release record is not bound to the expected identity")
        source = "published_candidate"
    for obj in (monitor, desired):
        require_unchanged("configmap", obj)
    # Guardian periodically refreshes its observation time, health evidence,
    # and status checksum without changing which release it has accepted.
    # Bind the same object and every published release/receipt reference,
    # not the resource version of those unrelated health refreshes.
    final_status = read("configmap", "fugue-release-status-api-global")
    if (status["metadata"]["uid"] != final_status["metadata"]["uid"] or
            guardian_identity(final_status) != guardian):
        raise ObservationChanged("Guardian release identity changed during observation")

    return {
        "stable": {**stable_summary, "guardianRecordDigest": canonical["recordDigest"]},
        "desired": {"recordDigest": target, "configSha": token(candidate["configSha"], SHA),
                    "imageDigest": token(candidate["imageDigest"], DIGEST),
                    "lkgRecordDigest": token(candidate["lkgRecordDigest"], DIGEST), "source": source},
        "guardian": guardian,
    }


INPUT_ERRORS = (KeyError, AttributeError, TypeError, ValueError, OSError, subprocess.TimeoutExpired)


def observation_attempt(read):
    stage = "runtime"

    def checked_read(resource, name=None, *, selector=None):
        nonlocal stage
        # Known resource kinds/names only; never print exception payloads,
        # returned manifests, runner environment, or tenant data.
        stage = resource if name is None else f"{resource}/{name}"
        return read(resource, name, selector=selector)

    def require_unchanged(resource, obj):
        nonlocal stage
        meta = obj["metadata"]
        current = checked_read(resource, meta["name"])
        stage = f"recheck {stage}"
        if current["metadata"]["resourceVersion"] != meta["resourceVersion"]:
            raise ObservationChanged("Deployment or release pointers changed during observation")

    def detail(error, fallback):
        return f"{stage}: {error if isinstance(error, ObservationError) else fallback}"

    try:
        deployment, report = runtime_snapshot(checked_read, require_unchanged)
        try:
            records = release_records(checked_read, require_unchanged)
        except ObservationChanged:
            raise
        except INPUT_ERRORS as error:
            # A checked runtime snapshot is not proof of a recovered release.
            failure = detail(error, "release records not bound or malformed")
            require_unchanged("deployment", deployment)
            raise IncompleteIdentity(failure, report) from None
        require_unchanged("deployment", deployment)
        return {**report, **records, "releaseRecordsVerified": True}
    except ObservationChanged as error:
        raise ObservationChanged(detail(error, "")) from None
    except IncompleteIdentity:
        raise
    except INPUT_ERRORS as error:
        raise ObservationError(detail(error, "runtime identity missing or malformed")) from None


def snapshot(read=get):
    # Discard mixed snapshots. Retry only a known concurrent update, not a
    # permission, connection, decoding, or integrity failure.
    for attempt in range(3):
        try:
            return observation_attempt(read)
        except ObservationChanged:
            if attempt == 2:
                raise


def runtime_snapshot(checked_read, require_unchanged):

    deployment = checked_read("deployment", "fugue-fugue-api")
    metadata = deployment["metadata"]
    template = deployment["spec"]["template"]

    def annotations(obj):
        obj = obj.get("annotations", {})
        return {"configSha": token(obj.get("fugue.pro/production-config-sha"), SHA),
                "ociRevision": token(obj.get("fugue.pro/oci-revision"), SHA),
                "manifestSha": token(obj.get("fugue.pro/source-commit"), SHA)}

    def image(containers):
        values = [item for item in containers if item["name"] == "api"]
        if len(values) != 1:
            raise ValueError("API container is missing or ambiguous")
        return token(values[0].get("image"), IMAGE)

    def owned(items, uid):
        return [item for item in items if any(ref.get("uid") == uid and ref.get("controller") is True
                                              for ref in item["metadata"].get("ownerReferences", []))]

    selector = "app.kubernetes.io/component=api"
    sets = owned(checked_read("replicasets", selector=selector)["items"], metadata["uid"])
    pods = checked_read("pods", selector=selector)["items"]
    attached = [pod for rs in sets for pod in owned(pods, rs["metadata"]["uid"])]
    report = {
        "schema": "fugue.api-release-identity-observation/v1",
        "deployment": {"generation": metadata["generation"],
                       "observedGeneration": deployment["status"].get("observedGeneration"),
                       "readyReplicas": deployment["status"].get("readyReplicas", 0),
                       **annotations(metadata), "template": annotations(template["metadata"]),
                       "image": image(template["spec"]["containers"])},
        "pods": [{"terminating": bool(pod["metadata"].get("deletionTimestamp")),
                  **annotations(pod["metadata"]),
                  "containers": [{"ready": item.get("ready") is True,
                                  "imageID": token(item.get("imageID"), IMAGE_ID)}
                                 for item in pod.get("status", {}).get("containerStatuses", []) if item["name"] == "api"]}
                 for pod in attached if pod.get("status", {}).get("phase") not in ("Succeeded", "Failed")],
    }
    require_unchanged("deployment", deployment)
    return deployment, report


if __name__ == "__main__":
    try:
        report = snapshot()
        if report["guardian"]["state"] == "recovery_required":
            # Bounded diagnostics are not a release or recovery receipt.
            report["recentGuardianRecoveryStage"] = read_guardian_recovery_stage()
        print(json.dumps(report, sort_keys=True))
    except IncompleteIdentity as error:
        print(json.dumps({**error.report, "releaseRecordsVerified": False,
                          "releaseRecordsError": str(error)}, sort_keys=True))
        sys.exit("API runtime identity captured; " + str(error))
    except ObservationError as error:
        sys.exit(f"API release identity observation incomplete: {error}")
