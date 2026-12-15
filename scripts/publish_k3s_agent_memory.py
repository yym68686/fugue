#!/usr/bin/env python3
"""Apply a declared Go runtime budget through the authenticated node updater."""
import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import time
import urllib.error
import urllib.parse
import urllib.request

TASK = "reconcile-k3s-agent-memory"
CAPABILITY = TASK
SCHEMA = "fugue.k3s-agent-memory/v1"


class API:
    def __init__(self, origin, token):
        parsed = urllib.parse.urlsplit(origin)
        if (parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password or
                parsed.path not in ("", "/") or parsed.query or parsed.fragment):
            raise ValueError("maintenance API origin must be HTTPS without credentials")
        self.origin, self.token = origin.rstrip("/"), token

    def __call__(self, method, path, body=None):
        data = json.dumps(body).encode() if body is not None else None
        request = urllib.request.Request(self.origin + path, method=method, data=data,
                                         headers={"Authorization": "Bearer " + self.token,
                                                  "Content-Type": "application/json"})

        class NoRedirect(urllib.request.HTTPRedirectHandler):
            def redirect_request(self, *args, **kwargs):
                return None

        try:
            with urllib.request.build_opener(NoRedirect).open(request, timeout=30) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            raise RuntimeError("maintenance API %s %s returned %d" %
                               (method, path.split("?", 1)[0], error.code)) from None


def version_number(value):
    return int(value[1:]) if isinstance(value, str) and re.fullmatch(r"v[1-9][0-9]*", value) else 0


def timestamp_age(stamp):
    try:
        observed = datetime.datetime.fromisoformat(stamp.replace("Z", "+00:00"))
    except (AttributeError, ValueError):
        return None
    return (datetime.datetime.now(datetime.timezone.utc) - observed).total_seconds()


def target_digest(memory_mib, gogc):
    content = "[Service]\nEnvironment=GOMEMLIMIT=%dMiB\nEnvironment=GOGC=%d\n" % (memory_mib, gogc)
    return "sha256:" + hashlib.sha256(content.encode()).hexdigest()


def target_updater(api, node):
    response = api("GET", "/v1/node-updaters")
    matches = []
    for updater in response.get("node_updaters", []):
        if updater.get("cluster_node_name") != node or updater.get("status") != "active":
            continue
        age = timestamp_age(updater.get("last_heartbeat_at") or updater.get("last_seen_at"))
        if age is None or age < 0 or age > 900:
            continue
        matches.append(updater)
    if len(matches) != 1:
        raise RuntimeError("expected exactly one fresh active updater for the declared node")
    updater = matches[0]
    if CAPABILITY not in updater.get("capabilities", []) or version_number(updater.get("updater_version")) < 55:
        raise RuntimeError("declared node updater has not advertised the memory maintenance capability")
    if not updater.get("id"):
        raise RuntimeError("active node updater has no identity")
    return updater


def create_task(api, updater_id, policy, dry_run, allow_restart):
    task = api("POST", "/v1/node-update-tasks", {
        "node_updater_id": updater_id,
        "type": TASK,
        "payload": {
            "policy_json": json.dumps(policy, sort_keys=True, separators=(",", ":")),
            "dry_run": "true" if dry_run else "false",
            "allow_restart": "true" if allow_restart else "false",
        },
    }).get("task", {})
    if not task.get("id"):
        raise RuntimeError("node updater did not return a maintenance task identity")
    return task["id"]


def wait_task(api, task_id, deadline, poll_seconds):
    path = "/v1/node-update-tasks?" + urllib.parse.urlencode({"task_id": task_id, "limit": 1})
    while time.monotonic() < deadline:
        tasks = api("GET", path).get("tasks", [])
        if tasks:
            if len(tasks) != 1 or tasks[0].get("id") != task_id:
                raise RuntimeError("maintenance result belongs to another task")
            task = tasks[0]
            if task.get("status") in ("failed", "canceled"):
                message = task.get("error_message") or task.get("result_message") or "no task detail"
                raise RuntimeError("node maintenance task %s: %s" % (task["status"], message))
            if task.get("status") == "completed":
                try:
                    result = json.loads(task.get("result_message", ""))
                except (TypeError, json.JSONDecodeError):
                    raise RuntimeError("node maintenance task completed without a verifiable result") from None
                return task, result
        time.sleep(min(poll_seconds, max(0, deadline - time.monotonic())))
    raise RuntimeError("node maintenance task was not verified before its bounded wait expired")


def publish(api, intent, wait_seconds=840, poll_seconds=12):
    node = intent.get("node")
    restore = intent.get("restore", False)
    memory_mib, gogc = intent.get("memory_mib"), intent.get("gogc")
    if (type(restore) is not bool or not isinstance(node, str) or not re.fullmatch(r"[a-z0-9][a-z0-9.-]{0,252}", node) or
            type(memory_mib) is not int or not 128 <= memory_mib <= 16384 or
            type(gogc) is not int or not 25 <= gogc <= 100):
        raise ValueError("declared node and Go runtime budget are invalid")
    deadline = time.monotonic() + wait_seconds
    updater = target_updater(api, node)
    preview_policy = {"schema": SCHEMA, "node": node, "memory_mib": memory_mib,
                      "gogc": gogc, "observe": True}
    preview_id = create_task(api, updater["id"], preview_policy, True, False)
    _, preview = wait_task(api, preview_id, deadline, poll_seconds)
    expected_target = target_digest(memory_mib, gogc)
    if (preview.get("state") != "preview" or preview.get("node") != node or
            preview.get("target") != expected_target or
            not re.fullmatch(r"[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}", preview.get("boot_id", "")) or
            not re.fullmatch(r"[a-f0-9]{32}", preview.get("before", "")) or
            not re.fullmatch(r"(absent|sha256:[a-f0-9]{64})", preview.get("previous", "")) or
            type(preview.get("available_mib")) is not int or preview["available_mib"] < 0 or
            type(preview.get("process_rss_mib")) is not int or preview["process_rss_mib"] <= 0 or
            type(preview.get("runtime_matches")) is not bool or
            preview.get("restarted") is not False):
        raise RuntimeError("node returned a preview that does not bind the declared target and live predecessor")
    # For removal the declared values identify the budget we are allowed to
    # undo. Reuse the ordinary read-only observation so an unrelated change
    # cannot be removed or mistaken for a completed rollback.
    if restore:
        if not preview["runtime_matches"] or preview["previous"] not in ("absent", expected_target):
            raise RuntimeError("declared rollback does not match the live managed budget")
        expected_target = "absent"
    if preview["previous"] == expected_target and preview["runtime_matches"]:
        return {"state": "unchanged", "node": node, "available_mib": preview["available_mib"],
                "process_rss_mib": preview["process_rss_mib"], "task_id": preview_id, "restarted": False}

    current = target_updater(api, node)
    if current["id"] != updater["id"]:
        raise RuntimeError("node updater identity changed between preview and apply")
    apply_policy = {"schema": SCHEMA, "node": node, "boot_id": preview["boot_id"],
                    "invocation_id": preview["before"], "previous": preview["previous"]}
    if restore:
        apply_policy["restore"] = True
    else:
        apply_policy.update(memory_mib=memory_mib, gogc=gogc)
    apply_id = create_task(api, updater["id"], apply_policy, False, True)
    task, applied = wait_task(api, apply_id, deadline, poll_seconds)
    if (applied.get("state") != "applied" or applied.get("node") != node or
            applied.get("previous") != preview["previous"] or applied.get("target") != expected_target or
            applied.get("before") != preview["before"] or applied.get("boot_id") != preview["boot_id"] or
            not re.fullmatch(r"[a-f0-9]{32}", applied.get("invocation_id", "")) or
            applied["invocation_id"] == preview["before"] or applied.get("restarted") is not True or
            applied.get("runtime_matches") is not True):
        raise RuntimeError("K3s agent restart did not produce the declared budget and a new verified process")
    if (type(applied.get("available_mib")) is not int or applied["available_mib"] < 0 or
            type(applied.get("process_rss_mib")) is not int or applied["process_rss_mib"] <= 0):
        raise RuntimeError("K3s agent restart omitted resident and available memory observations")
    return {"state": "applied", "node": node, "available_mib": preview["available_mib"],
            "task_id": apply_id, "completed_at": task.get("completed_at"),
            "process_rss_mib": applied["process_rss_mib"], "available_after_mib": applied["available_mib"],
            "before": applied["before"], "invocation_id": applied["invocation_id"],
            "target": applied["target"], "restarted": True}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("intent")
    parser.add_argument("--wait-seconds", type=int, default=840)
    parser.add_argument("--apply", action="store_true", required=True)
    args = parser.parse_args()
    intent = json.loads(Path(args.intent).read_text())
    if intent.get("schema") != "fugue.k3s-agent-memory-intent/v1" or intent.get("enabled") is not True:
        raise ValueError("explicit enabled Go runtime memory intent required")
    token = os.environ.pop("FUGUE_API_KEY", "")
    if not token:
        raise ValueError("maintenance API credential missing")
    print(json.dumps(publish(API(intent["origin"], token), intent, args.wait_seconds), sort_keys=True))


if __name__ == "__main__":
    main()
