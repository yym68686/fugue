#!/usr/bin/env python3
"""Publish node resource intent through the normal authenticated task protocol."""
import argparse
import datetime
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal/api"))
from node_resource_policy import validate

TASK = "reconcile-host-inotify-policy"


class API:
    def __init__(self, origin, token):
        parsed = urllib.parse.urlsplit(origin)
        if parsed.scheme != "https" or parsed.username or parsed.password or parsed.query or parsed.fragment:
            raise ValueError("policy API origin must be HTTPS without credentials")
        self.origin, self.token = origin.rstrip("/"), token

    def __call__(self, method, path, body=None):
        request = urllib.request.Request(self.origin + path, method=method, data=json.dumps(body).encode() if body is not None else None, headers={"Authorization": "Bearer " + self.token, "Content-Type": "application/json"})
        # Credentials must never follow an API redirect to another authority.
        class NoRedirect(urllib.request.HTTPRedirectHandler):
            def redirect_request(self, *args, **kwargs):
                return None
        try:
            with urllib.request.build_opener(NoRedirect).open(request, timeout=30) as response:
                if path == "/install/node-updater.sh":
                    return response.read().decode()
                return json.load(response)
        except urllib.error.HTTPError as exc:
            raise RuntimeError("node policy API %s %s returned %d" % (method, path.split("?")[0], exc.code)) from None


def version_number(value):
    return int(value[1:]) if isinstance(value, str) and re.fullmatch(r"v[1-9][0-9]*", value) else 0


def updater_canary_nodes(previous, current):
    """A node-only version raise has no local installer or fleet policy effect."""
    ignored = {"generation", "minimum_updater_version_by_node"}
    if {k: v for k, v in previous.items() if k not in ignored} != {k: v for k, v in current.items() if k not in ignored}:
        return None
    old = previous.get("minimum_updater_version_by_node", {})
    new = current.get("minimum_updater_version_by_node", {})
    if not isinstance(old, dict) or not isinstance(new, dict) or not old.keys() <= new.keys():
        return None
    changed = [node for node in new if new[node] != old.get(node)]
    floor = current.get("minimum_updater_version")
    if not changed or any(version_number(new[n]) <= version_number(old.get(n, floor)) for n in changed):
        return None
    return changed


def push_canary_nodes(config_path, current):
    if os.environ.get("EVENT_NAME") != "push":
        return None
    base = os.environ["BASE_SHA"]
    if not re.fullmatch("[0-9a-f]{40}", base):
        raise ValueError("exact push predecessor required")
    # Scheduled reconciliation and any change to the policy still cover all nodes.
    paths = subprocess.check_output(["git", "diff", "--name-status", "--no-renames", base, "HEAD", "--",
                                     str(config_path.parent), "scripts/install_local_node_resource_policy.py",
                                     "internal/api/node_resource_policy.py"], text=True).splitlines()
    if paths != ["M\t" + str(config_path)]:
        return None
    previous = json.loads(subprocess.check_output(["git", "show", base + ":" + str(config_path)]))
    return updater_canary_nodes(previous, current)


def publish(api, targets, policy, apply=False, wait_seconds=0, upgrade_updaters=False, minimum_updater_version=None,
            minimum_updater_version_by_node=None, canary_nodes=None):
    validate(policy)
    minimum = version_number(minimum_updater_version)
    if minimum_updater_version is not None and not minimum:
        raise ValueError("minimum_updater_version must be a numbered v release")
    if not targets or len(set(targets)) != len(targets):
        raise ValueError("explicit unique node target list required")
    overrides = {} if minimum_updater_version_by_node is None else minimum_updater_version_by_node
    if not isinstance(overrides, dict) or any(node not in targets or not version_number(version) or
                                               version_number(version) < minimum for node, version in overrides.items()):
        raise ValueError("minimum_updater_version_by_node must pin valid versions on declared targets")
    floors = {node: version_number(overrides[node]) if node in overrides else minimum for node in targets}
    deadline = time.monotonic() + wait_seconds
    remaining = set(targets if canary_nodes is None else canary_nodes)
    if not remaining or not remaining <= set(targets):
        raise ValueError("canary must be a declared target")
    submitted, results, upgrades = {}, {}, set()
    while remaining:
        updaters = api("GET", "/v1/node-updaters")["node_updaters"]
        by_node = {}
        upgrade_candidates = []
        for updater in updaters:
            if updater.get("status") != "active":
                continue
            stamp = updater.get("last_heartbeat_at") or updater.get("last_seen_at") or ""
            try:
                age = (datetime.datetime.now(datetime.timezone.utc) - datetime.datetime.fromisoformat(stamp.replace("Z", "+00:00"))).total_seconds()
            except ValueError:
                continue
            if age > 900:
                continue
            node = updater.get("cluster_node_name")
            if node not in remaining:
                continue
            if node in by_node:
                raise ValueError("multiple active updaters for target " + node)
            by_node[node] = updater
        for node in sorted(remaining):
            updater = by_node.get(node)
            if not updater:
                continue
            capabilities = updater.get("capabilities", [])
            if "standalone-host" in capabilities:
                # Cluster maintenance ends at the execution fence. This is
                # neither an old cluster agent nor a completed policy task.
                if (set(capabilities) != {"heartbeat", "standalone-host", "operate-edge-host"}
                        or node in submitted or node in upgrades):
                    raise RuntimeError("conflicting execution mode for " + node)
                results[node] = {"status": "excluded", "reason": "standalone-host"}
                remaining.remove(node)
                continue
            capable = TASK in capabilities
            current = version_number(updater.get("updater_version"))
            upgrade_needed = not capable or (upgrade_updaters and current < floors[node])
            if upgrade_needed and node not in upgrades and upgrade_updaters:
                upgrade_candidates.append((node, updater["id"], current))
            if not capable:
                continue
            if node not in submitted:
                task = api("POST", "/v1/node-update-tasks", {"node_updater_id": updater["id"], "type": TASK, "payload": {"policy_json": json.dumps(policy, sort_keys=True, separators=(",", ":")), "dry_run": "false" if apply else "true", "reason": "git-node-resource-policy"}})["task"]
                submitted[node] = task["id"]
            response = api("GET", "/v1/node-update-tasks?" + urllib.parse.urlencode({"task_id": submitted[node], "limit": 1}))
            tasks = response.get("tasks", [])
            if not tasks:
                continue
            task = tasks[0]
            if task["status"] in ("failed", "canceled"):
                raise RuntimeError("node policy task %s on %s %s: %s" % (task["id"], node, task["status"], task.get("error_message", "")))
            if task["status"] == "completed":
                results[node] = {"task_id": task["id"], "status": task["status"], "message": task.get("result_message", "")}
                if not upgrade_needed:
                    remaining.remove(node)
        # Publish configuration to all capable targets before depending on code
        # availability. A script download/build failure must not gate recovery.
        if upgrade_candidates:
            script = api("GET", "/install/node-updater.sh")
            match = re.search(r'^FUGUE_NODE_UPDATER_SCRIPT_VERSION="(v[1-9][0-9]*)"$', script, re.MULTILINE)
            served = version_number(match[1]) if match else 0
            for node, updater_id, current in upgrade_candidates:
                if served >= floors[node] and served > current and TASK in script:
                    api("POST", "/v1/node-update-tasks", {"node_updater_id": updater_id, "type": "upgrade-node-updater", "payload": {"target_version": match[1], "reason": "node-resource-policy-version"}})
                    upgrades.add(node)
        if not remaining:
            return results
        if time.monotonic() >= deadline:
            raise RuntimeError("node policy unverified; pending targets: " + ", ".join(sorted(remaining)))
        time.sleep(min(15, max(0, deadline - time.monotonic())))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("config")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--upgrade-updaters", action="store_true")
    parser.add_argument("--wait-seconds", type=int, default=900)
    args = parser.parse_args()
    config_path = Path(args.config)
    config = json.loads(config_path.read_text())
    policy = json.loads((config_path.parent / config["policy_file"]).read_text())
    token = os.environ.pop("FUGUE_API_KEY", "")
    if not token:
        raise ValueError("configuration writer credential missing")
    results = publish(API(config["origin"], token), config["nodes"], policy, args.apply, args.wait_seconds,
                      args.upgrade_updaters, config.get("minimum_updater_version"),
                      config.get("minimum_updater_version_by_node"), push_canary_nodes(config_path, config))
    print(json.dumps({"applied": args.apply, "results": results}, sort_keys=True))


if __name__ == "__main__":
    main()
