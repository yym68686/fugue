"""Bind every privileged Fleet step to the manager's locked, durable Git attempt."""
import fcntl
import json
import os
from pathlib import Path
import re
import subprocess as sp

ROOT = Path("/var/lib/fugue-release-manager")


def require_attempt(*, push=False):
    head = os.environ["FUGUE_FLEET_COMMIT"]
    invocation = os.environ["INVOCATION_ID"]
    event = os.environ["FUGUE_FLEET_EVENT"]
    if (os.environ.get("FUGUE_COMPONENT_LEASE_OWNER") != "native" or os.environ.get("GITHUB_ACTIONS")
            or os.environ["FUGUE_FLEET_REF"] != "refs/heads/main" or os.environ["FUGUE_FLEET_ATTEMPT"] != "1"
            or not re.fullmatch(r"[0-9a-f]{40}", head) or not re.fullmatch(r"[0-9a-f]{32}", invocation)
            or os.environ["FUGUE_FLEET_RUN"] != "native-" + invocation or Path.cwd() != ROOT / "repo"
            or event not in ("push", "schedule") or push and event != "push"):
        raise ValueError("native Fleet attempt required")
    folder = ROOT / "records" / head / "fleet" if event == "push" else ROOT / "rounds" / invocation
    if folder.is_symlink() or folder.resolve() != folder or str(folder) != os.environ["FUGUE_FLEET_WORK"]:
        raise ValueError("wrong Fleet evidence path")
    receipt = json.loads((folder / "attempt.json").read_bytes())
    current = sp.check_output(["git", "rev-parse", "HEAD", "HEAD^"], text=True).splitlines()
    if (current != [head, os.environ["FLEET_BASE_SHA"]]
            or receipt != {"revision": head, "base": current[1], "event": event, "invocation": invocation}
            or (ROOT / "cursor").read_text().strip() != (current[1] if event == "push" else head)):
        raise ValueError("stale native Fleet record")
    if sp.check_output(["git", "ls-remote", "origin", "refs/heads/main"], text=True, timeout=45).split() != [head, "refs/heads/main"]:
        raise ValueError("superseded native Fleet attempt")
    with (ROOT / "poll.lock").open("r") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return head
    raise ValueError("the publisher no longer holds the native execution lock")
