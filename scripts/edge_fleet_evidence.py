"""Read small Fleet evidence from the authenticated workflow, including on self-hosted runners."""
import hashlib
import os
from urllib.request import Request, urlopen


def get(repo, path):
    request = Request(f"https://api.github.com/repos/{repo}/actions/{path}")
    # Blob storage receives a temporary redirect, never the workflow credential.
    token = os.environ.get("GITHUB_TOKEN") or os.environ["GH_TOKEN"]
    request.add_unredirected_header("Authorization", "Bearer " + token)
    with urlopen(request, timeout=20) as response:
        data = response.read((2 << 20) + 1)
    if len(data) > 2 << 20:
        raise ValueError("oversized Fleet evidence")
    return data


def archive(repo, artifact, *, run, head, name):
    source = artifact["workflow_run"]
    if (source["id"] != int(run) or source["head_sha"] != head or artifact["expired"]
            or artifact["name"] != name or type(artifact["id"]) is not int or artifact["id"] <= 0):
        raise ValueError("unbound Fleet evidence")
    data = get(repo, f"artifacts/{artifact['id']}/zip")
    if "sha256:" + hashlib.sha256(data).hexdigest() != artifact["digest"]:
        raise ValueError("Fleet archive digest changed")
    return data
