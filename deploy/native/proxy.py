"""Use only the audited static proxy when its complete build inputs still match."""
import hashlib
import io
import json
from pathlib import Path
import re
import subprocess
import sys
import tarfile
import urllib.request


def checked(data, expected):
    if hashlib.sha256(data).hexdigest() != expected:
        raise ValueError("pinned host input changed")
    return data


def read_input(folder, filename, url, digest):
    cache = folder / digest
    if cache.is_file() and not cache.is_symlink():
        return checked(cache.read_bytes(), digest)
    with urllib.request.urlopen(url + filename, timeout=90) as response:
        if not response.geturl().startswith("https://"):
            raise ValueError("untrusted distribution service")
        content = checked(response.read(64 << 20), digest)
    cache.write_bytes(content)
    return content


def stage(directory, arch, cache, recipe):
    tree = subprocess.check_output(["git", "rev-parse", "HEAD:tests/edge-event"], text=True).strip()
    source = subprocess.check_output(["git", "remote", "get-url", "origin"], text=True).strip().removesuffix(".git")
    if (arch != recipe["arch"] or tree != recipe["buildTree"]
            or not re.fullmatch(r"https://github\.com/[\w.-]+/[\w.-]+", source)):
        raise ValueError("review and pin the new HAProxy toolchain, architecture and build inputs")
    base = source + "/releases/download/edge-host-" + recipe["revision"] + "/"
    cache.mkdir(exist_ok=True)
    raw = read_input(cache, "edge-host-linux-" + arch + ".tar.gz", base, recipe["archive"])
    with tarfile.open(fileobj=io.BytesIO(raw), mode="r:gz") as archive:
        manifest = json.loads(checked(archive.extractfile("manifest.json").read(), recipe["manifest"]))
        if (manifest["revision"] != recipe["revision"] or manifest["arch"] != arch
                or manifest["files"]["bin/haproxy"] != recipe["sha256"]):
            raise ValueError("wrong predecessor proxy")
        proxy = checked(archive.extractfile("bin/haproxy").read(), recipe["sha256"])
    (directory / "haproxy").write_bytes(proxy)
    (directory / "haproxy").chmod(0o755)
    original = read_input(cache, recipe["source"], base, recipe["sourceSHA256"])
    (directory / "haproxy-source.tar.gz").write_bytes(original)


if __name__ == "__main__":
    stage(Path(sys.argv[1]), sys.argv[2], Path("/cache/host-inputs"),
          json.loads(Path(__file__).with_name("haproxy.json").read_bytes()))
