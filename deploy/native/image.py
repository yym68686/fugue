"""Compose reproducible amd64 OCI manifests from pinned, verified runtime layers."""
import gzip
import hashlib
import http.client
import io
import json
import ssl
import tarfile
from pathlib import Path
from urllib.parse import urlsplit, urlencode

OCI = "application/vnd.oci.image."
# Keep only OS, CA and third-party tools, rebuilding all first-party files.
LAYERS = {
    "api": (15, range(7)),
    "telemetry": (4, [0, 1, 2]),
    "fixed-worker": (11, [0, 1, 2, 10]),
    "schema": (2, [0]),
    "controller": (10, [*range(7), 9]),
    "release-guardian": (7, [0, 1, 2, 5]),
}


def digest(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def encode(obj):
    return json.dumps(obj, separators=(",", ":"), sort_keys=True).encode()


def checked(data, expected):
    if digest(data) != expected:
        raise ValueError("content digest mismatch")
    return json.loads(data)


def payload(dockerfile, output, trust, public=None):
    files = {}
    stage = dockerfile.read_text().rsplit("\nFROM ", 1)[-1]
    directory = Path("/")
    for line in stage.splitlines():
        fields = line.split()
        if not fields:
            continue
        if fields[0] == "WORKDIR":
            directory = Path(fields[1])
        if fields[0] != "COPY" or fields[1] in ("--from=registry", "--from=kubectl", "--from=caddy"):
            continue
        binary = fields[1] == "--from=build"
        for source in fields[2 if binary else 1:-1]:
            if source == "/etc/ssl/certs/ca-certificates.crt":
                continue
            path = output / Path(source).name if binary else Path(source)
            target = directory / fields[-1]
            if fields[-1].endswith("/"):
                target /= path.name
            if not path.is_file() or path.is_symlink() or ".." in target.parts:
                raise ValueError("invalid release input " + source)
            files[str(target).lstrip("/")] = (path.read_bytes(), 0o755 if binary else 0o644)
    if trust:
        files["etc/fugue-release/origin.pem"] = (trust.read_bytes(), 0o644)
    if public:
        files["etc/fugue-release/edge-host.der"] = (public.read_bytes(), 0o644)
    data = io.BytesIO()
    with tarfile.open(fileobj=data, mode="w") as archive:
        for path, (content, mode) in sorted(files.items()):
            info = tarfile.TarInfo(path)
            info.mode, info.size = mode, len(content)
            archive.addfile(info, io.BytesIO(content))
    return data.getvalue()


class Origin:
    def __init__(self, host, port, ca):
        self.host, self.port = host, port
        self.ctx = ssl.create_default_context(cafile=str(ca))

    def request(self, method, path, statuses, body=None, mime="application/octet-stream"):
        if method in ("GET", "HEAD"):
            connection = http.client.HTTPSConnection(self.host, context=self.ctx, timeout=60)
        else:
            connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=120)
        try:
            connection.request(method, path, body=body, headers={
                "Content-Type": mime, "Accept": OCI+"index.v1+json, "+OCI+"manifest.v1+json"
            })
            response = connection.getresponse()
            result = response.read()
            if response.status not in statuses:
                raise RuntimeError(f"{method} {path.split('?')[0]} returned {response.status}")
            return response.status, response.getheader("Location"), result
        finally:
            connection.close()

    def upload(self, repo, data, mime):
        key = digest(data)
        if self.request("HEAD", f"/v2/{repo}/blobs/{key}", [200, 404])[0] == 404:
            _, location, _ = self.request("POST", f"/v2/{repo}/blobs/uploads/", [202])
            url = urlsplit(location)
            if not url.path.startswith(f"/v2/{repo}/blobs/uploads/"):
                raise ValueError("invalid intake path")
            path = url.path + "?" + (url.query + "&" if url.query else "") + "digest=" + key
            self.request("PUT", path, [201], data)
        return {"digest": key, "mediaType": OCI + mime, "size": len(data)}

    def retain(self, repo, remote, layer):
        key, size = layer["digest"], layer["size"]
        if layer["mediaType"] != OCI + "layer.v1.tar+gzip" or not 0 < size <= 64 << 20:
            raise ValueError("unexpected runtime layer")
        if self.request("HEAD", f"/v2/{repo}/blobs/{key}", [200, 404])[0] == 200:
            return
        path = f"/v2/{remote.repository}/blobs/{key}"
        status, _, data = remote.request("GET", path, "application/octet-stream", size)
        if status != 200 or len(data) != size or digest(data) != key:
            raise ValueError("runtime layer failed verification")
        self.upload(repo, data, "layer.v1.tar+gzip")

    def publish(self, name, runtime, plan, output, ca):
        host, repo = runtime["repository"].split("/", 1)
        source, key = runtime["base"].split("@")
        base_host, base = source.split("/", 1)
        if host != self.host:
            raise ValueError("wrong publication origin")
        remote = None
        if base_host != host:
            # Only a digest pinned by the installed manager can contribute
            # OS / CA layers and the capability-stripped upstream Caddy.
            # The existing reader verifies TLS, redirects and OCI digests.
            if name not in ("telemetry", "fixed-worker"):
                raise ValueError("unapproved external runtime")
            from scripts.verify_registry_image import RegistryClient
            remote = RegistryClient(base_host, base, 300, 70, 2, 1, False)
        if not key.startswith("sha256:") or len(key) != 71:
            raise ValueError("wrong runtime origin")

        def fetch(key, kind="manifests"):
            if remote is None:
                return checked(self.request("GET", f"/v2/{base}/{kind}/{key}", [200])[2], key)
            if kind == "manifests":
                return remote.manifest(key)[0]
            return json.loads(remote.blob(key, manifest["config"]["size"], True))

        manifest = fetch(key)
        if "manifests" in manifest:
            entry, = [m for m in manifest["manifests"] if m.get("platform", {}).get("architecture") == "amd64"
                      and m["platform"]["os"] == "linux"]
            manifest = fetch(entry["digest"])
        config = fetch(manifest["config"]["digest"], "blobs")
        labels = config["config"]["Labels"]
        total, keep = LAYERS[name]
        if (labels.get("org.opencontainers.image.revision") != runtime["baseRevision"] or
                config["architecture"] != "amd64" or config["os"] != "linux" or
                len(manifest["layers"]) != total or len(config["rootfs"]["diff_ids"]) != total):
            raise ValueError("unexpected runtime layout")
        dockerfile = Path(runtime["dockerfile"])
        if digest(dockerfile.read_bytes()) != "sha256:" + runtime["dockerfileSHA256"]:
            raise ValueError("runtime recipe changed, review and repin base")
        layers = [manifest["layers"][i] for i in keep]
        for layer in layers:
            if remote is not None:
                self.retain(repo, remote, layer)
                continue
            if self.request("HEAD", f"/v2/{repo}/blobs/{layer['digest']}", [200, 404])[0] == 404:
                args = urlencode({"mount": layer["digest"], "from": base})
                self.request("POST", f"/v2/{repo}/blobs/uploads/?{args}", [201])
        public = Path("/var/lib/fugue-release-manager/keys/publication.der") if name == "api" else None
        data = payload(dockerfile, output, ca if name in ("release-guardian", "api") else None, public)
        config["rootfs"]["diff_ids"] = [config["rootfs"]["diff_ids"][i] for i in keep] + [digest(data)]
        history = [e for e in config.pop("history") if not e.get("empty_layer")]
        config["history"] = [history[i] for i in keep] + [{"created_by": "Fugue native build " + plan["headSha"]}]
        config.pop("created", None)
        labels["org.opencontainers.image.revision"] = plan["headSha"]
        labels["dev.fugue.release.plan"] = plan["planDigest"]
        labels["org.opencontainers.image.base.digest"] = key
        layers.append(self.upload(repo, gzip.compress(data, compresslevel=3, mtime=0), "layer.v1.tar+gzip"))
        media = OCI + "manifest.v1+json"
        raw = encode({"schemaVersion": 2, "mediaType": media, "layers": layers,
                      "config": self.upload(repo, encode(config), "config.v1+json")})
        self.put_immutable(repo, plan["headSha"], raw, media)
        return runtime["repository"] + "@" + digest(raw)

    def put_immutable(self, repo, revision, raw, media):
        path = f"/v2/{repo}/manifests/{revision}"
        status, _, prior = self.request("GET", path, [200, 404])
        if status == 200 and digest(prior) != digest(raw):
            raise ValueError("immutable source tag conflict")
        if status == 404:
            self.request("PUT", path, [201], raw, media)
        checked(self.request("GET", path, [200])[2], digest(raw))
