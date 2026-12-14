"""Renew the reviewed platform certificate without depending on public HTTPS."""

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
import fcntl
import hashlib
import http.client
import ipaddress
import json
import os
from pathlib import Path
import re
import secrets
import selectors
import ssl
import subprocess
import sys
import tempfile
import time
import urllib.request

ACME_REVISION = "40290ad42a37aba57eb246e507c11944a52c0f68"
ACME_SHA256 = "c46b41a61c96f67d424e4b4e476907c964b81d53cf94358a9c1d363a4f99c3a4"
CA = "https://acme-v02.api.letsencrypt.org/directory"
CHALLENGES = "/v1/dns/acme-challenges"
REVISION = "fugue.pro/platform-wildcard-source"
NAME = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
UID = r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}"


class RenewalError(Exception):
    pass


def capture(command, *, data=None, timeout=20):
    return subprocess.run(command, input=data, capture_output=True, timeout=timeout)


def hostname(value):
    return 0 < len(value) <= 253 and "." in value and all(
        re.fullmatch(NAME, label) for label in value.split(".")
    )


def config(path):
    value = json.loads(Path(path).read_text())
    fields = {"schema", "domain", "namespace", "namespace_uid", "api_service", "api_service_uid",
              "tls_secret", "tls_secret_uid", "authorities", "edge_addresses", "probe_host",
              "probe_path", "renew_before_days"}
    if "additional_probes" in value:
        fields.add("additional_probes")
    if set(value) != fields or value["schema"] != "fugue.platform-wildcard-renewal/v1":
        raise RenewalError("invalid renewal declaration")
    for field in ("namespace", "api_service", "tls_secret"):
        if not re.fullmatch(NAME, value[field]):
            raise RenewalError("invalid Kubernetes target name")
        if not re.fullmatch(UID, value[field + "_uid"]):
            raise RenewalError("invalid Kubernetes target UID")
    if (not hostname(value["domain"]) or not hostname(value["probe_host"]) or
            value["probe_host"].split(".", 1)[1] != value["domain"] or
            not re.fullmatch(r"/[a-zA-Z0-9/_-]{1,100}", value["probe_path"]) or
            type(value["renew_before_days"]) is not int or not 14 <= value["renew_before_days"] <= 45):
        raise RenewalError("invalid certificate identity or renewal window")
    additional = value.get("additional_probes", [])
    if (not isinstance(additional, list) or len(additional) > 8 or any(
            not isinstance(probe, dict) or set(probe) != {"host", "path"} or
            not isinstance(probe["host"], str) or not hostname(probe["host"]) or
            probe["host"].split(".", 1)[1] != value["domain"] or
            not isinstance(probe["path"], str) or not re.fullmatch(r"/[a-zA-Z0-9/_-]{0,100}", probe["path"])
            for probe in additional) or len({value["probe_host"], *(probe["host"] for probe in additional)}) != len(additional) + 1):
        raise RenewalError("invalid additional public ingress probes")
    for field in ("authorities", "edge_addresses"):
        entries = value[field]
        if (not isinstance(entries, list) or not 1 <= len(entries) <= 16 or
                len(set(entries)) != len(entries) or any(
                    not ipaddress.ip_address(address).is_global or str(ipaddress.ip_address(address)) != address
                    for address in entries)):
            raise RenewalError("invalid declared public addresses")
    return value


class Cluster:
    def __init__(self, declared):
        self.declared = declared

    def get(self, kind, name, uid):
        result = capture(["kubectl", "--request-timeout=10s", "-n", self.declared["namespace"],
                          "get", kind, name, "-o", "json"])
        if result.returncode:
            raise RenewalError("cannot read declared Kubernetes " + kind)
        value = json.loads(result.stdout)
        if value["metadata"]["uid"] != uid or value["metadata"]["name"] != name:
            raise RenewalError("live Kubernetes " + kind + " identity differs")
        return value

    def secret(self):
        value = self.get("secret", self.declared["tls_secret"], self.declared["tls_secret_uid"])
        if value.get("type") != "kubernetes.io/tls" or value.get("immutable") is True:
            raise RenewalError("declared TLS Secret is not a mutable TLS pair")
        return value

    def publish(self, old, certificate, key, revision):
        metadata = old["metadata"]
        annotations = dict(metadata.get("annotations", {}))
        annotations.pop("kubectl.kubernetes.io/last-applied-configuration", None)
        annotations[REVISION] = revision
        patch = [
            {"op": "test", "path": "/metadata/uid", "value": metadata["uid"]},
            {"op": "test", "path": "/metadata/resourceVersion", "value": metadata["resourceVersion"]},
            {"op": "add", "path": "/data/tls.crt", "value": base64.b64encode(certificate).decode()},
            {"op": "add", "path": "/data/tls.key", "value": base64.b64encode(key).decode()},
            {"op": "add", "path": "/metadata/annotations", "value": annotations},
        ]
        result = capture(["kubectl", "--request-timeout=10s", "-n", self.declared["namespace"],
                          "patch", "secret", self.declared["tls_secret"], "--type=json",
                          "--patch-file=/dev/stdin", "-o", "name"], data=json.dumps(patch).encode())
        actual = self.secret()
        if (actual["data"].get("tls.crt") != patch[2]["value"] or
                actual["data"].get("tls.key") != patch[3]["value"] or
                actual["metadata"].get("annotations", {}).get(REVISION) != revision):
            if result.returncode:
                raise RenewalError("TLS Secret compare-and-swap failed or its outcome is unknown")
            raise RenewalError("TLS Secret readback differs from the submitted release")

    @contextmanager
    def tunnel(self):
        service = self.declared["api_service"]
        value = self.get("service", service, self.declared["api_service_uid"])
        if value["spec"].get("type") not in ("ClusterIP", "NodePort") or not any(
                port["port"] == 80 and port.get("protocol") == "TCP" and port.get("targetPort") == 8080
                for port in value["spec"]["ports"]):
            raise RenewalError("private certificate challenge API Service differs")
        with subprocess.Popen(["kubectl", "-n", self.declared["namespace"], "port-forward",
                               "--address", "127.0.0.1", "service/" + service, ":80"],
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as tunnel:
            try:
                with selectors.DefaultSelector() as selector:
                    selector.register(tunnel.stdout, selectors.EVENT_READ)
                    deadline = time.monotonic() + 15
                    pending = b""
                    match = None
                    while time.monotonic() < deadline:
                        if not selector.select(timeout=max(0, deadline - time.monotonic())):
                            break
                        chunk = os.read(tunnel.stdout.fileno(), 4096)
                        if not chunk:
                            break
                        pending += chunk
                        lines = pending.split(b"\n")
                        pending = lines.pop()
                        for line in lines:
                            match = re.fullmatch(rb"Forwarding from 127\.0\.0\.1:([0-9]{1,5}) -> [0-9]+\r?", line)
                            if match:
                                break
                        if match:
                            break
                        if len(pending) > 4096:
                            raise RenewalError("private certificate challenge API tunnel output malformed")
                if not match:
                    raise RenewalError("private certificate challenge API tunnel did not bind before timeout")
                yield int(match[1])
            finally:
                if tunnel.poll() is None:
                    tunnel.terminate()
                try:
                    tunnel.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    tunnel.kill()
                    tunnel.wait()


def request(port, method, path, body=None):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=12)
    token = os.environ.get("FUGUE_WILDCARD_DNS_KEY") or os.environ.get("FUGUE_API_KEY")
    if not token:
        raise RenewalError("certificate challenge credential is unavailable")
    try:
        connection.request(method, path, body=json.dumps(body) if body else None,
                           headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
        response = connection.getresponse()
        if method == "DELETE" and response.status in (200, 404):
            return None
        if response.status != (201 if method == "POST" else 200):
            raise RenewalError(f"private certificate challenge API {method} returned HTTP {response.status}")
        return json.loads(response.read(1 << 20))
    finally:
        connection.close()


def query(address, name, kind, transport):
    command = ["host", "-v", "-r", "-R", "1", "-W", "2", "-t", kind]
    if transport == "tcp":
        command.append("-T")
    result = capture([*command, name, address], timeout=5)
    output = result.stdout.decode(errors="replace")
    if (result.returncode or "status: NOERROR," not in output or
            not re.search(r"^;; flags: (?=[^;]*\baa\b)(?![^;]*\btc\b)[^;]+;", output, re.MULTILINE)):
        return []
    answers = output.partition(";; ANSWER SECTION:\n")[2].split("\n\n", 1)[0]
    return [row[4] for line in answers.splitlines() if len(row := line.split(None, 4)) == 5
            and row[0].lower() == name.lower().rstrip(".") + "." and row[2:4] == ["IN", kind]]


def stage_challenge(declared, port, work, action, name, value):
    expected = "_acme-challenge." + declared["domain"]
    if name.rstrip(".").lower() != expected or not re.fullmatch(r"[A-Za-z0-9_-]{43}", value):
        raise RenewalError("ACME hook requested an undeclared challenge")
    state = work / value
    if action == "remove":
        if state.exists():
            challenge_id = state.read_text()
            if not re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", challenge_id):
                raise RenewalError("challenge cleanup identity differs")
            request(port, "DELETE", CHALLENGES + "/" + challenge_id)
            state.unlink()
        return
    challenge = request(port, "POST", CHALLENGES, {
        "zone": declared["domain"], "name": expected, "value": value, "ttl": 60,
        "owner": "platform-wildcard:" + declared["domain"], "expires_in_seconds": 1800,
    })["challenge"]
    if (challenge["zone"] != declared["domain"] or challenge["name"] != expected or
            challenge["value"] != value or not re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", challenge["id"])):
        raise RenewalError("certificate challenge write readback differs")
    state.write_text(challenge["id"])
    deadline = time.monotonic() + 12 * 60
    while time.monotonic() < deadline:
        if all(f'"{value}"' in query(address, expected, "TXT", transport)
               for address in declared["authorities"] for transport in ("udp", "tcp")):
            print("Observed exact ACME TXT on every declared authority over UDP and TCP", flush=True)
            return
        time.sleep(8)
    raise RenewalError("ACME TXT not published by all declared authoritative DNS servers")


def certificate_info(certificate, key, declared, work):
    cert_file, key_file, chain_file = [work / name for name in ("leaf.pem", "key.pem", "chain.pem")]
    leaves = re.findall(rb"-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----", certificate, re.S)
    if len(leaves) < 2:
        return None
    cert_file.write_bytes(leaves[0] + b"\n")
    chain_file.write_bytes(b"\n".join(leaves[1:]) + b"\n")
    key_file.write_bytes(key)
    leaf = capture(["openssl", "x509", "-in", str(cert_file), "-noout", "-ext", "subjectAltName"])
    names = re.findall(rb"DNS:([^,\s]+)", leaf.stdout)
    if leaf.returncode or sorted(names) != sorted(name.encode() for name in
                                                    (declared["domain"], "*." + declared["domain"])):
        return None
    verify = capture(["openssl", "verify", "-purpose", "sslserver", "-verify_hostname",
                      declared["probe_host"], "-untrusted", str(chain_file), str(cert_file)])
    public = capture(["openssl", "x509", "-in", str(cert_file), "-noout", "-pubkey"])
    derived = capture(["openssl", "pkey", "-in", str(key_file), "-pubout", "-passin", "pass:"])
    if verify.returncode or public.returncode or derived.returncode or public.stdout != derived.stdout:
        return None
    der = capture(["openssl", "x509", "-in", str(cert_file), "-outform", "DER"])
    if der.returncode:
        return None
    fresh = capture(["openssl", "x509", "-in", str(cert_file), "-noout", "-checkend",
                     str(declared["renew_before_days"] * 86400)])
    return {"fingerprint": hashlib.sha256(der.stdout).hexdigest(), "fresh": fresh.returncode == 0}


def fence(declaration, revision):
    relative = declaration.relative_to(Path.cwd())
    if not re.fullmatch(r"[a-f0-9]{40}", revision) or capture(["git", "rev-parse", "HEAD"]).stdout.decode().strip() != revision:
        raise RenewalError("renewal checkout does not match the requested release")
    result = capture(["git", "fetch", "--no-tags", "origin", "main"], timeout=45)
    inputs = [str(relative), "deploy/environments/production/platform-wildcard", "scripts/renew_platform_wildcard.py",
              "scripts/dns_platform_wildcard.sh", "scripts/renew_platform_wildcard_ci.sh",
              "scripts/verify_dns_configuration_revision.py", "scripts/platform_acme_signer.py",
              "scripts/publish_platform_acme_lease.py", "scripts/reconcile_dns_transport.py",
              "scripts/recover_dns_transport.py", "scripts/check_unselected_dns_roll.py",
              "cmd/fugue-dns-observation-verify", "internal/dnsserver", "internal/platformconfig", "go.mod", "go.sum"]
    if result.returncode or capture(["git", "diff", "--quiet", revision, "FETCH_HEAD", "--", *inputs]).returncode:
        raise RenewalError("current main no longer proves this exact renewal declaration")
    from scripts.verify_dns_configuration_revision import workflow_projection
    jobs = ["platform_wildcard_renewal"]
    sources = [capture(["git", "show", ref + ":.github/workflows/ci.yml"]).stdout.decode()
               for ref in (revision, "FETCH_HEAD")]
    if workflow_projection(sources[0], jobs) != workflow_projection(sources[1], jobs):
        raise RenewalError("current main changed the renewal workflow")


def install_acme(work):
    source = f"https://raw.githubusercontent.com/acmesh-official/acme.sh/{ACME_REVISION}/acme.sh"
    with urllib.request.urlopen(source, timeout=15) as response:
        raw = response.read(512_000)
    if hashlib.sha256(raw).hexdigest() != ACME_SHA256:
        raise RenewalError("ACME client digest differs")
    program = work / "acme.sh"
    program.write_bytes(raw)
    return program


def issue(declared, home, work, port, declaration):
    program = install_acme(work)
    state = work / "challenges"
    state.mkdir()
    hooks = work / "dnsapi"
    hooks.mkdir()
    (hooks / "dns_platform_wildcard.sh").write_bytes(Path("scripts/dns_platform_wildcard.sh").read_bytes())
    args = ["sh", str(program), "--home", str(home), "--server", CA]
    active = declaration.with_name("readers-active.json")
    signed = port is None
    if signed and not (work / "verify-acme").is_file():
        build_acme_verifier(work / "verify-acme")
    env = {**os.environ, "FUGUE_WILDCARD_PORT": "" if signed else str(port), "FUGUE_WILDCARD_STATE": str(state),
           "FUGUE_WILDCARD_CONFIG": str(declaration), "FUGUE_WILDCARD_PYTHON": sys.executable,
           "FUGUE_WILDCARD_CHECKOUT": str(Path.cwd())}
    if signed:
        env.update(FUGUE_WILDCARD_ACTIVE=str(active), FUGUE_WILDCARD_SIGNER=str(home / "signer"),
                   FUGUE_WILDCARD_VERIFIER=str(work / "verify-acme"))
    domain = declared["domain"]
    try:
        result = subprocess.run([*args, "--issue", "--dns", "dns_platform_wildcard", "-d", "*." + domain,
                                 "-d", domain, "--dnssleep", "5", "--keylength", "ec-256"],
                                env=env, timeout=26 * 60)
        if result.returncode not in (0, 2):
            raise RenewalError("ACME issuance did not complete; see the challenge or CA stage above")
    finally:
        if signed:
            try:
                project_active(declaration, declared, home / "signer", work / "verify-acme",
                               os.environ.get("GITHUB_SHA", ""), [])
            except (RenewalError, ValueError, OSError, RuntimeError, subprocess.SubprocessError):
                print("Signed ACME TXT cleanup unavailable; the original lease still expires", flush=True)
        else:
            for entry in state.iterdir():
                try:
                    stage_challenge(declared, port, state, "remove", "_acme-challenge." + domain, entry.name)
                except (RenewalError, OSError, http.client.HTTPException):
                    print("ACME TXT cleanup unavailable; the original lease still expires", flush=True)
    # acme.sh remembers install paths for future renewals. Keep them in the
    # private account directory, not a temporary directory that disappears.
    export = home / "export"
    export.mkdir(mode=0o700, exist_ok=True)
    cert_file, key_file = export / "issued.pem", export / "issued.key"
    result = capture([*args, "--install-cert", "-d", "*." + domain, "--ecc",
                      "--fullchain-file", str(cert_file), "--key-file", str(key_file)])
    if result.returncode:
        raise RenewalError("ACME did not provide the issued certificate files")
    return cert_file.read_bytes(), key_file.read_bytes()


def observe_https(declared, fingerprint):
    context = ssl.create_default_context()
    def observe(target):
        address, name, path = target
        conn = http.client.HTTPSConnection(name, timeout=5, context=context)
        connect = conn._create_connection
        conn._create_connection = lambda endpoint, *args, **kwargs: connect((address, endpoint[1]), *args, **kwargs)
        result = {"address": address, "hostname": name, "tls_matches": False, "http_status": None}
        try:
            conn.connect()
            result["tls_matches"] = hashlib.sha256(conn.sock.getpeercert(binary_form=True)).hexdigest() == fingerprint
            if not result["tls_matches"]:
                return result
            conn.request("GET", path)
            result["http_status"] = conn.getresponse().status
        except (OSError, http.client.HTTPException):
            pass
        finally:
            conn.close()
        return result
    probes = [(declared["probe_host"], declared["probe_path"])]
    probes.extend((p["host"], p["path"]) for p in declared.get("additional_probes", ()))
    targets = [(address, *probe) for address in declared["edge_addresses"] for probe in probes]
    with ThreadPoolExecutor(max_workers=min(16, len(targets))) as pool:
        return list(pool.map(observe, targets))


def serving(declared, fingerprint, *, observed=None):
    if observed is None:
        observed = observe_https(declared, fingerprint)
    if not all(row["tls_matches"] and row["http_status"] == 200 for row in observed):
        return False
    names = [declared["probe_host"], *(probe["host"] for probe in declared.get("additional_probes", ()))]
    for address in declared["authorities"]:
        for name in names:
            for transport in ("udp", "tcp"):
                answers = query(address, name, "A", transport)
                if not answers or not set(answers).issubset(declared["edge_addresses"]):
                    return False
    return True


def verify_active_readers(active, declared, verifier):
    """Check the real listener identity and authenticated checkpoint without a write."""
    from scripts import publish_platform_acme_lease as publisher

    build_acme_verifier(verifier)
    selected = publisher.validate_config(json.loads(active.read_text()), declared, active=True)
    with ThreadPoolExecutor(max_workers=len(selected["readers"])) as pool:
        list(pool.map(lambda item: publisher.reader(selected, item, verifier, require_selected=True),
                      selected["readers"]))
    print("Verified selected platform ACME readers and signed checkpoints (read-only)", flush=True)


def renew(declaration, revision, home):
    declared = config(declaration)
    cluster = Cluster(declared)
    cluster.get("namespace", declared["namespace"], declared["namespace_uid"])
    fence(declaration, revision)
    with tempfile.TemporaryDirectory(prefix="fugue-wildcard-") as location:
        work = Path(location)
        old = cluster.secret()
        current = certificate_info(base64.b64decode(old["data"]["tls.crt"]),
                                   base64.b64decode(old["data"]["tls.key"]), declared, work)
        active = declaration.with_name("readers-active.json")
        signed = active.is_file()
        if signed:
            # Run even when there is nothing to issue, so listener or checkpoint
            # drift can be caught before entering the renewal horizon.
            verify_active_readers(active, declared, work / "verify-acme")
        if current and current["fresh"]:
            fingerprint = current["fingerprint"]
            print("Existing TLS Secret meets the renewal horizon; no issuance requested", flush=True)
        else:
            with (nullcontext(None) if signed else cluster.tunnel()) as port:
                if port is not None:
                    request(port, "GET", CHALLENGES + "?zone=" + declared["domain"])
                certificate, key = issue(declared, home, work, port, declaration)
            issued = certificate_info(certificate, key, declared, work)
            if not issued or not issued["fresh"] or current and issued["fingerprint"] == current["fingerprint"]:
                raise RenewalError("issued key pair, DNS names, trust chain or renewal horizon is invalid")
            fence(declaration, revision)
            cluster.publish(old, certificate, key, revision)
            fingerprint = issued["fingerprint"]
            print(f"TLS Secret rotated and read back: revision={revision} sha256={fingerprint}", flush=True)
        deadline = time.monotonic() + 6 * 60
        last_observation = None
        while time.monotonic() < deadline:
            observation = observe_https(declared, fingerprint)
            if serving(declared, fingerprint, observed=observation):
                print(f"Verified live TLS and HTTPS on the declared edges and authoritative DNS: sha256={fingerprint}")
                return
            if observation != last_observation:
                print(json.dumps({"schema": "fugue.platform-wildcard-serving-progress/v1",
                                  "fingerprint": fingerprint, "https": observation}), flush=True)
                last_observation = observation
            time.sleep(10)
    raise RenewalError("published certificate has not converged to serving HTTPS and authoritative DNS")


def bootstrap_signer(declaration, revision, base, home):
    """Initial explicit signer declaration; never issue a certificate on this path."""
    if not base:
        return False
    if (not re.fullmatch(r"[a-f0-9]{40}", base) or
            capture(["git", "merge-base", "--is-ancestor", base, revision]).returncode):
        raise RenewalError("signer operation requires the exact push predecessor")
    signer = declaration.with_name("signer.json")
    paths = [str(x.relative_to(Path.cwd())) for x in (signer, declaration)]
    diff = capture(["git", "diff", "--name-status", "--no-renames", base, revision, "--", *paths])
    if diff.returncode:
        raise RenewalError("unable to select exact signer declaration")
    changes = diff.stdout.decode().splitlines()
    if not any(line.endswith("\t" + paths[0]) for line in changes):
        return False
    if changes != ["A\t" + paths[0]]:
        raise RenewalError("initial signer provisioning must be isolated from renewal and cannot rotate or delete a key")
    config(declaration)
    fence(signer, revision)
    from scripts.platform_acme_signer import provision_and_attest
    receipt = provision_and_attest(home / "signer", json.loads(signer.read_text()))
    print(json.dumps({**receipt, "revision": revision}), flush=True)
    return True


def reader_identities(config):
    """Image updates must keep the declared signer, authority and projection owners."""
    mutable = {"revision", "image", "diagnostic_renewer_image"}
    return {**config, "readers": [{k: v for k, v in reader.items() if k not in mutable}
                                   for reader in config["readers"]]}


def readers_preview(declaration, revision, base, home):
    """Check the exact inactive readers without placing an order or selecting them."""
    if not base:
        return False
    preview = declaration.with_name("readers-preview.json")
    paths = [str(x.relative_to(Path.cwd())) for x in (preview, declaration, declaration.with_name("signer.json"),
                                                       declaration.with_name("readers-active.json"))]
    result = capture(["git", "diff", "--name-status", "--no-renames", base, revision, "--", *paths])
    if result.returncode:
        raise RenewalError("unable to select exact ACME readers preview")
    changes = result.stdout.decode().splitlines()
    if not any(line.endswith("\t" + paths[0]) for line in changes):
        return False
    if changes not in (["A\t" + paths[0]], ["M\t" + paths[0]]):
        raise RenewalError("ACME readers preview must be isolated from active readers, signer and renewal")
    from scripts import publish_platform_acme_lease as publisher

    declared = config(declaration)
    Cluster(declared).get("namespace", declared["namespace"], declared["namespace_uid"])
    reader_config = publisher.validate_config(json.loads(preview.read_text()), declared)
    if changes == ["M\t" + paths[0]]:
        previous = capture(["git", "show", base + ":" + paths[0]])
        if previous.returncode:
            raise RenewalError("unable to verify the previous ACME readers preview")
        old = publisher.validate_config(json.loads(previous.stdout), declared)
        if reader_identities(old) != reader_identities(reader_config) or old == reader_config:
            raise RenewalError("ACME reader preview refresh requires an image or revision change on the same readers")
    ensure_current = lambda: fence(preview, revision)
    ensure_current()
    token = secrets.token_urlsafe(32)
    name = "_acme-challenge." + declared["domain"]
    with tempfile.TemporaryDirectory(prefix="fugue-platform-acme-verify-") as directory:
        verifier = str(Path(directory) / "verify")
        build_acme_verifier(verifier)
        try:
            try:
                receipts = publisher.project_all(reader_config, home / "signer", [token], verifier, fence_release=ensure_current,
                                                 require_unselected=True)
            except (ValueError, OSError, RuntimeError, subprocess.SubprocessError) as error:
                raise RenewalError("ACME reader preview could not verify identity, signed checkpoint, or projection") from error
            probes = [(row["pod_ip"], kind) for row in receipts for kind in ("udp", "tcp")]
            deadline = time.monotonic() + 180
            with ThreadPoolExecutor(max_workers=len(probes)) as pool:
                while time.monotonic() < deadline:
                    samples = list(pool.map(lambda item: query(item[0], name, "TXT", item[1]), probes))
                    if all(f'"{token}"' in sample for sample in samples):
                        break
                    time.sleep(5)
                else:
                    raise RenewalError("preview TXT did not reach every unselected reader over UDP and TCP")
        finally:
            ensure_current()
            publisher.clear_preview(reader_config, token)
        print(json.dumps({"schema": "fugue.platform-acme-preview/v1", "revision": revision,
              "public_traffic_selected": False, "readers": receipts, "transports": ["udp", "tcp"]}), flush=True)
    return True


def build_acme_verifier(path):
    compiled = capture(["go", "build", "-trimpath", "-o", str(path), "./cmd/fugue-dns-observation-verify"], timeout=480)
    if compiled.returncode:
        raise RenewalError("unable to build the pinned ACME DNS checkpoint verifier")


def project_active(declaration, declared, signer, verifier, revision, values):
    from scripts import publish_platform_acme_lease as publisher

    active = declaration.with_name("readers-active.json")
    reader_config = publisher.validate_config(json.loads(active.read_text()), declared, active=True)
    return publisher.project_all(reader_config, signer, values, verifier, require_selected=True,
                                 fence_release=lambda: fence(active, revision))


def signed_challenge(declaration, declared, state, signer, verifier, revision, action, name, value):
    expected = "_acme-challenge." + declared["domain"]
    if name.rstrip(".").lower() != expected or not re.fullmatch(r"[A-Za-z0-9_-]{43}", value):
        raise RenewalError("ACME hook requested an undeclared signed challenge")
    current = {entry.name for entry in state.iterdir()}
    if len(current) > 4 or any(not re.fullmatch(r"[A-Za-z0-9_-]{43}", token) for token in current):
        raise RenewalError("ACME signed challenge scratch state differs")
    values = sorted(current | {value} if action == "add" else current - {value})
    project_active(declaration, declared, signer, verifier, revision, values)
    entry = state / value
    if action == "remove":
        if value in current:
            entry.unlink()
        return
    entry.touch(mode=0o600, exist_ok=True)
    probes = [(address, kind) for address in declared["authorities"] for kind in ("udp", "tcp")]
    deadline = time.monotonic() + 180
    with ThreadPoolExecutor(max_workers=len(probes)) as pool:
        while time.monotonic() < deadline:
            samples = list(pool.map(lambda item: query(item[0], expected, "TXT", item[1]), probes))
            if all(all(f'"{token}"' in sample for token in values) for sample in samples):
                print("Observed complete exact signed ACME TXT on every declared authority over UDP and TCP", flush=True)
                return
            time.sleep(5)
    raise RenewalError("signed ACME TXT did not reach every declared public authority over UDP and TCP")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("declaration", nargs="?", type=Path)
    parser.add_argument("--revision")
    parser.add_argument("--base")
    parser.add_argument("--home", type=Path)
    parser.add_argument("--hook", nargs=3, metavar=("ACTION", "NAME", "VALUE"))
    args = parser.parse_args()
    os.umask(0o077)
    try:
        if args.hook:
            action, name, value = args.hook
            if action not in ("add", "remove"):
                raise RenewalError("invalid ACME hook action")
            declaration = Path(os.environ["FUGUE_WILDCARD_CONFIG"])
            declared = config(declaration)
            state = Path(os.environ["FUGUE_WILDCARD_STATE"])
            if os.environ.get("FUGUE_WILDCARD_PORT"):
                stage_challenge(declared, int(os.environ["FUGUE_WILDCARD_PORT"]), state, action, name, value)
            else:
                signed_challenge(declaration, declared, state, Path(os.environ["FUGUE_WILDCARD_SIGNER"]),
                                 Path(os.environ["FUGUE_WILDCARD_VERIFIER"]), os.environ.get("GITHUB_SHA", ""),
                                 action, name, value)
        else:
            if not args.declaration or not args.revision or not args.home:
                parser.error("declaration, revision and private ACME home are required")
            args.home.mkdir(mode=0o700, exist_ok=True)
            if args.home.is_symlink() or args.home.stat().st_uid != os.getuid() or args.home.stat().st_mode & 0o077:
                raise RenewalError("the ACME home is not private to the release runner")
            with (args.home / ".renewal.lock").open("a") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                declaration, home = args.declaration.resolve(), args.home.resolve()
                if not bootstrap_signer(declaration, args.revision, args.base, home) and not readers_preview(
                        declaration, args.revision, args.base, home):
                    renew(declaration, args.revision, home)
    except RenewalError as error:
        parser.exit(1, f"Platform wildcard renewal: {error}\n")
    except (ValueError, TypeError, AttributeError, KeyError, OSError, RuntimeError, subprocess.SubprocessError, http.client.HTTPException):
        parser.exit(1, "Platform wildcard renewal failed on malformed or unavailable input\n")


if __name__ == "__main__":
    main()
