"""Dedicated runner-local Ed25519 signer for platform DNS-01 leases."""

import base64
import fcntl
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import tempfile
import time


PURPOSE = b"fugue/platform-acme-txt/v1\0"
SPKI = bytes.fromhex("302a300506032b6570032100")
DNS_LABEL = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"


def openssl(*args, data=None):
    try:
        result = subprocess.run(["openssl", *args], input=data, capture_output=True, timeout=10)
    except (OSError, subprocess.TimeoutExpired):
        raise ValueError("dedicated platform ACME signer subprocess unavailable") from None
    if result.returncode:
        raise ValueError("dedicated platform ACME signer rejected the operation")
    return result.stdout


def read_private(path):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as handle:
        info = os.fstat(handle.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_nlink != 1 or
                stat.S_IMODE(info.st_mode) != 0o600 or not 1 <= info.st_size <= 512):
            raise ValueError("dedicated ACME signing key is not privately owned")
        return handle.read(513)


def public_key(private):
    public = openssl("pkey", "-inform", "DER", "-pubout", "-outform", "DER", data=private)
    if not public.startswith(SPKI) or len(public) != len(SPKI) + 32:
        raise ValueError("dedicated ACME signing key is not Ed25519")
    return base64.b64encode(public[len(SPKI):]).decode()


def key_path(home, generation):
    if type(generation) is not int or not 1 <= generation <= 1000:
        raise ValueError("invalid ACME signer key generation")
    return home / f"platform-acme-ed25519-v{generation}.der"


def check_home(home):
    mode = home.lstat()
    if not stat.S_ISDIR(mode.st_mode) or mode.st_uid != os.getuid() or stat.S_IMODE(mode.st_mode) != 0o700:
        raise ValueError("ACME signer home is not private to the release runner")


def provision(home, generation):
    """Idempotent. An existing key is read, never silently overwritten."""
    home.mkdir(mode=0o700, exist_ok=True)
    check_home(home)
    with os.fdopen(os.open(home / ".signer.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600), "rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        path = key_path(home, generation)
        try:
            return public_key(read_private(path))
        except FileNotFoundError:
            pass
        private = openssl("genpkey", "-algorithm", "ED25519", "-outform", "DER")
        public = public_key(private)
        with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600), "wb") as handle:
            handle.write(private)
            handle.flush()
            os.fsync(handle.fileno())
        return public


def sign(home, generation, pinned_public, zone, release_id, parent_hash, fence, values, *, expires, now=None):
    now = int(time.time()) if now is None else now
    if (not isinstance(zone, str) or not 3 <= len(zone) <= 237 or
            not re.fullmatch(rf"(?:{DNS_LABEL}\.)+{DNS_LABEL}", zone) or
            not isinstance(release_id, str) or not re.fullmatch(r"[a-z0-9_]{1,128}", release_id) or
            not isinstance(parent_hash, str) or not re.fullmatch(r"sha256:[a-f0-9]{64}", parent_hash) or
            type(fence) is not int or not 1 <= fence < 2**63 or
            type(now) is not int or type(expires) is not int or not now < expires <= now + 1800 or
            not isinstance(values, list) or not 1 <= len(values) <= 4 or
            any(not isinstance(x, str) or not re.fullmatch(r"[A-Za-z0-9_-]{43}", x) for x in values) or
            len(set(values)) != len(values)):
        raise ValueError("invalid platform ACME TXT lease")
    # The lease signer only uses a reviewed, pinned key. Key replacement or
    # runner loss must not silently grant another key DNS write authority.
    check_home(home)
    private = read_private(key_path(home, generation))
    if public_key(private) != pinned_public:
        raise ValueError("ACME signer does not match the declared public key")
    body = json.dumps({"zone": zone, "release_id": release_id, "parent_hash": parent_hash, "fence": fence,
                       "issued_unix": now, "expires_unix": expires, "values": sorted(values)},
                      separators=(",", ":"), sort_keys=True).encode()
    # OpenSSL's one-shot Ed25519 operation needs a seekable input for the
    # public payload. Keep the private key on a pipe, never in argv or logs.
    with tempfile.TemporaryFile() as message:
        message.write(PURPOSE + body)
        message.seek(0)
        # Pass an already checked private-key snapshot on stdin. Named
        # temporary state is avoided for both the key and unsigned payload.
        try:
            result = subprocess.run(["openssl", "pkeyutl", "-sign", "-rawin", "-keyform", "DER",
                                     "-inkey", "/dev/stdin", "-in", f"/dev/fd/{message.fileno()}"],
                                    input=private, capture_output=True, timeout=10, pass_fds=(message.fileno(),))
        except (OSError, subprocess.TimeoutExpired):
            raise ValueError("dedicated platform ACME lease signing unavailable") from None
    if result.returncode or len(result.stdout) != 64:
        raise ValueError("dedicated platform ACME lease signing failed")
    return json.dumps({"payload": base64.b64encode(body).decode(),
                       "signature": base64.b64encode(result.stdout).decode()}, separators=(",", ":"))


def check_signature(public, envelope):
    """Independently verify a provisioning self-test using the public key."""
    raw = json.loads(envelope)
    with tempfile.TemporaryDirectory(prefix="fugue-acme-signer-test-") as directory:
        path = Path(directory)
        (path / "public").write_bytes(SPKI + base64.b64decode(public, validate=True))
        (path / "signature").write_bytes(base64.b64decode(raw["signature"], validate=True))
        (path / "message").write_bytes(PURPOSE + base64.b64decode(raw["payload"], validate=True))
        openssl("pkeyutl", "-verify", "-rawin", "-pubin", "-keyform", "DER", "-inkey", str(path / "public"),
                "-sigfile", str(path / "signature"), "-in", str(path / "message"))


def provision_and_attest(home, declaration):
    if (not isinstance(declaration, dict) or set(declaration) != {"schema", "generation"} or
            declaration["schema"] != "fugue.platform-acme-signer/v1" or
            type(declaration["generation"]) is not int or declaration["generation"] != 1):
        raise ValueError("invalid initial platform ACME signer declaration")
    generation = declaration["generation"]
    public = provision(home, generation)
    envelope = sign(home, generation, public, "fixture.invalid", "self_test", "sha256:" + "b" * 64,
                    1, ["A" * 43], now=1, expires=2)
    check_signature(public, envelope)
    return {"schema": "fugue.platform-acme-signer-public/v1", "generation": generation, "public_key": public}
