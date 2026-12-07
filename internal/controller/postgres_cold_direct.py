"""Cold PGDATA transport. Invoked only by the controller with an exact grant."""

import errno
import hashlib
import hmac
import io
import json
import os
import re
import select
import shutil
import socket
import ssl
import struct
import subprocess
import sys
import tarfile
import time
import urllib.request

BLOCK = 128 * 1024
PORT = 8730
RECEIPT = b"FUGUE_STREAM_SHA256="


def checked_grant(grant):
    if not re.fullmatch(r"[a-f0-9]{64}", grant["token"]):
        raise ValueError("invalid operation binding")
    if not re.fullmatch(r"[a-f0-9]{64}", grant["certificate"]):
        raise ValueError("invalid receiver identity")
    if not re.fullmatch(r"[a-f0-9]{64}", grant["control_digest"]):
        raise ValueError("invalid source control-file identity")
    if not re.fullmatch(r"[a-zA-Z0-9_-][a-zA-Z0-9_.-]{0,127}", grant["directory"]):
        raise ValueError("invalid data directory")
    if not isinstance(grant["max_bytes"], int) or grant["max_bytes"] < 10240:
        raise ValueError("invalid transfer limit")
    remaining(grant)
    return grant


def remaining(grant, limit=None):
    value = grant["expires_at"] - time.time()
    if not 0 < value <= 1200:
        raise TimeoutError("cold copy grant expired or has an invalid lifetime")
    return value if limit is None else min(value, limit)


def send(conn, grant, payload):
    conn.settimeout(remaining(grant, 20))
    conn.sendall(payload)


def receive(conn, grant, size):
    result = bytearray()
    while len(result) < size:
        conn.settimeout(remaining(grant, 20))
        chunk = conn.recv(size - len(result))
        if not chunk:
            raise EOFError("cold copy stream closed before acknowledgement")
        result.extend(chunk)
    return bytes(result)


def connect_before_transfer(grant, address, port):
    # A kubelet TCP probe only exercises the local node's path. The source
    # Pod's CNI allow rules may still be converging. Retry only connect(2),
    # before even the TLS handshake, never after sending the one-use token.
    deadline = time.monotonic() + remaining(grant, 24)
    delays = (0.5, 1, 2, 4, 4)
    transient = {errno.ECONNREFUSED, errno.ETIMEDOUT, errno.EHOSTUNREACH, errno.ENETUNREACH}
    for attempt in range(len(delays) + 1):
        budget = deadline - time.monotonic()
        if budget <= 0:
            raise TimeoutError("cold receiver TCP connect deadline exceeded before transfer")
        try:
            return socket.create_connection((address, port), timeout=min(budget, 2))
        except OSError as exc:
            if not isinstance(exc, TimeoutError) and exc.errno not in transient:
                raise
            if attempt == len(delays) or time.monotonic() + delays[attempt] >= deadline:
                raise ConnectionError("cold receiver TCP connect failed before transfer") from exc
            time.sleep(delays[attempt])


class ArchiveReader(io.RawIOBase):
    def __init__(self, conn, grant):
        self.conn = conn
        self.grant = grant
        self.pending = memoryview(b"")
        self.digest = hashlib.sha256()
        self.received = 0
        self.finished = False

    def readable(self):
        return True

    def readinto(self, view):
        if not self.pending and not self.finished:
            count = struct.unpack("!I", receive(self.conn, self.grant, 4))[0]
            if count == 0:
                claimed = receive(self.conn, self.grant, 32)
                if not hmac.compare_digest(self.digest.digest(), claimed):
                    raise ValueError("cold stream digest mismatch")
                self.finished = True
            elif count > BLOCK or self.received + count > self.grant["max_bytes"]:
                raise ValueError("cold stream exceeded its operation limit")
            else:
                data = receive(self.conn, self.grant, count)
                self.digest.update(data)
                self.received += count
                self.pending = memoryview(data)
        count = min(len(view), len(self.pending))
        view[:count] = self.pending[:count]
        self.pending = self.pending[count:]
        return count


def extract(reader, mount, directory):
    seen_root = False

    def confined(member, destination):
        # Validate the path and link target before keeping numeric ownership
        # and permission bits from the file evidence. Never accept devices,
        # hardlinks, absolute paths, or another top-level directory.
        # Kubernetes fsGroup marks volume directories setgid; initdb then
        # inherits that bit on PGDATA subdirectories. Preserve it on
        # directories only. Never restore privileged executable bits.
        forbidden_mode = 0o5000 if member.isdir() else 0o7000
        if (member.name.split("/")[0] != directory or
                any(part in ("", ".", "..") for part in member.name.split("/")) or
                not (member.isreg() or member.isdir() or member.issym()) or
                member.mode & forbidden_mode or member.sparse is not None):
            raise ValueError("unsupported cold archive member")
        tarfile.data_filter(member, destination)
        root = os.path.join(destination, directory)
        member_path = os.path.join(destination, member.name)
        if os.path.commonpath((root, os.path.realpath(member_path))) != root:
            raise ValueError("cold archive escaped the seed directory")
        if member.issym():
            link = os.path.realpath(os.path.join(os.path.dirname(member_path), member.linkname))
            if os.path.commonpath((root, link)) != root:
                raise ValueError("cold archive link escaped the seed directory")
        return member

    def ordered_members(archive):
        nonlocal seen_root
        for member in archive:
            if member.name == directory:
                if seen_root or not member.isdir():
                    raise ValueError("invalid cold archive root")
                seen_root = True
            elif not seen_root:
                raise ValueError("cold archive omitted its root directory")
            yield member

    with tarfile.open(fileobj=reader, mode="r|") as archive:
        archive.extractall(path=mount, members=ordered_members(archive), numeric_owner=True, filter=confined)
    # tarfile can stop at the zero block before TLS has delivered the
    # digest trailer. Keep reading so partial streams cannot succeed.
    while reader.read(BLOCK):
        pass
    if not reader.finished or not seen_root:
        raise ValueError("incomplete cold archive")


def sync_mount(mount):
    # syncfs waits for data and inode writes on this volume only.
    import ctypes
    fd = os.open(mount, os.O_RDONLY | os.O_DIRECTORY)
    try:
        libc = ctypes.CDLL(None, use_errno=True)
        if libc.syncfs(fd) != 0:
            error = ctypes.get_errno()
            raise OSError(error, os.strerror(error))
    finally:
        os.close(fd)


def serve(grant, mount, cert, key, listener=None):
    if not os.path.isdir(mount) or os.path.realpath(mount) != mount:
        raise ValueError("invalid cold target mount")
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.minimum_version = ssl.TLSVersion.TLSv1_3
    tls.load_cert_chain(cert, key)
    with (listener if listener is not None else socket.create_server(("0.0.0.0", PORT))) as listener:
        while True:
            listener.settimeout(remaining(grant))
            tcp, _ = listener.accept()
            with tcp:
                try:
                    tcp.settimeout(remaining(grant, 3))
                    conn = tls.wrap_socket(tcp, server_side=True)
                except (OSError, TimeoutError):
                    continue
                with conn:
                    try:
                        token = receive(conn, grant, 32)
                    except (OSError, EOFError, TimeoutError):
                        continue
                    if not hmac.compare_digest(token, bytes.fromhex(grant["token"])):
                        continue
                    send(conn, grant, b"OK")
                    target = os.path.join(mount, grant["directory"])
                    if os.path.lexists(target):
                        # Only the exact pre-admitted, unselected seed root.
                        shutil.rmtree(target)
                    reader = ArchiveReader(conn, grant)
                    extract(reader, mount, grant["directory"])
                    sync_mount(mount)
                    receipt = RECEIPT + reader.digest.hexdigest().encode("ascii") + b"\n"
                    send(conn, grant, receipt)
                    sys.stdout.buffer.write(receipt)
                    sys.stdout.buffer.flush()
                    return


def copy(grant, data, address, mode, port=PORT):
    if os.path.realpath(data) != data or os.path.basename(data) != grant["directory"]:
        raise ValueError("invalid cold source path")
    if mode == "source":
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open("http://127.0.0.1:9187/metrics", timeout=remaining(grant, 5)) as response:
            metrics = response.read(1024 * 1024)
        if not re.search(rb"^cnpg_collector_fencing_on 1(?:\.0)?$", metrics, re.M):
            raise RuntimeError("instance manager did not acknowledge fencing before copy")
    elif mode != "offline":
        raise ValueError("unknown cold source mode")
    status = subprocess.run(["pg_ctl", "-D", data, "status"], stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL, timeout=remaining(grant, 10))
    if status.returncode != 3:
        raise RuntimeError("PostgreSQL is running or stopped state is unknown")
    with open(os.path.join(data, "global", "pg_control"), "rb") as control:
        data_control = control.read(16 * 1024 + 1)
    if len(data_control) > 16 * 1024 or not hmac.compare_digest(
            hashlib.sha256(data_control).hexdigest(), grant["control_digest"]):
        raise ValueError("cold source control file differs from the fenced evidence")
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    tls.minimum_version = ssl.TLSVersion.TLSv1_3
    # Private operation certificate. Verify its exact DER hash before
    # disclosing the grant, PGDATA, or any identifying metadata.
    tls.check_hostname = False
    tls.verify_mode = ssl.CERT_NONE
    with connect_before_transfer(grant, address, port) as tcp:
        tcp.settimeout(remaining(grant, 3))
        with tls.wrap_socket(tcp) as conn:
            if not hmac.compare_digest(hashlib.sha256(conn.getpeercert(True)).hexdigest(), grant["certificate"]):
                raise ValueError("cold receiver certificate does not match the grant")
            send(conn, grant, bytes.fromhex(grant["token"]))
            if receive(conn, grant, 2) != b"OK":
                raise ValueError("cold receiver rejected transfer")
            digest = hashlib.sha256()
            sent = 0
            tar = subprocess.Popen(["tar", "--numeric-owner", "--hard-dereference", "-cpf", "-",
                                    "-C", os.path.dirname(data), "--", os.path.basename(data)],
                                   stdout=subprocess.PIPE)
            try:
                while True:
                    if not select.select([tar.stdout], [], [], remaining(grant, 20))[0]:
                        raise TimeoutError("cold source archive stopped producing data")
                    chunk = os.read(tar.stdout.fileno(), BLOCK)
                    if not chunk:
                        break
                    sent += len(chunk)
                    if sent > grant["max_bytes"]:
                        raise ValueError("cold source exceeded its operation limit")
                    digest.update(chunk)
                    send(conn, grant, struct.pack("!I", len(chunk)) + chunk)
                if tar.wait(timeout=remaining(grant, 10)) != 0:
                    raise RuntimeError("cold source archive failed")
                send(conn, grant, bytes(4) + digest.digest())
                expected = RECEIPT + digest.hexdigest().encode("ascii") + b"\n"
                if not hmac.compare_digest(receive(conn, grant, len(expected)), expected):
                    raise ValueError("cold receiver did not acknowledge the exact archive")
                sys.stdout.buffer.write(expected)
            finally:
                if tar.poll() is None:
                    tar.kill()
                tar.wait()


if __name__ == "__main__":
    if sys.argv[1] == "receive":
        with open(sys.argv[2], "rb") as credentials:
            grant = checked_grant(json.load(credentials))
        serve(grant, *sys.argv[3:])
    elif sys.argv[1] == "send":
        grant = checked_grant(json.loads(sys.stdin.buffer.read(4097)))
        copy(grant, *sys.argv[2:])
    else:
        raise ValueError("unknown cold copy role")
