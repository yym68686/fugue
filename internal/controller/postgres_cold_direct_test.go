package controller

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestColdDirectTransportEndToEnd(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		if os.Getenv("FUGUE_COLD_REQUIRE_FIXTURE") == "1" {
			t.Fatal(err)
		}
		t.Skip("requires Python 3 with TLS 1.3")
	}
	dir := t.TempDir()
	files := map[string][]byte{"transport.py": []byte(coldDirectProgram)}
	grant, certificate, key, err := makeColdDirectGrant(coldFileEvidence{
		DataPath: "/data/pgdata", ControlDigest: strings.Repeat("a", 64), Bytes: 256 * 1024, Files: 1, MetadataEntries: []coldMetadataEntry{{Path: "PG_VERSION"}},
	}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	files["cert.pem"], files["key.pem"], files["grant.json"] = certificate, key, grant
	for name, data := range files {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	out, err := exec.CommandContext(t.Context(), python, "-B", "-c", coldDirectTestProgram, dir).CombinedOutput()
	if err != nil {
		t.Fatalf("cold transfer fixture failed: %v: %s", err, out)
	}
}

func TestColdDirectGrantIsUniqueAndBounded(t *testing.T) {
	ev := coldFileEvidence{DataPath: "/test/pgdata", ControlDigest: strings.Repeat("a", 64), Bytes: 12, Files: 1, MetadataEntries: []coldMetadataEntry{{Path: "file"}}}
	now := time.Now()
	a, _, _, err := makeColdDirectGrant(ev, now)
	if err != nil {
		t.Fatal(err)
	}
	b, _, _, err := makeColdDirectGrant(ev, now)
	if err != nil {
		t.Fatal(err)
	}
	var x, y coldDirectGrant
	if json.Unmarshal(a, &x) != nil || json.Unmarshal(b, &y) != nil ||
		x.Token == y.Token || x.Certificate == y.Certificate || x.Directory != "pgdata" ||
		x.MaxBytes != 12+2*65536 || x.ExpiresAt != now.Add(coldDirectLifetime).Unix() {
		t.Fatal("transfer grant did not pin a unique receiver, deadline, and byte limit")
	}
}

func TestColdDirectCopiesStoppedPostgresWithActualSender(t *testing.T) {
	if os.Geteuid() == 0 {
		if os.Getenv("FUGUE_COLD_REQUIRE_FIXTURE") == "1" {
			t.Fatal("disposable PostgreSQL fixture must run unprivileged")
		}
		t.Skip("initdb requires an unprivileged user")
	}
	python, pyErr := exec.LookPath("python3")
	initdb, pgErr := exec.LookPath("initdb")
	if pyErr != nil || pgErr != nil {
		if os.Getenv("FUGUE_COLD_REQUIRE_FIXTURE") == "1" {
			t.Fatalf("fixture missing its required runtimes: python=%v postgres=%v", pyErr, pgErr)
		}
		t.Skip("requires python3 and a local PostgreSQL installation")
	}
	// Production images use GNU tar. BSD tar has no equivalent for the
	// hard-link dereference flag; keep the Linux command under test intact.
	tar, tarErr := exec.LookPath("tar")
	if runtime.GOOS != "linux" {
		tar, tarErr = exec.LookPath("gtar")
	}
	if tarErr != nil {
		if os.Getenv("FUGUE_COLD_REQUIRE_FIXTURE") == "1" {
			t.Fatal(tarErr)
		}
		t.Skip("requires GNU tar")
	}
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(tar, filepath.Join(dir, "tar")); err != nil {
		t.Fatal(err)
	}
	database := filepath.Join(dir, "pgdata")
	if runtime.GOOS == "linux" {
		// Kubelet gives the parent of PGDATA the setgid bit when applying
		// fsGroup. initdb creates its directories under that same group.
		if err := os.Chmod(dir, 0700|os.ModeSetgid); err != nil {
			t.Fatal(err)
		}
	}
	if out, err := exec.CommandContext(t.Context(), initdb, "-D", database, "-A", "trust", "--no-locale").CombinedOutput(); err != nil {
		t.Fatalf("initdb: %v: %s", err, out)
	}
	probe := func(mode, path string) coldFileEvidence {
		t.Helper()
		var result coldFileEvidence
		cmd := exec.CommandContext(t.Context(), python, "-B", "-c", coldProbeProgram, mode, path)
		cmd.Env = append(os.Environ(), "PATH="+filepath.Dir(initdb)+string(os.PathListSeparator)+os.Getenv("PATH"))
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("physical file evidence: %v: %s", err, err.(*exec.ExitError).Stderr)
		}
		if err := json.Unmarshal(out, &result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	before := probe("offline", database)
	if runtime.GOOS == "linux" {
		info, err := os.Stat(database)
		if err != nil || info.Mode()&os.ModeSetgid == 0 {
			t.Fatalf("fixture did not reproduce inherited fsGroup on PGDATA: %v", err)
		}
	}
	grant, certificate, key, err := makeColdDirectGrant(before, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	files := map[string][]byte{"transport.py": []byte(coldDirectProgram), "grant.json": grant, "cert.pem": certificate, "key.pem": key}
	for name, data := range files {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.CommandContext(t.Context(), python, "-B", "-c", coldRealPostgresTest, dir, runtime.GOOS)
	cmd.Env = append(os.Environ(), "PATH="+strings.Join([]string{dir, filepath.Dir(initdb), os.Getenv("PATH")}, string(os.PathListSeparator)))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("authenticated source-to-seed transfer: %v: %s", err, out)
	}
	after := probe("seed", filepath.Join(dir, "seed", "pgdata"))
	if before.FileDigest != after.FileDigest || before.ControlDigest != after.ControlDigest || before.SystemID != after.SystemID ||
		probe("offline", database).FileDigest != before.FileDigest {
		t.Fatal("offline transfer did not preserve source and target physical identity")
	}
}

const coldRealPostgresTest = `
import errno, importlib.util, json, os, socket, sys, threading
root, osname = sys.argv[1:]
spec = importlib.util.spec_from_file_location("cold", root + "/transport.py")
cold = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cold)
with open(root + "/grant.json", "rb") as f:
    grant = cold.checked_grant(json.load(f))
target = root + "/seed"
os.mkdir(target)
if osname != "linux":
    cold.sync_mount = lambda path: None
listener = socket.create_server(("127.0.0.1", 0))
port = listener.getsockname()[1]
errors = []
def serve():
    try:
        cold.serve(grant, target, root + "/cert.pem", root + "/key.pem", listener)
    except Exception as err:
        errors.append(err)
worker = threading.Thread(target=serve, daemon=True)
worker.start()
connect = socket.create_connection
attempts = 0
def delayed_policy(addr, timeout):
    global attempts
    attempts += 1
    if attempts <= 2:
        raise ConnectionRefusedError(errno.ECONNREFUSED, "fixture CNI not yet ready")
    return connect(addr, timeout)
socket.create_connection = delayed_policy
try:
    cold.copy(grant, root + "/pgdata", "127.0.0.1", "offline", port)
finally:
    socket.create_connection = connect
worker.join(8)
assert attempts == 3 and not worker.is_alive() and not errors, (attempts, errors)
`

const coldDirectTestProgram = `
import errno, hashlib, importlib.util, io, json, os, socket, ssl, struct, sys, tarfile, threading, time
root = os.path.realpath(sys.argv[1])
spec = importlib.util.spec_from_file_location("cold", root + "/transport.py")
cold = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cold)
with open(root + "/grant.json", "rb") as f:
    grant = cold.checked_grant(json.load(f))

def check_connect(error, expected, count, deadline):
    original = (socket.create_connection, time.monotonic, time.sleep)
    attempts, clock = [], [0]
    def connect(addr, timeout):
        attempts.append((addr, timeout))
        raise error
    socket.create_connection = connect
    time.monotonic = lambda: clock[0]
    time.sleep = lambda delay: clock.__setitem__(0, clock[0] + delay)
    try:
        cold.connect_before_transfer(grant if deadline is None else
                                     {**grant, "expires_at": time.time() + deadline}, "127.0.0.1", 12345)
    except OSError as exc:
        assert type(exc) == expected, exc
        assert len(attempts) == count, attempts
        assert all(addr == ("127.0.0.1", 12345) and 0 < timeout <= 2 for addr, timeout in attempts)
    else:
        raise AssertionError("unexpected connection")
    finally:
        socket.create_connection, time.monotonic, time.sleep = original

for error, expected, count, deadline in (
    (ConnectionRefusedError(errno.ECONNREFUSED, "refused"), ConnectionError, 6, None),
    (TimeoutError("timed out"), ConnectionError, 1, 0.25),
    (PermissionError(errno.EACCES, "denied"), PermissionError, 1, None),
):
    check_connect(error, expected, count, deadline)

def archive(name):
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w") as tar:
        ent = tarfile.TarInfo("pgdata")
        ent.type = tarfile.DIRTYPE
        ent.mode = 0o750
        ent.uid, ent.gid = os.getuid(), os.getgid()
        tar.addfile(ent)
        ent = tarfile.TarInfo(name)
        ent.mode = 0o640
        ent.uid, ent.gid = os.getuid(), os.getgid()
        ent.size = 256 * 1024
        tar.addfile(ent, io.BytesIO(b"x" * ent.size))
    return out.getvalue()

def fixture(mode):
    mount = root + "/" + mode
    os.mkdir(mount)
    os.mkdir(mount + "/pgdata")
    with open(mount + "/pgdata/prior", "w") as f:
        f.write("preserved until authentication")
    listener = socket.create_server(("127.0.0.1", 0))
    addr = listener.getsockname()
    faults = []
    def run():
        try:
            cold.serve(grant, mount, root + "/cert.pem", root + "/key.pem", listener)
        except Exception as exc:
            faults.append(exc)
    # Linux CI runs the real syncfs. The macOS fixture verifies the TLS,
    # archive and digest contract without relying on a Linux-only syscall.
    if sys.platform != "linux":
        cold.sync_mount = lambda path: None
    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    def dial():
        c = ctx.wrap_socket(socket.create_connection(addr, timeout=5))
        assert hashlib.sha256(c.getpeercert(True)).hexdigest() == grant["certificate"]
        return c
    with dial() as c:
        c.sendall(bytes(32))
        assert c.recv(2) == b""
    assert os.path.isfile(mount + "/pgdata/prior")
    with dial() as c:
        c.sendall(bytes.fromhex(grant["token"]))
        assert cold.receive(c, grant, 2) == b"OK"
        if mode == "truncated":
            c.sendall(struct.pack("!I", 12) + b"too short")
        else:
            payload = archive("pgdata/../outside" if mode == "escape" else "pgdata/data")
            for i in range(0, len(payload), cold.BLOCK):
                part = payload[i:i+cold.BLOCK]
                try:
                    c.sendall(struct.pack("!I", len(part)) + part)
                except OSError as exc:
                    if mode == "ok":
                        thread.join(2)
                        raise AssertionError(faults) from exc
                    assert mode in ("escape", "wrong_digest")
                    break
            else:
                digest = hashlib.sha256(payload)
                try:
                    c.sendall(bytes(4) + (bytes(32) if mode == "wrong_digest" else digest.digest()))
                    if mode == "ok":
                        want = cold.RECEIPT + digest.hexdigest().encode() + b"\n"
                        assert cold.receive(c, grant, len(want)) == want
                    else:
                        assert c.recv(1) == b""
                except OSError as exc:
                    if mode == "ok":
                        thread.join(2)
                        raise AssertionError(faults) from exc
                    assert mode in ("escape", "wrong_digest")
    thread.join(7)
    assert not thread.is_alive(), mode
    if mode == "ok":
        assert not faults, faults
        st = os.stat(mount + "/pgdata/data")
        assert st.st_size == 256 * 1024 and st.st_mode & 0o777 == 0o640
        assert st.st_uid == os.getuid() and st.st_gid == os.getgid()
    else:
        assert faults, mode
    assert not os.path.exists(mount + "/outside")

for case in ("ok", "truncated", "escape", "wrong_digest"):
    fixture(case)
`
