package nodeinstaller

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"fugue/internal/hostenrollment"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

// Run exactly the authenticated installer payload with a disposable
// filesystem. No test path can reach an actual service or management key.
func TestEdgeHostInstaller(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Linux installer")
	}
	_, key, err := ed25519.GenerateKey(rand.Reader)
	testkit.NoErr(t, err)
	pub := testkit.Must(x509.MarshalPKIXPublicKey(key.Public()))(t)
	t.Setenv(hostenrollment.IssuerEnv, base64.StdEncoding.EncodeToString(pub))
	installed := Render("https://core.example.test", "", "")
	_, script, ok := strings.Cut(installed, "<<'PY_EDGE_HOST'\n")
	if !ok {
		t.Fatal("installer missing host operation")
	}
	script, _, ok = strings.Cut(script, "\nPY_EDGE_HOST\n")
	if !ok || !strings.Contains(script, hostenrollment.Issuer()) {
		t.Fatal("installer missing authority")
	}
	dir := t.TempDir()
	write := func(name string, b []byte) {
		if err := os.WriteFile(filepath.Join(dir, name), b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	sum := func(b []byte) string { return fmt.Sprintf("%x", sha256.Sum256(b)) }
	binary := []byte("test-only-inert-manager")
	rev := strings.Repeat("b", 40)
	manifest := testkit.Must(json.Marshal(map[string]any{"schema": "fugue.edge-host-package/v1", "revision": rev, "arch": runtime.GOARCH, "files": map[string]string{"bin/fugue-edge-host": sum(binary)}}))(t)
	var data bytes.Buffer
	dst := gzip.NewWriter(&data)
	pack := tar.NewWriter(dst)
	for name, b := range map[string][]byte{"manifest.json": manifest, "bin/fugue-edge-host": binary} {
		testkit.NoErr(t, pack.WriteHeader(&tar.Header{Name: name, Size: int64(len(b)), Mode: 0644}))
		_, err := pack.Write(b)
		testkit.NoErr(t, err)
	}
	testkit.NoErr(t, pack.Close())
	testkit.NoErr(t, dst.Close())
	write("test.tgz", data.Bytes())
	now := time.Now().Unix()
	p := hostenrollment.Statement{Action: "inspect", Arch: runtime.GOARCH, Archive: sum(data.Bytes()), Boot: "00000000-1111-2222-3333-444444444444", Expires: now + 900, Issued: now, Manifest: sum(manifest), Manager: sum(binary), Predecessor: "absent", Head: rev, Machine: "machine-a", Node: "node-a", Repository: "example/service", Revision: rev, Schema: "fugue.edge-host-command/v1", Updater: "updater-a"}
	write("boot", []byte(p.Boot))
	state := model.NodeUpdaterDesiredState{NodeUpdater: model.NodeUpdater{
		ID: "updater-a", MachineID: "machine-a", ClusterNodeName: "node-a", Status: model.NodeUpdaterStatusActive,
	}}
	write("registration", testkit.Must(json.Marshal(map[string]any{"desired_state": state}))(t))
	// Keep the relative destinations in the test directory, including
	// the fake executable. Simulate the root UID check only here.
	script, _, _ = strings.Cut(script, `if __name__ == "__main__":`)
	script = strings.ReplaceAll(script, "s.st_uid == 0", "s.st_uid == os.geteuid()")
	script = strings.ReplaceAll(script, "reversed((d, *d.parents))", "[d]")
	write("run.py", []byte(script+`
TRUST=Path("trust")
STATE=Path("state")
BOOT=Path("boot")
MANAGER=Path("libexec/manager")
with tempfile.TemporaryDirectory(dir=".") as d:
    p=verify("node-a", Path("registration"), "reconcile-edge-host", sys.argv[1], sys.argv[2], Path(d))
    print(apply(p, package_input(p, Path("test.tgz"))))
`))
	run := func(cmd hostenrollment.Statement, want string) {
		t.Helper()
		raw := testkit.Must(json.Marshal(cmd))(t)
		r := exec.Command("python3", "run.py", base64.StdEncoding.EncodeToString(raw), hex.EncodeToString(ed25519.Sign(key, raw)))
		r.Dir = dir
		out, err := r.CombinedOutput()
		if want == "" {
			if err == nil {
				t.Fatal("stale or ambiguous operation accepted")
			}
		} else if err != nil || strings.TrimSpace(string(out)) != want {
			t.Fatalf("%s: %v: %.700s", want, err, out)
		}
	}
	stale := p
	stale.Boot = "aaaaaaaa-1111-2222-3333-444444444444"
	run(stale, "")
	stale = p
	stale.Manager = stale.Archive
	run(stale, "")
	run(p, "verified")
	if _, err := os.Lstat(filepath.Join(dir, "trust")); !os.IsNotExist(err) {
		t.Fatal("inspection installed credentials")
	}
	p.Action = "enroll"
	run(p, "enrolled")
	run(p, "")
	if !bytes.Equal(testkit.Must(os.ReadFile(filepath.Join(dir, "libexec/manager")))(t), binary) {
		t.Fatal("unexpected manager")
	}
	if _, err := os.Lstat(filepath.Join(dir, "state", "cluster.fenced")); !os.IsNotExist(err) {
		t.Fatal("enrollment retired cluster ownership")
	}
}

// Exercise the same embedded shell payload, without a real listener or a token.
func TestEdgeHostPackageOriginRequiresAnExactPinnedResponse(t *testing.T) {
	_, body, ok := strings.Cut(Render("https://control.example.org", "", ""), "<<'PY_EDGE_HOST'\n")
	if !ok {
		t.Fatal("embedded installer missing")
	}
	body, _, ok = strings.Cut(body, "\nPY_EDGE_HOST\n")
	if !ok {
		t.Fatal("unterminated installer")
	}
	body, _, _ = strings.Cut(body, `if __name__ == "__main__":`)
	body = strings.ReplaceAll(body, "s.st_uid == 0", "s.st_uid == os.geteuid()")
	cmd := exec.Command("python3", "-B", "-")
	cmd.Dir = t.TempDir()
	cmd.Stdin = strings.NewReader(body + `
from unittest.mock import patch
TRUST = Path("site")
TRUST.mkdir(mode=0o700)
pin = TRUST / "core.resolve"
pin.write_text("control.example.org:443:192.0.2.1\n")
pin.chmod(0o600)
os.environ["FUGUE_API_BASE"] = "https://control.example.org"
path = Path("candidate")
subject = dict(arch="amd64", revision="a"*40, repository="test/example", archive=sha(b"sealed"))
def response(args, **kwargs):
    assert args[-1] == os.environ["FUGUE_API_BASE"] + "/install/edge-host/" + subject["revision"] + "/edge-host-linux-amd64.tar.gz"
    assert args[args.index("--resolve")+1] == pin.read_text().strip()
    assert "--location" not in args and kwargs["env"] == {"PATH": "/usr/bin:/bin"}
    path.write_bytes(content)
    return code
for code, content, valid in [(b"200", b"sealed", True), (b"404", b"missing", True),
                             (b"200", b"other", False), (b"302", b"redirect", False), (b"503", b"busy", False)]:
    with patch.object(subprocess, "check_output", side_effect=response), patch.object(subprocess, "run") as fallback:
        try:
            download(subject, path)
            assert valid
        except ValueError:
            assert not valid
        assert fallback.call_count == int(code == b"404")
pin.write_text("unrelated.example.org:443:192.0.2.1\n")
with patch.object(subprocess, "check_output") as fetch:
    try:
        download(subject, path)
        raise AssertionError("accepted unrelated management pin")
    except ValueError:
        fetch.assert_not_called()
`)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("pinned public release: %v: %s", err, out)
	}
}

func TestRenderedManagerBindingOnlyMatchesItsOwnExit(t *testing.T) {
	pin := strings.Repeat("a", 64)
	t.Setenv(hostenrollment.FenceManagersEnv, "{\""+pin+"\":\""+strings.Repeat("b", 64)+"\"}")
	_, block, ok := strings.Cut(Render("https://control.example.org", "", ""), "<<'PY_EDGE_HOST'\n")
	if !ok {
		t.Fatal("missing updater host payload")
	}
	block, _, ok = strings.Cut(block, "\nPY_EDGE_HOST")
	if !ok {
		t.Fatal("unterminated host payload")
	}
	script := "__name__='test'\n" + block + "\n" + `record={"manager":"c"*64}
assert enrolled_manager(record,"a"*64)=="b"*64
assert enrolled_manager(record,"d"*64)=="c"*64
`
	cmd := exec.Command("python3", "-B", "-")
	cmd.Stdin = strings.NewReader(script)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("host manager lookup: %v %s", err, out)
	}
}
