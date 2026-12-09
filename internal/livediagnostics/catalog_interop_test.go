package livediagnostics

import (
	"bytes"
	"encoding/json"
	"fugue/internal/testkit"
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestIndependentPublisherSignatureInteroperates(t *testing.T) {
	if _, err := exec.LookPath("openssl"); err != nil {
		t.Skip("openssl is not installed")
	}
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 is not installed")
	}
	script := `import os,json,base64,hashlib
from scripts import publish_diagnostic_catalog as p
from scripts.test_publish_diagnostic_catalog import config
c=p.validate(config(),'registry.example/diagnostics@sha256:'+'a'*64)
seed=os.urandom(32);public=p.public_key(seed);key=seed+public;kid=hashlib.sha256(public).hexdigest()[:16];payload=p.canonical(c)
print(json.dumps({'envelope':{'key_id':kid,'payload':base64.b64encode(payload).decode(),'signature':base64.b64encode(p.sign(payload,key)).decode()},'keys':{kid:base64.b64encode(public).decode()}}))`
	cmd := exec.Command("python3", "-c", script)
	cmd.Dir = "../.."
	out, err := cmd.CombinedOutput()
	testkit.NoErrf(t, err, "independent publisher failed: %v %s", err, out)
	var fixture struct {
		Envelope json.RawMessage   `json:"envelope"`
		Keys     map[string]string `json:"keys"`
	}
	testkit.NoErr(t, json.Unmarshal(out, &fixture))
	catalog, err := VerifyCatalog(fixture.Envelope, fixture.Keys)
	testkit.NoErr(t, err)
	testkit.Requiref(t, !(len(catalog.Probes) != 1 || catalog.Probes[0].ID != "sample-test"), "unexpected verified catalog %+v", catalog)
}
func TestEnvironmentCatalogMatchesRunnerProtocol(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/environments/production/diagnostics/catalog.json")
	testkit.NoErr(t, err)
	var envelope struct {
		Catalog json.RawMessage `json:"catalog"`
	}
	testkit.NoErr(t, json.Unmarshal(raw, &envelope))
	resolved := bytes.ReplaceAll(envelope.Catalog, []byte(`"$runner"`), []byte(`"registry.example/diagnostics@sha256:`+strings.Repeat("a", 64)+`"`))
	var catalog Catalog
	testkit.NoErr(t, DecodeStrict(resolved, &catalog))
	testkit.NoErr(t, catalog.Validate())
}
