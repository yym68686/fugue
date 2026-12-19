package hostenrollment

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"os/exec"
	"testing"
	"time"

	"fugue/internal/edgehost"
)

// Fleet's Python issuer and the API must agree on the exact signed bytes,
// including the order of the nested fields and the distinction between
// looking at inputs and granting a stage. The keys live only in the test.
func TestFleetOperationWireFormat(t *testing.T) {
	const fixture = `
import base64, json
from scripts import edge_host_enrollment as signer, edge_host_operations as ops
key = signer.invoke("openssl", "genpkey", "-algorithm", "ed25519")
der = signer.invoke("openssl", "pkey", "-pubout", "-outform", "DER", data=key)
node = dict(machine="machine-a",node="node-a",bootID="11111111-1111-1111-1111-111111111111",group="group-a")
desired = dict(manager="a"*64,role="edge",action="inspect-inputs")
control = ops.fields(desired,node,"updater-a","b"*40)
control.update(issued=1000,expires=1800,inputs=dict(arch="amd64",archive="c"*64,core_ip="198.51.100.1",
    engine="worker",gateway="d"*64,generation=1,group=node["group"],listen="198.51.100.2",manifest="e"*64,
    platform=dict(source="22222222-2222-2222-2222-222222222222",certificate="8"*64),
    repository="example/platform",revision="f"*40))
inspect = signer.sign(control,key)
session={k:v for k,v in control.items() if k!="inputs"}
session["action"]="maintain"
maintain=signer.sign(session,key)
unexpected=signer.sign(dict(session,inputs=control["inputs"]),key)
exitcheck = signer.sign(dict(control, action="inspect-exit"), key)
extra = signer.sign(dict(control, action="inspect-exit", command="e30="), key)
control["action"] = "stage"
control["command"] = ops.stage_command(control,dict(observed=dict(digest="1"*64),configuration="2"*64),key)
stage = signer.sign(control,key)
control["inputs"]["generation"] += 1
print(json.dumps(dict(issuer=base64.b64encode(der).decode(),inspect=inspect,maintain=maintain,unexpected=unexpected,exitcheck=exitcheck,extra=extra,stage=stage,changed=signer.sign(control,key))))
`
	cmd := exec.Command("python3", "-B", "-c", fixture)
	cmd.Dir = "../.."
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("create signed fixture: %v: %s", err, out)
	}
	var result struct {
		Issuer                                                          string
		Inspect, Stage, Changed, Exitcheck, Extra, Maintain, Unexpected map[string]string
	}
	if err := json.Unmarshal(out, &result); err != nil {
		t.Fatal(err)
	}
	t.Setenv(IssuerEnv, result.Issuer)
	now := time.Unix(1100, 0)
	check := func(payload map[string]string) error {
		return Validate(Operation, payload, "updater-a", "machine-a", "node-a", now)
	}
	if err := check(result.Maintain); err != nil {
		t.Fatal(err)
	}
	if check(result.Unexpected) == nil {
		t.Fatal("maintenance may not select a release")
	}
	if err := check(result.Exitcheck); err != nil {
		t.Fatal(err)
	}
	if err := check(result.Extra); err == nil {
		t.Fatal("exit inventory admitted a command")
	}
	if err := check(result.Inspect); err != nil {
		t.Fatalf("inspection: %v", err)
	}
	if err := check(result.Stage); err != nil {
		t.Fatalf("stage: %v", err)
	}
	if check(result.Changed) == nil {
		t.Fatal("different generation in nested command accepted")
	}
	var op OperationStatement
	raw, err := base64.StdEncoding.DecodeString(result.Stage["statement"])
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &op); err != nil {
		t.Fatal(err)
	}
	raw, err = base64.StdEncoding.DecodeString(op.Command)
	if err != nil {
		t.Fatal(err)
	}
	c, err := edgehost.DecodeCommand(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if c.Action != "stage" || c.Release.Predecessor == "" || c.Release.Withdrawal != "" || c.Withdrawal != nil {
		t.Fatal("preparation must bind the inspected predecessor without authorizing withdrawal")
	}
}
