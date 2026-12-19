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
import base64, json, sys
from scripts import edge_host_enrollment as signer, edge_host_operations as ops
from scripts import edge_host_handoff as handoff, edge_host_standalone as host
from scripts.test_edge_host_standalone import Withdrawal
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
offline = Withdrawal()
offline.setUp()
proof = offline.proof
guard = dict(control, action="fence-cluster", exit=proof, issued=offline.at, expires=offline.at+120)
fence = signer.sign(guard, key)
expired = signer.sign(dict(guard,exit=dict(proof,observed=offline.at-120)), key)
unknown = signer.sign(dict(guard,exit=dict(proof,other=0)), key)
# Correctly signed JSON with the same values in a different order must still fail.
alternate = json.dumps(guard, separators=(",",":")).encode()
assert alternate != ops.canonical(guard)
unsorted = dict(statement=base64.b64encode(alternate).decode(),signature=signer.sign_bytes(alternate,key))
# Both plan and apply carry an ordered manager message inside a sorted envelope.
offline.status["live"].update(machine=node["machine"], boot=node["bootID"])
offline.status["digest"] = sys.stdin.read()
report = host.withdrawn(offline.status,offline.isolated,offline.anchor,offline.coverage,offline.at)
issue = dict(session, issued=offline.at, expires=offline.at+120)
target = dict(control["inputs"],configuration="2"*64)
version = ops.release(issue,target,offline.status["digest"],ops.digest(ops.ordered(report)),key)
def request(action, **parts):
    body = dict(action=action, machine=node["machine"], role=control["role"], **parts)
    raw = base64.b64encode(ops.canonical(body)).decode()
    return signer.sign(dict(issue, action=action, command=raw),key)
activate = dict(release=version, withdrawal=report)
handoffs = dict(plan=request("plan",**activate), apply=request("apply",**activate))
for decision in ("confirm","restore"):
    status = dict(offline.status,transaction="d"*64)
    evidence = handoff.resolve_command(status,decision,"3"*64,offline.at,key)
    handoffs[decision] = request("resolve",**evidence)
inspectFence = signer.sign(dict(session, action="inspect-fence", fence="8"*64),key)
restore = signer.sign(dict(session, action="return-cluster", fence="8"*64),key)
observe = signer.sign(dict(session,action="observe"),key)
extra = signer.sign(dict(control, action="inspect-exit", command="e30="), key)
control["action"] = "stage"
control["command"] = ops.stage_command(control,dict(observed=dict(digest="1"*64),configuration="2"*64),key)
stage = signer.sign(control,key)
control["inputs"]["generation"] += 1
print(json.dumps(dict(
    issuer=base64.b64encode(der).decode(), at=offline.at, handoffs=handoffs,
    fence=fence, expired=expired, unknown=unknown, unsorted=unsorted,
    inspectFence=inspectFence, restore=restore, observe=observe,
    inspect=inspect, maintain=maintain, unexpected=unexpected, exitcheck=exitcheck, extra=extra,
    stage=stage, changed=signer.sign(control,key))))
`
	cmd := exec.Command("python3", "-B", "-c", fixture)
	cmd.Dir = "../.."
	live := edgehost.Observation{Machine: "machine-a", Boot: "11111111-1111-1111-1111-111111111111", Role: "edge", Current: edgehost.Selection{Engine: "off"}}
	cmd.Stdin = bytes.NewBufferString(live.Digest())
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("create signed fixture: %v: %s", err, out)
	}
	var result struct {
		Handoffs                                                          map[string]map[string]string
		At                                                                int64
		Fence, Expired, Unknown, Unsorted, InspectFence, Restore, Observe map[string]string
		Issuer                                                            string
		Inspect, Stage, Changed, Exitcheck, Extra, Maintain, Unexpected   map[string]string
	}
	if err := json.Unmarshal(out, &result); err != nil {
		t.Fatal(err)
	}
	t.Setenv(IssuerEnv, result.Issuer)
	now := time.Unix(1100, 0)
	check := func(payload map[string]string) error {
		return Validate(Operation, payload, "updater-a", "machine-a", "node-a", now)
	}
	pub, err := key(result.Issuer)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Unix(result.At, 0)
	for _, name := range []string{"plan", "apply", "confirm", "restore"} {
		payload := result.Handoffs[name]
		if err := Validate(Operation, payload, "updater-a", "machine-a", "node-a", at); err != nil {
			t.Fatalf("API rejected %s: %v", name, err)
		}
		var statement OperationStatement
		raw, err := base64.StdEncoding.DecodeString(payload["statement"])
		if err != nil || !decodeStatement(raw, &statement) {
			t.Fatalf("cannot read %s", name)
		}
		body, err := base64.StdEncoding.DecodeString(statement.Command)
		if err != nil {
			t.Fatal(err)
		}
		c, err := edgehost.DecodeCommand(bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if c.Action == "resolve" {
			if c.Evidence.Action != name || c.Evidence.VerifySignature(pub) != nil {
				t.Fatalf("invalid %s evidence", name)
			}
			continue
		}
		if c.Action != name {
			t.Fatalf("decoded %s command for %s", c.Action, name)
		}
		if _, err = edgehost.PrepareRelease(*c.Release, pub, live, c.Withdrawal.Digest(), at); err != nil {
			t.Fatalf("host rejected %s: %v", name, err)
		}
	}
	for name, payload := range map[string]map[string]string{
		"fence": result.Fence, "expired": result.Expired, "unknown": result.Unknown, "unsorted": result.Unsorted,
	} {
		err := Validate(Operation, payload, "updater-a", "machine-a", "node-a", time.Unix(result.At, 0))
		if name == "fence" && err != nil {
			t.Fatalf("Fleet withdrawal could not cross the updater API: %v", err)
		}
		if name != "fence" && err == nil {
			t.Fatalf("accepted %s exit proof", name)
		}
	}
	for name, payload := range map[string]map[string]string{"inspect-fence": result.InspectFence, "return-cluster": result.Restore, "observe": result.Observe} {
		if err := check(payload); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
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
