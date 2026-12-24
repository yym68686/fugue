package hostenrollment

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"fugue/internal/edgehost"
	"fugue/internal/model"
)

func TestSelectedHostRequiresSignedFenceAndCurrentListener(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	spki, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(IssuerEnv, base64.StdEncoding.EncodeToString(spki))
	then := time.Unix(1_750_000_000, 0).UTC()
	now := then.Add(50 * time.Minute)
	hash := strings.Repeat("a", 64)
	address := "192.0.2.8"
	before := edgehost.Observation{Machine: "machine-a", Boot: "12345678-1234-1234-1234-123456789012", Role: "edge", Current: edgehost.Selection{Engine: "off"}}
	live := edgehost.Observation{Machine: before.Machine, Boot: "12345678-1234-1234-1234-123456789013", Role: "edge",
		Current:    edgehost.Selection{Engine: "worker", Generation: 1, Revision: hash[:40], Manifest: hash, Configuration: hash},
		Invocation: hash[:32], Started: 123, Executable: hash, Sockets: hash}
	u := model.NodeUpdater{ID: "updater-a", ClusterNodeName: "edge-a", MachineID: before.Machine, Status: "active", LastHeartbeatAt: &now,
		Capabilities: []string{"heartbeat", "standalone-host", Operation}, Labels: map[string]string{
			"fugue.io/host-fence": hash, "fugue.io/host-fence-task": "guard", "fugue.io/host-confirm-task": "accept",
			"fugue.io/host-observation": live.Digest(), "fugue.io/host-boot-id": live.Boot}}
	encode := func(v any) []byte {
		b, e := json.Marshal(v)
		if e != nil {
			t.Fatal(e)
		}
		return b
	}
	tasks := map[string]model.NodeUpdateTask{}
	add := func(task string, op OperationStatement, result any) {
		op.Role = "edge"
		op.Schema = "fugue.edge-host-operation/v1"
		op.Machine, op.Node, op.Updater, op.Manager, op.Head = u.MachineID, u.ClusterNodeName, u.ID, hash, hash[:40]
		if task == "successor" {
			op.Manager = strings.Repeat("c", 64)
		}
		op.Expires = op.Issued + 600
		claimed := time.Unix(op.Issued+2, 0).UTC()
		done := claimed.Add(time.Second)
		raw, err := canonicalStatement(op)
		if err != nil {
			t.Fatal(err)
		}
		data := map[string]any{"boot": op.Boot, "head": op.Head, "machine": op.Machine, "action": op.Action, "statement": fmt.Sprintf("%x", sha256.Sum256(raw)), "result": result}
		tasks[task] = model.NodeUpdateTask{ID: task, Type: Operation, Status: "completed", NodeUpdaterID: u.ID, MachineID: u.MachineID, ClusterNodeName: u.ClusterNodeName,
			CreatedAt: then, ClaimedAt: &claimed, CompletedAt: &done, ResultMessage: string(encode(data)),
			Payload: map[string]string{"statement": base64.StdEncoding.EncodeToString(raw), "signature": hex.EncodeToString(ed25519.Sign(key, raw))}}
	}
	proof := &ClusterExit{AdvertisementExpires: then.Unix() - 6, SelectionGone: then.Unix() - 100, DNSExpires: then.Unix() - 40, Observed: then.Unix(),
		Agent: hash, Configuration: hash, Coverage: hash, Management: hash, Mounts: hash, Predecessor: before.Digest(), Report: hash, SSH: hash, Workloads: hash}
	inputs := &LaunchInputs{Arch: "amd64", Archive: hash, CoreIP: "192.0.2.16", Engine: "worker", Gateway: hash, Generation: 1, Group: "group-a", Listen: address, Manifest: hash, Repository: "example/platform", Revision: hash[:40]}
	add("guard", OperationStatement{Action: "fence-cluster", Boot: before.Boot, Issued: then.Unix(), Exit: proof, Inputs: inputs},
		map[string]any{"state": "fenced", "report": hash, "fence": hash, "observed": edgehost.Status{Live: before, State: "unassigned", Digest: before.Digest()}, "previous_boot": before.Boot})
	cmd := edgehost.Command{Action: "resolve", Machine: u.MachineID, Role: "edge", Evidence: &edgehost.Evidence{Schema: "fugue.edge-host-observation/v1", At: then.Add(295 * time.Second), Action: "confirm", Transaction: hash, Observation: live.Digest(), Report: hash}}
	msg := append([]byte(cmd.Evidence.Schema+"\n"), encode(cmd.Evidence)...)
	cmd.Evidence.Signature = hex.EncodeToString(ed25519.Sign(key, msg))
	add("accept", OperationStatement{Action: "resolve", Command: base64.StdEncoding.EncodeToString(encode(cmd)), Boot: live.Boot, Issued: then.Unix() + 300},
		map[string]any{"transaction": hash, "observed": edgehost.Status{Live: live, Digest: live.Digest(), Transaction: hash, State: edgehost.Committed}})
	read := func(id, owner string) (model.NodeUpdateTask, error) { return tasks[id], nil }
	selected, err := Selected(u, now, read)
	if err != nil || selected.Address != address || selected.Credential != CredentialPrefix+live.Digest() || selected.Receiver.Invocation != live.Invocation {
		t.Fatalf("selected receiver not verified: %v", err)
	}
	t.Run("issuer rotation retains only pinned completed tasks", func(t *testing.T) {
		next, nextKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		der, err := x509.MarshalPKIXPublicKey(next)
		if err != nil {
			t.Fatal(err)
		}
		t.Setenv(IssuerEnv, base64.StdEncoding.EncodeToString(der))
		if _, err := Selected(u, now, read); err == nil {
			t.Fatal("old commands became trusted without pinned receipts")
		}
		oldIssuer := base64.StdEncoding.EncodeToString(spki)
		oldFence, oldSelection := tasks["guard"], tasks["accept"]
		pins := map[string]string{completedTaskDigest(oldFence): oldIssuer}
		t.Setenv(ReceiptIssuersEnv, string(encode(pins)))
		if _, err := Selected(u, now, read); err == nil {
			t.Fatal("pinning the exit alone must not authorize an old confirmation")
		}
		pins[completedTaskDigest(oldSelection)] = oldIssuer
		t.Setenv(ReceiptIssuersEnv, string(encode(pins)))
		got, err := Selected(u, now, read)
		if err != nil || got != selected {
			t.Fatalf("exact old selection changed on rotation: %v", err)
		}
		for _, task := range []model.NodeUpdateTask{oldFence, oldSelection} {
			if err := Validate(Operation, task.Payload, u.ID, u.MachineID, u.ClusterNodeName, *task.ClaimedAt); err == nil {
				t.Fatalf("retired signature accepted at original command time for %s", task.ID)
			}
		}
		defer func() { tasks["accept"] = oldSelection }()
		changed := oldSelection
		changed.ResultMessage += " "
		tasks["accept"] = changed
		if _, err := Selected(u, now, read); err == nil {
			t.Fatal("original task signature reused on different receipt bytes")
		}
		tasks["accept"] = oldSelection
		originalKey := key
		key = nextKey
		defer func() { key = originalKey }()
		confirm := func() {
			add("accept", OperationStatement{Action: "resolve", Command: base64.StdEncoding.EncodeToString(encode(cmd)), Boot: live.Boot, Issued: then.Unix() + 300},
				map[string]any{"transaction": hash, "observed": edgehost.Status{Live: live, Digest: live.Digest(), Transaction: hash, State: edgehost.Committed}})
		}
		confirm()
		if _, err := Selected(u, now, read); err == nil {
			t.Fatal("accepted old probe evidence inside a new command")
		}
		oldSig := cmd.Evidence.Signature
		defer func() { cmd.Evidence.Signature = oldSig }()
		cmd.Evidence.Signature = hex.EncodeToString(ed25519.Sign(nextKey, msg))
		confirm()
		if got, err := Selected(u, now, read); err != nil || got != selected {
			t.Fatalf("new selection over historical exit failed: %v", err)
		}
		t.Setenv(FenceManagersEnv, string(encode(map[string]string{hash: strings.Repeat("c", 64)})))
		if _, err := Selected(u, now, read); err == nil {
			t.Fatal("new command still trusted the retired manager")
		}
		tasks["accept"] = oldSelection
		if got, err := Selected(u, now, read); err != nil || got != selected {
			t.Fatalf("lost historical listener while replacing manager: %v", err)
		}
		add("successor", OperationStatement{Action: "resolve", Command: base64.StdEncoding.EncodeToString(encode(cmd)), Boot: live.Boot, Issued: then.Unix() + 300},
			map[string]any{"transaction": hash, "observed": edgehost.Status{Live: live, Digest: live.Digest(), Transaction: hash, State: edgehost.Committed}})
		u.Labels["fugue.io/host-confirm-task"] = "successor"
		defer func() { u.Labels["fugue.io/host-confirm-task"] = "accept" }()
		if got, err := Selected(u, now, read); err != nil || got != selected {
			t.Fatalf("matching successor rejected: %v", err)
		}
		t.Setenv(FenceManagersEnv, string(encode(map[string]string{strings.Repeat("e", 64): strings.Repeat("c", 64)})))
		if _, err := Selected(u, now, read); err == nil {
			t.Fatal("accepted a different cluster exit")
		}
		t.Setenv(FenceManagersEnv, string(encode(map[string]string{hash: strings.Repeat("c", 64)})))
		t.Setenv(IssuerEnv, "")
		if _, err := Selected(u, now, read); err == nil {
			t.Fatal("pinned evidence must not replace the active issuer")
		}
	})
	valid := tasks["accept"]
	cmd.Evidence.Report = strings.Repeat("b", 64)
	add("accept", OperationStatement{Action: "resolve", Command: base64.StdEncoding.EncodeToString(encode(cmd)), Boot: live.Boot, Issued: then.Unix() + 300},
		map[string]any{"transaction": hash, "observed": edgehost.Status{Live: live, Digest: live.Digest(), Transaction: hash, State: edgehost.Committed}})
	if _, err := Selected(u, now, read); err == nil {
		t.Error("accepted modified probe report despite invalid inner signature")
	}
	tasks["accept"] = valid
	for _, field := range []string{"host-fence", "host-boot-id", "host-fence-task", "host-confirm-task", "host-observation"} {
		other := u
		other.Labels = maps.Clone(u.Labels)
		delete(other.Labels, "fugue.io/"+field)
		if _, err := Selected(other, now, read); err == nil {
			t.Errorf("accepted missing %s", field)
		}
	}
	if _, err := Selected(u, now.Add(8*time.Minute), read); err == nil {
		t.Fatal("accepted stale updater")
	}
	for _, id := range []string{"guard", "accept"} {
		before := tasks[id].Payload["signature"]
		tasks[id].Payload["signature"] = strings.Repeat("0", 128)
		if _, err := Selected(u, now, read); err == nil {
			t.Errorf("accepted unauthenticated %s", id)
		}
		tasks[id].Payload["signature"] = before
	}
}

func TestMalformedManagerBindingsFailClosed(t *testing.T) {
	hash := strings.Repeat("a", 64)
	pair := "\"" + hash + "\":\"" + hash + "\""
	for _, bad := range []string{"null", "[]", "{bad", "{" + pair + "," + pair + "}", "{\"" + hash + "\":\"manager\"}", "{\"exit\":\"" + hash + "\"}"} {
		t.Setenv(FenceManagersEnv, bad)
		if _, err := FenceManagers(); err == nil || matchesFenceManager(hash, hash, hash, true) {
			t.Fatalf("accepted ambiguous manager binding %s", bad)
		}
	}
}
