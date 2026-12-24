package store

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"fugue/internal/edgehost"
	"strings"
	"testing"
	"time"

	"fugue/internal/hostenrollment"
	"fugue/internal/model"
	"fugue/internal/platformproducer"
	"fugue/internal/staticedgecontract"
	"fugue/internal/testkit"
)

func TestHostEnrollmentNodeUpdateTask(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	testkit.NoErr(t, testkit.Err(s.db.ExecContext(t.Context(), `
    INSERT INTO fugue_node_updaters(id,status,token_prefix,token_hash,machine_id,cluster_node_name,capabilities_json,created_at,updated_at)
    VALUES ('updater-a','active','test','test','machine-a','node-a','["reconcile-edge-host","prepare-edge-host","pair-edge-gateway","report-lvm-localpv-inventory","operate-edge-host"]',now(),now())`)))
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	testkit.NoErr(t, err)
	t.Setenv(hostenrollment.IssuerEnv, base64.StdEncoding.EncodeToString(testkit.Must(x509.MarshalPKIXPublicKey(pub))(t)))
	hash := strings.Repeat("f", 64)
	now := time.Now().Unix()
	command := hostenrollment.Statement{Action: "inspect", Arch: "amd64", Archive: hash, Boot: "00000000-1111-2222-3333-444444444444", Expires: now + 900, Issued: now, Manifest: hash, Manager: hash, Predecessor: "absent", Head: hash[:40], Machine: "machine-a", Node: "node-a", Repository: "example/service", Revision: hash[:40], Schema: "fugue.edge-host-command/v1", Updater: "updater-a"}
	data := testkit.Must(json.Marshal(command))(t)
	payload := map[string]string{"statement": base64.StdEncoding.EncodeToString(data), "signature": hex.EncodeToString(ed25519.Sign(priv, data))}
	create := func(actor model.Principal) (model.NodeUpdateTask, error) {
		return s.CreateNodeUpdateTask(actor, "updater-a", "", "", hostenrollment.Task, payload)
	}
	if _, err := create(model.Principal{}); err == nil {
		t.Fatal("unprivileged host request accepted")
	}
	admin := model.Principal{ActorType: model.ActorTypeSystem, ActorID: "issuer", Scopes: map[string]struct{}{"platform.admin": {}}}
	task := testkit.Must(create(admin))(t)
	if other := testkit.Must(create(admin))(t); task.ID != other.ID {
		t.Fatal("pending enrollment duplicated")
	}
	listed := testkit.Must(s.ListPendingNodeUpdateTasks("updater-a", 1))(t)
	if len(listed) != 1 || listed[0].ID != task.ID || listed[0].MachineID != "machine-a" || listed[0].Payload["statement"] != payload["statement"] || listed[0].Payload["signature"] != payload["signature"] {
		t.Fatal("delivery changed the signed enrollment")
	}
	testkit.Must(s.ClaimNodeUpdateTask(task.ID, "updater-a"))(t)

	// A new routine inventory must not consume the next five-minute poll
	// ahead of signed work with a short execution window.
	testkit.Must(s.CreateNodeUpdateTask(admin, "updater-a", "", "", model.NodeUpdateTaskTypeReportLocalPV, nil))(t)
	command.Action = "check-role"
	command.Predecessor = hash
	command.Role = "edge"
	command.Budget = 512 << 20
	data = testkit.Must(json.Marshal(command))(t)
	payload = map[string]string{"statement": base64.StdEncoding.EncodeToString(data), "signature": hex.EncodeToString(ed25519.Sign(priv, data))}
	if _, err := create(admin); err == nil {
		t.Fatal("wrong capability accepted")
	}
	preparation := testkit.Must(s.CreateNodeUpdateTask(admin, "updater-a", "", "", hostenrollment.Prepare, payload))(t)
	listed = testkit.Must(s.ListPendingNodeUpdateTasks("updater-a", 1))(t)
	if len(listed) != 1 || listed[0].ID != preparation.ID {
		t.Fatal("short-lived role preparation delayed behind ordinary inventory")
	}
	testkit.Must(s.ClaimNodeUpdateTask(preparation.ID, "updater-a"))(t)
	pair := hostenrollment.Pair{Group: "group-a", Generation: 1, Port: 17803, Sender: "node-a", SenderIP: "100.64.5.2", Receiver: "node-b", ReceiverIP: "100.64.5.3"}
	gateway := hostenrollment.GatewayStatement{Schema: "fugue.edge-gateway-command/v1", Action: "create-identity", Pair: pair, Node: command.Node, Machine: command.Machine, Updater: command.Updater, Head: command.Head, Boot: command.Boot, Issued: now, Expires: now + 900}
	data = testkit.Must(json.Marshal(gateway))(t)
	payload = map[string]string{"statement": base64.StdEncoding.EncodeToString(data), "signature": hex.EncodeToString(ed25519.Sign(priv, data))}
	if _, err := s.CreateNodeUpdateTask(model.Principal{}, command.Updater, "", "", hostenrollment.Gateway, payload); err == nil {
		t.Fatal("unauthenticated gateway task accepted")
	}
	staged := testkit.Must(s.CreateNodeUpdateTask(admin, command.Updater, "", "", hostenrollment.Gateway, payload))(t)
	listed = testkit.Must(s.ListPendingNodeUpdateTasks(command.Updater, 1))(t)
	if len(listed) != 1 || listed[0].ID != staged.ID || listed[0].Payload["signature"] != payload["signature"] {
		t.Fatal("signed gateway operation changed or lost priority")
	}
	testkit.Must(s.ClaimNodeUpdateTask(staged.ID, command.Updater))(t)

	// Exercise submission and delivery of an actual sorted nested statement
	// before switching the updater to its independent boot capabilities.
	guard := hostenrollment.OperationStatement{
		Schema: "fugue.edge-host-operation/v1", Action: "fence-cluster", Role: "edge", Head: command.Head,
		Node: command.Node, Machine: command.Machine, Updater: command.Updater,
		Boot: command.Boot, Manager: hash, Issued: now, Expires: now + 120,
		Inputs: &hostenrollment.LaunchInputs{Arch: "amd64", Archive: hash, CoreIP: "192.0.2.1",
			Engine: "worker", Gateway: hash, Generation: 1, Group: "group-a", Listen: "192.0.2.2",
			Manifest: hash, Repository: command.Repository, Revision: command.Revision},
		Exit: &hostenrollment.ClusterExit{Observed: now, SelectionGone: now - 120, DNSExpires: now - 30,
			AdvertisementExpires: now - 45, Agent: hash, Configuration: hash, Coverage: hash, Management: hash,
			Mounts: hash, Predecessor: hash, Report: hash, SSH: hash, Workloads: hash},
	}
	data = testkit.Must(staticedgecontract.CanonicalJSON(testkit.Must(json.Marshal(guard))(t)))(t)
	payload = map[string]string{"statement": base64.StdEncoding.EncodeToString(data), "signature": hex.EncodeToString(ed25519.Sign(priv, data))}
	fence := testkit.Must(s.CreateNodeUpdateTask(admin, command.Updater, "", "", hostenrollment.Operation, payload))(t)
	claimed := testkit.Must(s.ClaimNodeUpdateTask(fence.ID, command.Updater))(t)
	if claimed.Payload["statement"] != payload["statement"] || claimed.Payload["signature"] != payload["signature"] {
		t.Fatal("API changed the host fence before delivery")
	}

	// A fenced registration only receives signed manager work. Inventory
	// and a queued cluster action remain ineligible, including direct claims.
	standalone := model.NodeUpdater{Capabilities: []string{"heartbeat", "standalone-host", hostenrollment.Operation}}
	testkit.Must(s.UpdateNodeUpdaterHeartbeat(command.Updater, standalone))(t)
	operation := hostenrollment.OperationStatement{Schema: "fugue.edge-host-operation/v1", Head: command.Head,
		Action: "observe", Role: "edge", Node: command.Node, Machine: command.Machine, Updater: command.Updater,
		Boot: command.Boot, Manager: hash, Issued: now, Expires: now + 900}
	data = testkit.Must(json.Marshal(operation))(t)
	payload = map[string]string{"statement": base64.StdEncoding.EncodeToString(data), "signature": hex.EncodeToString(ed25519.Sign(priv, data))}
	fleet := model.Principal{ActorType: model.ActorTypeAPIKey, ActorID: "publisher", Scopes: map[string]struct{}{"fleet.host:machine-a:updater-a:node-a:peer": {}}}
	grant, err := hostenrollment.FleetAccess(fleet)
	testkit.NoErr(t, err)
	if _, _, err := s.SetFleetHostDrain(grant, true); err == nil {
		t.Fatal("no signed listener confirmation, but grant changed traffic")
	}
	wrong := fleet
	wrong.Scopes = map[string]struct{}{"fleet.host:other:updater-a:node-a:peer": {}}
	if _, err := s.CreateNodeUpdateTask(wrong, command.Updater, "", "", hostenrollment.Operation, payload); err == nil {
		t.Fatal("accepted mismatched Fleet binding")
	}
	if _, err := s.CreateNodeUpdateTask(fleet, command.Updater, "", "", "report-image-cache-inventory", nil); err == nil {
		t.Fatal("Fleet key authorized a cluster operation")
	}
	tampered := map[string]string{"statement": payload["statement"], "signature": strings.Repeat("0", 128)}
	if _, err := s.CreateNodeUpdateTask(fleet, command.Updater, "", "", hostenrollment.Operation, tampered); err == nil {
		t.Fatal("Fleet key substituted for command signature")
	}
	observation := testkit.Must(s.CreateNodeUpdateTask(fleet, command.Updater, "", "", hostenrollment.Operation, payload))(t)
	if observation.RequestedByID != fleet.ActorID {
		t.Fatal("operation lost its publisher identity")
	}
	listed = testkit.Must(s.ListPendingNodeUpdateTasks(command.Updater, 20))(t)
	if len(listed) != 1 || listed[0].ID != observation.ID {
		t.Fatal("standalone updater did not exclusively receive manager task")
	}
	testkit.Must(s.UpdateNodeUpdaterHeartbeat(command.Updater, model.NodeUpdater{Capabilities: []string{"heartbeat", "standalone-host"}}))(t)
	if _, err := s.ClaimNodeUpdateTask(observation.ID, command.Updater); err == nil {
		t.Fatal("revoked host operation was claimed")
	}
	testkit.Must(s.UpdateNodeUpdaterHeartbeat(command.Updater, standalone))(t)
	testkit.Must(s.ClaimNodeUpdateTask(observation.ID, command.Updater))(t)
}

func installSignedFleetFixture(t *testing.T, s *Store, address, group string) (hostenrollment.FleetGrant, ed25519.PrivateKey, time.Time, time.Time) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	spki, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(hostenrollment.ReceiptIssuersEnv, "")
	t.Setenv(hostenrollment.IssuerEnv, base64.StdEncoding.EncodeToString(spki))
	then := time.Now().UTC().Truncate(time.Second).Add(-50 * time.Minute)
	now := then.Add(50 * time.Minute)
	hash := strings.Repeat("a", 64)
	before := edgehost.Observation{Machine: "machine-a", Boot: "12345678-1234-1234-1234-123456789012", Role: "edge", Current: edgehost.Selection{Engine: "off"}}
	live := edgehost.Observation{Machine: before.Machine, Boot: "12345678-1234-1234-1234-123456789013", Role: "edge",
		Current:    edgehost.Selection{Engine: "worker", Generation: 1, Revision: hash[:40], Manifest: hash, Configuration: hash},
		Invocation: hash[:32], Started: 123, Executable: hash, Sockets: hash}
	u := model.NodeUpdater{ID: "updater-a", ClusterNodeName: "edge-a", MachineID: before.Machine, Status: "active", LastHeartbeatAt: &now,
		Capabilities: []string{"heartbeat", "standalone-host", hostenrollment.Operation}, Labels: map[string]string{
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
	add := func(task string, op hostenrollment.OperationStatement, result any) {
		op.Role = "edge"
		op.Schema = "fugue.edge-host-operation/v1"
		op.Machine, op.Node, op.Updater, op.Manager, op.Head = u.MachineID, u.ClusterNodeName, u.ID, hash, hash[:40]
		op.Expires = op.Issued + 600
		claimed := time.Unix(op.Issued+2, 0).UTC()
		done := claimed.Add(time.Second)
		raw, err := staticedgecontract.CanonicalJSON(encode(op))
		if err != nil {
			t.Fatal(err)
		}
		data := map[string]any{"boot": op.Boot, "head": op.Head, "machine": op.Machine, "action": op.Action, "statement": fmt.Sprintf("%x", sha256.Sum256(raw)), "result": result}
		tasks[task] = model.NodeUpdateTask{ID: task, Type: hostenrollment.Operation, Status: "completed", NodeUpdaterID: u.ID, MachineID: u.MachineID, ClusterNodeName: u.ClusterNodeName,
			CreatedAt: then, ClaimedAt: &claimed, CompletedAt: &done, ResultMessage: string(encode(data)),
			Payload: map[string]string{"statement": base64.StdEncoding.EncodeToString(raw), "signature": hex.EncodeToString(ed25519.Sign(key, raw))}}
	}
	proof := &hostenrollment.ClusterExit{AdvertisementExpires: then.Unix() - 6, SelectionGone: then.Unix() - 100, DNSExpires: then.Unix() - 40, Observed: then.Unix(),
		Agent: hash, Configuration: hash, Coverage: hash, Management: hash, Mounts: hash, Predecessor: before.Digest(), Report: hash, SSH: hash, Workloads: hash}
	inputs := &hostenrollment.LaunchInputs{Arch: "amd64", Archive: hash, CoreIP: "192.0.2.16", Engine: "worker", Gateway: hash, Generation: 1, Group: group, Listen: address, Manifest: hash, Repository: "example/platform", Revision: hash[:40]}
	add("guard", hostenrollment.OperationStatement{Action: "fence-cluster", Boot: before.Boot, Issued: then.Unix(), Exit: proof, Inputs: inputs},
		map[string]any{"state": "fenced", "report": hash, "fence": hash, "observed": edgehost.Status{Live: before, State: "unassigned", Digest: before.Digest()}, "previous_boot": before.Boot})
	cmd := edgehost.Command{Action: "resolve", Machine: u.MachineID, Role: "edge", Evidence: &edgehost.Evidence{Schema: "fugue.edge-host-observation/v1", At: then.Add(295 * time.Second), Action: "confirm", Transaction: hash, Observation: live.Digest(), Report: hash}}
	msg := append([]byte(cmd.Evidence.Schema+"\n"), encode(cmd.Evidence)...)
	cmd.Evidence.Signature = hex.EncodeToString(ed25519.Sign(key, msg))
	add("accept", hostenrollment.OperationStatement{Action: "resolve", Command: base64.StdEncoding.EncodeToString(encode(cmd)), Boot: live.Boot, Issued: then.Unix() + 300},
		map[string]any{"transaction": hash, "observed": edgehost.Status{Live: live, Digest: live.Digest(), Transaction: hash, State: edgehost.Committed}})

	ctx := t.Context()
	_, err = s.db.ExecContext(ctx,
		"INSERT INTO fugue_node_updaters(id,status,token_prefix,token_hash,machine_id,cluster_node_name,labels_json,capabilities_json,last_heartbeat_at,created_at,updated_at) VALUES ($1,'active','test','test',$2,$3,$4,$5,$6,now(),now())", u.ID, u.MachineID, u.ClusterNodeName, encode(u.Labels), encode(u.Capabilities), now)
	testkit.NoErr(t, err)
	for _, item := range tasks {
		_, err = s.db.ExecContext(ctx,
			"INSERT INTO fugue_node_update_tasks(id,node_updater_id,machine_id,cluster_node_name,task_type,status,payload_json,result_message,created_at,updated_at,claimed_at,completed_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)", item.ID, item.NodeUpdaterID, item.MachineID, item.ClusterNodeName, item.Type, item.Status, encode(item.Payload), item.ResultMessage, item.CreatedAt, now, item.ClaimedAt, item.CompletedAt)
		testkit.NoErr(t, err)
	}
	_, _, err = s.CreateEdgeNodeToken(model.EdgeNode{ID: u.ClusterNodeName, EdgeGroupID: inputs.Group, PublicIPv4: address, WorkloadMode: model.EdgeWorkloadModeDynamic, CanaryState: model.EdgeCanaryStateCanary, CanaryWeight: 1})
	testkit.NoErr(t, err)
	g := hostenrollment.FleetGrant{Updater: u.ID, Machine: u.MachineID, Sender: u.ClusterNodeName, Receiver: "peer"}
	return g, key, then, now
}

func TestFleetHostDrainUsesSignedSelection(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	g, _, then, now := installSignedFleetFixture(t, s, "192.0.2.8", "group-a")
	ctx := t.Context()
	deny := func(target hostenrollment.FleetGrant, draining bool) {
		t.Helper()
		if _, _, err := s.SetFleetHostDrain(target, draining); !errors.Is(err, ErrConflict) {
			t.Fatalf("expected a rejected handoff, got %v", err)
		}
	}
	wrong := g
	wrong.Machine = "foreign"
	deny(wrong, true)
	deny(g, false)
	withdrawn, _, err := s.SetFleetHostDrain(g, true)
	testkit.NoErr(t, err)
	if !withdrawn.Draining || withdrawn.CanaryState != model.EdgeCanaryStateDrained || withdrawn.CanaryWeight != 1 {
		t.Fatal("withdrawal changed the admission weight")
	}
	deny(g, true)
	_, err = s.db.ExecContext(ctx, "UPDATE fugue_node_updaters SET last_heartbeat_at=$1 WHERE id=$2", then, g.Updater)
	testkit.NoErr(t, err)
	deny(g, false)
	_, err = s.db.ExecContext(ctx, "UPDATE fugue_node_updaters SET last_heartbeat_at=$1 WHERE id=$2", now, g.Updater)
	testkit.NoErr(t, err)
	resumed, _, err := s.SetFleetHostDrain(g, false)
	testkit.NoErr(t, err)
	if resumed.Draining || resumed.CanaryState != model.EdgeCanaryStateCanary || resumed.CanaryWeight != 1 {
		t.Fatal("failed to restore original canary")
	}
	deny(g, false)
	_, err = s.db.ExecContext(ctx, "UPDATE fugue_edge_nodes SET canary_weight=2 WHERE id=$1", g.Sender)
	testkit.NoErr(t, err)
	deny(g, true)
}

func TestFleetDNSMaintenanceTransaction(t *testing.T) {
	f := physicalDNSReconfigurationFixture(t)
	g, key, _, now := installSignedFleetFixture(t, f.s, "8.8.8.8", "edge-group-a")
	ctx := t.Context()
	selected, err := f.s.BoundHostSelection(ctx, g.Sender, g)
	testkit.NoErr(t, err)
	p := model.Principal{ActorType: model.ActorTypeAPIKey, ActorID: "publisher", Scopes: map[string]struct{}{"fleet.host:" + g.Machine + ":" + g.Updater + ":" + g.Sender + ":" + g.Receiver: {}}}
	pre := *f.request.ProducerReconfiguration
	pre.Operation = "edge_offline"
	d := hostenrollment.DNSMaintenance{Schema: "fugue.edge-dns-maintenance/v1", Action: "exclude", Head: strings.Repeat("b", 40), Machine: g.Machine, Updater: g.Updater, Node: g.Sender, Receiver: g.Receiver, Boot: selected.Boot, Group: selected.Group, Address: selected.Address, Invocation: selected.Receiver.Invocation, Issued: now.Unix(), Expires: now.Unix() + 600, Precondition: pre}
	sign := func(d hostenrollment.DNSMaintenance) map[string]string {
		raw := testkit.Must(json.Marshal(d))(t)
		stmt := testkit.Must(staticedgecontract.CanonicalJSON(raw))(t)
		return map[string]string{"statement": base64.StdEncoding.EncodeToString(stmt), "signature": hex.EncodeToString(ed25519.Sign(key, stmt))}
	}
	previous, err := platformproducer.Decode(f.old)
	testkit.NoErr(t, err)
	old, err := f.s.GetPlatformArtifact(previous.DNSPolicyArtifactID)
	testkit.NoErr(t, err)
	content, err := platformproducer.MaintenanceDNS(old.Content, d.Action, d.Node, d.Group, d.Address, d.Head)
	testkit.NoErr(t, err)
	src := savePhysicalDNSTestArtifact(t, f.s, old.ArtifactKind, old.ScopeKey, content["generation"].(string), content)
	policy := platformproducer.MaintenanceProducer(f.old.Content, src, d.Head)
	candidate := savePhysicalDNSTestArtifact(t, f.s, f.old.ArtifactKind, f.old.ScopeKey, policy["generation"].(string), policy)
	for _, change := range []string{"expired", "new_listener", "unrelated_hold", "wrong_binding", "unsigned", "stale_full"} {
		t.Run(change, func(t *testing.T) {
			changed := d
			switch change {
			case "expired":
				changed.Issued -= 700
				changed.Expires -= 700
			case "new_listener":
				changed.Invocation = strings.Repeat("c", 32)
			case "unrelated_hold":
				changed.Address = "9.9.9.9"
			case "wrong_binding":
				changed.Receiver = "different"
			case "stale_full":
				changed.Precondition.ServingFull.FencingToken++
			}
			envelope := sign(changed)
			if change == "unsigned" {
				delete(envelope, "signature")
			}
			if _, err := f.s.ReleaseFleetMaintenance(ctx, candidate, changed, envelope, p); err == nil {
				t.Fatal("unauthorized DNS writer advanced the policy")
			}
		})
	}
	release, err := f.s.ReleaseFleetMaintenance(ctx, candidate, d, sign(d), p)
	testkit.NoErr(t, err)
	if release.ArtifactID != candidate.ID || release.ReleaseChannel != "shadow" || release.ReleasedByID != p.ActorID {
		t.Fatal("wrong producer or audit actor")
	}
	full, rel, ok, err := f.s.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "full")
	if err != nil || !ok || publicationPin(full, rel) != pre.ServingFull {
		t.Fatal("maintenance writer changed serving full")
	}
}
