package store

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"fugue/internal/hostenrollment"
	"fugue/internal/model"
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
	observation := testkit.Must(s.CreateNodeUpdateTask(admin, command.Updater, "", "", hostenrollment.Operation, payload))(t)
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
