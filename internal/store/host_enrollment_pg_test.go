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
	"fugue/internal/testkit"
)

func TestHostEnrollmentNodeUpdateTask(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	testkit.NoErr(t, testkit.Err(s.db.ExecContext(t.Context(), `
    INSERT INTO fugue_node_updaters(id,status,token_prefix,token_hash,machine_id,cluster_node_name,capabilities_json,created_at,updated_at)
    VALUES ('updater-a','active','test','test','machine-a','node-a','["reconcile-edge-host"]',now(),now())`)))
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
}
