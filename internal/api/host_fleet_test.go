package api

import (
	"errors"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/hostenrollment"
	"fugue/internal/model"
	"fugue/internal/store"
)

func TestFleetInventoryAndHistory(t *testing.T) {
	g := hostenrollment.FleetGrant{Machine: "machine", Updater: "updater", Sender: "sender", Receiver: "receiver"}
	u := model.NodeUpdater{ID: g.Updater, Status: "active", MachineID: g.Machine, ClusterNodeName: g.Sender}
	unrelated := model.NodeUpdater{ID: "another", Status: "active", MachineID: "alternate", ClusterNodeName: "other"}
	if rows, err := fleetUpdater(g, []model.NodeUpdater{u, unrelated}); err != nil || len(rows) != 1 || rows[0].ID != u.ID {
		t.Fatal("incorrect scoped inventory")
	}
	for _, row := range []model.NodeUpdater{
		{ID: "another", Status: "active", MachineID: g.Machine, ClusterNodeName: "another"},
		{ID: "another", Status: "active", MachineID: "other", ClusterNodeName: g.Sender},
		{ID: u.ID, Status: "active", MachineID: "other", ClusterNodeName: "other"},
	} {
		if rows, err := fleetUpdater(g, []model.NodeUpdater{u, row}); !errors.Is(err, store.ErrConflict) || rows != nil {
			t.Fatal("identity collision hidden by filter")
		}
	}
	item := model.NodeUpdateTask{NodeUpdaterID: u.ID, MachineID: u.MachineID, ClusterNodeName: u.ClusterNodeName, ID: "a", Status: "completed", Type: "other", ResultMessage: "private", ErrorMessage: "private", Payload: map[string]string{"a": "private"}}
	rows := []model.NodeUpdateTask{item}
	if err := fleetTaskResults(g, rows, false); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("unrelated task was disclosed")
	}
	if err := fleetTaskResults(g, rows, true); err != nil || rows[0].ID != item.ID || rows[0].Type != item.Type || rows[0].Payload != nil || rows[0].ErrorMessage != "" || rows[0].ResultMessage != "" {
		t.Fatal("summary leaked task contents or hid an intervening operation")
	}
	item.Type = hostenrollment.Operation
	item.MachineID = "foreign"
	if err := fleetTaskResults(g, []model.NodeUpdateTask{item}, false); !errors.Is(err, store.ErrConflict) {
		t.Fatal("wrong host exposed through operation ID")
	}
}

// Issue a dedicated credential over the real generated routes, exercise the
// read boundaries, then revoke it. The test uses an empty loopback database.
func TestFleetKeyLifecycleHTTP(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	_, admin := mustCreateAPIKey(t, s, "", "owner", []string{"platform.admin"})
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	tenant := mustCreateTenant(t, s, "Tenant")
	_, tenantAdmin := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"apikey.write"})
	const scope = "fleet.host:machine:updater:sender:receiver"
	payload := map[string]any{"label": "publisher", "scopes": []string{scope}}
	mustJSONRequest(t, server, "POST", "/v1/api-keys", tenantAdmin, payload, 403)
	payload["tenant_id"] = tenant.ID
	mustJSONRequest(t, server, "POST", "/v1/api-keys", admin, payload, 403)
	delete(payload, "tenant_id")
	issued := mustJSONRequest(t, server, "POST", "/v1/api-keys", admin, payload, 201)
	var key struct {
		Key    model.APIKey `json:"api_key"`
		Secret string       `json:"secret"`
	}
	mustDecodeJSON(t, issued, &key)
	if key.Key.ID == "" || key.Key.TenantID != "" || key.Secret == "" || len(key.Key.Scopes) != 1 || key.Key.Scopes[0] != scope {
		t.Fatal("missing scoped identity")
	}
	mustJSONRequest(t, server, "GET", "/v1/node-updaters", key.Secret, nil, 200)
	mustJSONRequest(t, server, "GET", "/v1/node-update-tasks?task_id=absent&limit=1", key.Secret, nil, 200)
	mustJSONRequest(t, server, "GET", "/v1/edge/nodes/receiver", key.Secret, nil, 404)
	mustJSONRequest(t, server, "POST", "/v1/admin/edge/nodes/receiver/drain", key.Secret, nil, 403)
	mustJSONRequest(t, server, "POST", "/v1/admin/edge/nodes/sender/drain", key.Secret, nil, 404)
	mustJSONRequest(t, server, "POST", "/v1/node-update-tasks", key.Secret, map[string]any{"node_updater_id": "updater", "type": "restart-k3s-agent"}, 403)
	mustJSONRequest(t, server, "GET", "/v1/api-keys", key.Secret, nil, 403)
	mustJSONRequest(t, server, "GET", "/v1/apps", key.Secret, nil, 403)
	mustJSONRequest(t, server, "PATCH", "/v1/api-keys/"+key.Key.ID, admin, map[string]any{"scopes": []string{scope, "platform.admin"}}, 403)
	mustJSONRequest(t, server, "POST", "/v1/api-keys/"+key.Key.ID+"/disable", admin, nil, 200)
	mustJSONRequest(t, server, "GET", "/v1/node-updaters", key.Secret, nil, 401)
}
