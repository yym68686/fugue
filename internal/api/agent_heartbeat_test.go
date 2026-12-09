package api

import (
	"net/http"
	"testing"
	"time"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
)

func TestAgentHeartbeatPersistsCellSnapshotLabels(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Cell Tenant")
	_, nodeSecret, err := stateStore.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	runtimeObj, runtimeKey, err := func() (model.Runtime, string, error) {
		_, runtimeObj, runtimeKey, err := stateStore.BootstrapNode(nodeSecret, "worker-1", "https://old.example.com", map[string]string{"user": "kept"}, "worker-1", "fingerprint-1")
		return runtimeObj, runtimeKey, err
	}()
	mustNoErr(t, err)

	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/agent/heartbeat", runtimeKey, map[string]any{
		"cell_snapshot": runtime.CellSnapshot{
			RuntimeID:         runtimeObj.ID,
			RuntimeName:       "worker-1",
			MachineName:       "worker-1",
			Endpoint:          "100.64.0.10",
			ObservedPeerCount: 1,
			OutboxPending:     2,
			ObservedAt:        time.Date(2026, 4, 28, 1, 2, 3, 0, time.UTC),
			Mesh: runtime.CellMesh{
				Provider:        "tailscale",
				IP:              "100.64.0.10",
				Hostname:        "fugue-worker-1",
				DiscoverySource: "tailscale",
			},
			Peers: []runtime.CellPeer{{Hostname: "fugue-worker-2", IP: "100.64.0.11", Online: true}},
		},
	})
	mustStatus(t, recorder, http.StatusOK)

	updated, err := stateStore.GetRuntime(runtimeObj.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, updated.Endpoint == "100.64.0.10", "expected endpoint to follow cell snapshot, got %q", updated.Endpoint)
	testkit.Requiref(t, updated.Labels["user"] == "kept", "expected user label to be preserved, got %+v", updated.Labels)
	testkit.Requiref(t, updated.Labels[runtime.CellRuntimeLabelMeshIP] == "100.64.0.10", "expected mesh ip label, got %+v", updated.Labels)
	testkit.Requiref(t, updated.Labels[runtime.CellRuntimeLabelPeerCount] == "1", "expected peer count label, got %+v", updated.Labels)
	testkit.Requiref(t, updated.Labels[runtime.CellRuntimeLabelObservedPeers] == "1", "expected observed peer count label, got %+v", updated.Labels)
	testkit.Requiref(t, updated.Labels[runtime.CellRuntimeLabelOutboxPending] == "2", "expected outbox label, got %+v", updated.Labels)
}
