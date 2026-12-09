package controller

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestMarkRuntimeOfflineStaleSyncsManagedOwnedClusterRuntimeStatuses(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, stateStore, "Acme")

	_, readySecret, err := stateStore.CreateNodeKey(tenant.ID, "ready")
	mustNoErr(t, err)
	_, readyRuntime, err := stateStore.BootstrapClusterNode(readySecret, "cluster-ready", "https://ready.example.com", nil, "cluster-ready", "cluster-ready")
	mustNoErr(t, err)
	_, notReadySecret, err := stateStore.CreateNodeKey(tenant.ID, "not-ready")
	mustNoErr(t, err)
	_, notReadyRuntime, err := stateStore.BootstrapClusterNode(notReadySecret, "cluster-not-ready", "https://not-ready.example.com", nil, "cluster-not-ready", "cluster-not-ready")
	mustNoErr(t, err)
	_, missingSecret, err := stateStore.CreateNodeKey(tenant.ID, "missing")
	mustNoErr(t, err)
	_, missingRuntime, err := stateStore.BootstrapClusterNode(missingSecret, "cluster-missing", "https://missing.example.com", nil, "cluster-missing", "cluster-missing")
	mustNoErr(t, err)
	readyNodeName := readyRuntime.ClusterNodeName
	if readyNodeName == "" {
		readyNodeName = readyRuntime.Name
	}
	notReadyNodeName := notReadyRuntime.ClusterNodeName
	if notReadyNodeName == "" {
		notReadyNodeName = notReadyRuntime.Name
	}
	beforeSeenAt := readyRuntime.LastSeenAt
	beforeHeartbeatAt := readyRuntime.LastHeartbeatAt
	testkit.Require(t, !(beforeSeenAt == nil || beforeHeartbeatAt == nil), "expected bootstrap runtime timestamps to be set")

	time.Sleep(10 * time.Millisecond)

	kubeServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/nodes" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]any{
			"items": []map[string]any{
				{
					"metadata": map[string]any{"name": readyNodeName},
					"status": map[string]any{
						"conditions": []map[string]any{{"type": "Ready", "status": "True"}},
					},
				},
				{
					"metadata": map[string]any{"name": notReadyNodeName},
					"status": map[string]any{
						"conditions": []map[string]any{{"type": "Ready", "status": "False"}},
					},
				},
			},
		}); err != nil {
			t.Fatalf("encode nodes: %v", err)
		}
	}))
	defer kubeServer.Close()

	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			KubectlApply:        true,
			RuntimeOfflineAfter: time.Hour,
		},
		Logger: log.New(io.Discard, "", 0),
		newKubeClient: func(namespace string) (*kubeClient, error) {
			return &kubeClient{
				client:      kubeServer.Client(),
				baseURL:     kubeServer.URL,
				bearerToken: "test",
				namespace:   namespace,
			}, nil
		},
	}

	mustNoErr(t, svc.markRuntimeOfflineStale(context.Background()))

	readyRuntime, err = stateStore.GetRuntime(readyRuntime.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, readyRuntime.Status == model.RuntimeStatusActive, "expected ready runtime active, got %q", readyRuntime.Status)
	if readyRuntime.LastSeenAt == nil || !readyRuntime.LastSeenAt.After(*beforeSeenAt) {
		t.Fatalf("expected ready runtime last_seen_at to advance, got %v <= %v", readyRuntime.LastSeenAt, beforeSeenAt)
	}
	if readyRuntime.LastHeartbeatAt == nil || !readyRuntime.LastHeartbeatAt.After(*beforeHeartbeatAt) {
		t.Fatalf("expected ready runtime last_heartbeat_at to advance, got %v <= %v", readyRuntime.LastHeartbeatAt, beforeHeartbeatAt)
	}
	notReadyRuntime, err = stateStore.GetRuntime(notReadyRuntime.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, notReadyRuntime.Status == model.RuntimeStatusOffline, "expected not-ready runtime offline, got %q", notReadyRuntime.Status)
	notReadyMachine, err := stateStore.GetMachineByClusterNodeName(notReadyNodeName)
	mustNoErr(t, err)
	testkit.Requiref(t, notReadyMachine.Status == model.RuntimeStatusOffline, "expected not-ready machine offline, got %q", notReadyMachine.Status)
	missingRuntime, err = stateStore.GetRuntime(missingRuntime.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, missingRuntime.Status == model.RuntimeStatusOffline, "expected missing runtime offline, got %q", missingRuntime.Status)
	missingMachine, err := stateStore.GetMachineByClusterNodeName(missingRuntime.ClusterNodeName)
	mustNoErr(t, err)
	testkit.Requiref(t, missingMachine.Status == model.RuntimeStatusOffline, "expected missing machine offline, got %q", missingMachine.Status)
}
