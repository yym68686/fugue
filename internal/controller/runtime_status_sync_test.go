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

	_, readySecret := testkit.Must2(stateStore.CreateNodeKey(tenant.ID, "ready"))(t)
	_, readyRuntime := testkit.Must2(stateStore.BootstrapClusterNode(readySecret, "cluster-ready", "https://ready.example.com", nil, "cluster-ready", "cluster-ready"))(t)
	_, notReadySecret := testkit.Must2(stateStore.CreateNodeKey(tenant.ID, "not-ready"))(t)
	_, notReadyRuntime := testkit.Must2(stateStore.BootstrapClusterNode(notReadySecret, "cluster-not-ready", "https://not-ready.example.com", nil, "cluster-not-ready", "cluster-not-ready"))(t)
	_, missingSecret := testkit.Must2(stateStore.CreateNodeKey(tenant.ID, "missing"))(t)
	_, missingRuntime := testkit.Must2(stateStore.BootstrapClusterNode(missingSecret, "cluster-missing", "https://missing.example.com", nil, "cluster-missing", "cluster-missing"))(t)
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
		testkit.NoErr(t, json.NewEncoder(w).Encode(map[string]any{
			"items": []map[string]any{
				{
					"metadata": map[string]any{"name": readyNodeName},
					"status":   map[string]any{"conditions": []map[string]any{{"type": "Ready", "status": "True"}}},
				},
				{
					"metadata": map[string]any{"name": notReadyNodeName},
					"status":   map[string]any{"conditions": []map[string]any{{"type": "Ready", "status": "False"}}},
				},
			},
		}), "encode nodes")
	}))
	defer kubeServer.Close()

	svc := &Service{
		Store:  stateStore,
		Config: config.ControllerConfig{KubectlApply: true, RuntimeOfflineAfter: time.Hour},
		Logger: log.New(io.Discard, "", 0),
		newKubeClient: func(namespace string) (*kubeClient, error) {
			return &kubeClient{client: kubeServer.Client(), baseURL: kubeServer.URL, bearerToken: "test", namespace: namespace}, nil
		},
	}

	mustNoErr(t, svc.markRuntimeOfflineStale(context.Background()))

	readyRuntime = testkit.Must(stateStore.GetRuntime(readyRuntime.ID))(t)
	testkit.Requiref(t, readyRuntime.Status == model.RuntimeStatusActive, "expected ready runtime active, got %q", readyRuntime.Status)
	if readyRuntime.LastSeenAt == nil || !readyRuntime.LastSeenAt.After(*beforeSeenAt) {
		t.Fatalf("expected ready runtime last_seen_at to advance, got %v <= %v", readyRuntime.LastSeenAt, beforeSeenAt)
	}
	if readyRuntime.LastHeartbeatAt == nil || !readyRuntime.LastHeartbeatAt.After(*beforeHeartbeatAt) {
		t.Fatalf("expected ready runtime last_heartbeat_at to advance, got %v <= %v", readyRuntime.LastHeartbeatAt, beforeHeartbeatAt)
	}
	notReadyRuntime = testkit.Must(stateStore.GetRuntime(notReadyRuntime.ID))(t)
	testkit.Requiref(t, notReadyRuntime.Status == model.RuntimeStatusOffline, "expected not-ready runtime offline, got %q", notReadyRuntime.Status)
	notReadyMachine := testkit.Must(stateStore.GetMachineByClusterNodeName(notReadyNodeName))(t)
	testkit.Requiref(t, notReadyMachine.Status == model.RuntimeStatusOffline, "expected not-ready machine offline, got %q", notReadyMachine.Status)
	missingRuntime = testkit.Must(stateStore.GetRuntime(missingRuntime.ID))(t)
	testkit.Requiref(t, missingRuntime.Status == model.RuntimeStatusOffline, "expected missing runtime offline, got %q", missingRuntime.Status)
	missingMachine := testkit.Must(stateStore.GetMachineByClusterNodeName(missingRuntime.ClusterNodeName))(t)
	testkit.Requiref(t, missingMachine.Status == model.RuntimeStatusOffline, "expected missing machine offline, got %q", missingMachine.Status)
}
