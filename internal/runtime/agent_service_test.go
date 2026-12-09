package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/localwal"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestAgentRestartUsesPersistedIdentityWithoutEnrollment(t *testing.T) {
	t.Parallel()

	const runtimeID = "runtime_fixture"
	const runtimeKey = "enrollment-fixture-key"
	dir := t.TempDir()
	statePath := filepath.Join(dir, "agent-state.json")
	mustNoErr(t, os.WriteFile(statePath, []byte(`{"runtime_id":"runtime_fixture","runtime_key":"enrollment-fixture-key"}`), 0o600))
	cellPath := filepath.Join(dir, "cell-store.json")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var heartbeat, poll bool
	transport := agentRestartTransport(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("Authorization") != "Bearer "+runtimeKey {
			t.Errorf("request %s did not use the persisted identity", r.URL.Path)
		}
		switch r.Method + " " + r.URL.Path {
		case "POST /v1/agent/heartbeat":
			heartbeat = true
		case "GET /v1/agent/operations":
			poll = true
			cancel()
		default:
			t.Errorf("unexpected agent request %s %s", r.Method, r.URL.Path)
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"tasks":[]}`))}, nil
	})
	cfg := config.AgentConfig{
		ServerURL: "http://agent-fixture.invalid", StateFile: statePath, CellStorePath: cellPath,
		WorkDir: filepath.Join(dir, "work"), HeartbeatEvery: time.Hour, PollInterval: time.Hour,
	}
	service := NewAgentService(cfg, log.New(io.Discard, "", 0))
	service.HTTPClient = &http.Client{Transport: transport}
	if err := service.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("restart did not reach the authenticated poll: %v", err)
	}
	testkit.Require(t, !(service.Config.RuntimeID != runtimeID || service.Config.RuntimeKey != runtimeKey || !heartbeat || !poll), "agent did not restore its runtime identity before sending requests")
	if _, err := os.Stat(cellPath); err != nil {
		t.Fatalf("agent did not persist its separate cell store: %v", err)
	}
}

type agentRestartTransport func(*http.Request) (*http.Response, error)

func (f agentRestartTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestAgentPollFailureWritesRuntimeAutonomyWAL(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "control plane unavailable", http.StatusServiceUnavailable)
	}))
	defer server.Close()

	tempDir := t.TempDir()
	walPath := filepath.Join(tempDir, "runtime.wal")
	service := NewAgentService(config.AgentConfig{
		ServerURL:        server.URL,
		RuntimeKey:       "runtime_key",
		RuntimeID:        "runtime_external",
		RuntimeName:      "worker-1",
		WorkDir:          filepath.Join(tempDir, "work"),
		CellStorePath:    filepath.Join(tempDir, "cell-store.json"),
		AutonomyWALPath:  walPath,
		ApplyWithKubectl: false,
	}, log.New(io.Discard, "", 0))

	if err := service.pollAndProcess(context.Background()); err == nil {
		t.Fatal("expected poll failure")
	}
	records, err := localwal.ReadAll(walPath)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(records) != 1 || records[0].Component != "runtime-agent" || records[0].Action != "control_plane_poll_failed"), "unexpected wal records: %+v", records)
}

func TestAgentCompletionOutboxReplaysAfterControlPlaneRecovery(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	desiredSpec := model.AppSpec{
		Image:     "nginx:1.27",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_external",
	}
	task := AgentTask{
		Operation: model.Operation{
			ID:                "op_deploy_1",
			TenantID:          "tenant_1",
			Type:              model.OperationTypeDeploy,
			Status:            model.OperationStatusWaitingAgent,
			ExecutionMode:     model.ExecutionModeAgent,
			AppID:             "app_1",
			TargetRuntimeID:   "runtime_external",
			AssignedRuntimeID: "runtime_external",
			DesiredSpec:       &desiredSpec,
			CreatedAt:         now,
			UpdatedAt:         now,
		},
		App: model.App{
			ID:        "app_1",
			TenantID:  "tenant_1",
			ProjectID: "project_1",
			Name:      "demo",
			Spec:      desiredSpec,
			CreatedAt: now,
			UpdatedAt: now,
		},
	}

	completeCalls := 0
	completed := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/agent/operations":
			w.Header().Set("Content-Type", "application/json")
			tasks := []AgentTask{task}
			if completed {
				tasks = nil
			}
			mustNoErr(t, json.NewEncoder(w).Encode(map[string]any{"tasks": tasks}))
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v1/agent/operations/"):
			completeCalls++
			if completeCalls == 1 {
				http.Error(w, "control plane unavailable", http.StatusServiceUnavailable)
				return
			}
			completed = true
			w.Header().Set("Content-Type", "application/json")
			mustNoErr(t, json.NewEncoder(w).Encode(map[string]any{"operation": task.Operation}))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	tempDir := t.TempDir()
	cellStore, err := OpenCellStore(filepath.Join(tempDir, "cell-store.json"))
	mustNoErr(t, err)
	service := NewAgentService(config.AgentConfig{
		ServerURL:        server.URL,
		RuntimeKey:       "runtime_key",
		RuntimeID:        "runtime_external",
		WorkDir:          filepath.Join(tempDir, "work"),
		CellStorePath:    filepath.Join(tempDir, "cell-store.json"),
		ApplyWithKubectl: false,
	}, log.New(io.Discard, "", 0))
	service.CellStore = cellStore

	mustNoErr(t, service.pollAndProcess(context.Background()))
	testkit.Requiref(t, completeCalls == 1, "expected first completion attempt, got %d", completeCalls)
	pending, err := cellStore.CountPendingCompletions()
	mustNoErr(t, err)
	testkit.Requiref(t, pending == 1, "expected one pending completion, got %d", pending)
	cellStoreData, err := os.ReadFile(filepath.Join(tempDir, "cell-store.json"))
	mustNoErr(t, err)
	if strings.Contains(string(cellStoreData), "nginx:1.27") || strings.Contains(string(cellStoreData), "desired_spec") {
		t.Fatalf("cell store persisted raw desired task payload: %s", string(cellStoreData))
	}

	mustNoErr(t, service.pollAndProcess(context.Background()))
	testkit.Requiref(t, completeCalls == 1, "expected pending completion to avoid duplicate local apply before backoff, got %d calls", completeCalls)

	cellStore.mu.Lock()
	if len(cellStore.state.Outbox) != 1 {
		t.Fatalf("expected one outbox event, got %d", len(cellStore.state.Outbox))
	}
	cellStore.state.Outbox[0].NextAttemptAt = time.Now().UTC().Add(-time.Second)
	cellStore.mu.Unlock()

	mustNoErr(t, service.pollAndProcess(context.Background()))
	testkit.Requiref(t, completeCalls == 2, "expected replayed completion after control plane recovery, got %d calls", completeCalls)
	pending, err = cellStore.CountPendingCompletions()
	mustNoErr(t, err)
	testkit.Requiref(t, pending == 0, "expected completion outbox to drain, got %d", pending)
}

func TestAgentCellSnapshotCachesMeshAndRoutes(t *testing.T) {
	t.Parallel()

	tempDir := t.TempDir()
	cellStore, err := OpenCellStore(filepath.Join(tempDir, "cell-store.json"))
	mustNoErr(t, err)
	service := NewAgentService(config.AgentConfig{
		RuntimeKey:       "runtime_key",
		RuntimeID:        "runtime_external",
		RuntimeName:      "worker-1",
		MachineName:      "worker-1",
		WorkDir:          filepath.Join(tempDir, "work"),
		CellStorePath:    filepath.Join(tempDir, "cell-store.json"),
		ApplyWithKubectl: false,
	}, log.New(io.Discard, "", 0))
	service.CellStore = cellStore
	service.CommandRunner = func(_ context.Context, name string, args ...string) ([]byte, error) {
		command := name + " " + strings.Join(args, " ")
		switch command {
		case "tailscale ip -4":
			return []byte("100.64.0.10\n"), nil
		case "tailscale status --json":
			return []byte(`{
				"Self": {"HostName": "fugue-worker-1", "TailscaleIPs": ["100.64.0.10"]},
				"Peer": {
					"node-key": {"HostName": "fugue-worker-2", "TailscaleIPs": ["100.64.0.11"], "Online": true, "LastSeen": "2026-04-28T00:00:00Z"}
				}
			}`), nil
		default:
			return nil, fmt.Errorf("unexpected command %s", command)
		}
	}

	now := time.Now().UTC()
	desiredSpec := model.AppSpec{
		Image:     "nginx:1.27",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_external",
	}
	task := AgentTask{
		Operation: model.Operation{
			ID:                "op_deploy_route",
			TenantID:          "tenant_1",
			Type:              model.OperationTypeDeploy,
			Status:            model.OperationStatusWaitingAgent,
			ExecutionMode:     model.ExecutionModeAgent,
			AppID:             "app_1",
			TargetRuntimeID:   "runtime_external",
			AssignedRuntimeID: "runtime_external",
			DesiredSpec:       &desiredSpec,
			CreatedAt:         now,
			UpdatedAt:         now,
		},
		App: model.App{
			ID:        "app_1",
			TenantID:  "tenant_1",
			ProjectID: "project_1",
			Name:      "demo",
			Route: &model.AppRoute{
				Hostname:    "demo.apps.example.com",
				ServicePort: 8080,
			},
			Spec:      desiredSpec,
			CreatedAt: now,
			UpdatedAt: now,
		},
	}
	mustNoErr(t, cellStore.RecordDesiredTask(task))

	snapshot, err := service.RefreshCellSnapshot(context.Background())
	mustNoErr(t, err)
	testkit.Requiref(t, !(snapshot.Mesh.Provider != "tailscale" || snapshot.Mesh.IP != "100.64.0.10"), "expected tailscale mesh snapshot, got %+v", snapshot.Mesh)
	if len(snapshot.Peers) != 1 || snapshot.Peers[0].IP != "100.64.0.11" {
		t.Fatalf("expected one mesh peer, got %+v", snapshot.Peers)
	}
	testkit.Requiref(t, snapshot.RouteCount == 1, "expected one cached route, got %d", snapshot.RouteCount)
	routes, err := cellStore.ListRoutes()
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(routes) != 1 || routes[0].Hostname != "demo.apps.example.com"), "expected cached app route, got %+v", routes)
}

func TestCellHTTPHandlerExposesSystemState(t *testing.T) {
	t.Parallel()

	tempDir := t.TempDir()
	cellStore, err := OpenCellStore(filepath.Join(tempDir, "cell-store.json"))
	mustNoErr(t, err)
	service := NewAgentService(config.AgentConfig{
		RuntimeID:        "runtime_external",
		RuntimeName:      "worker-1",
		WorkDir:          filepath.Join(tempDir, "work"),
		CellStorePath:    filepath.Join(tempDir, "cell-store.json"),
		ApplyWithKubectl: false,
	}, log.New(io.Discard, "", 0))
	service.CellStore = cellStore
	service.CommandRunner = func(_ context.Context, name string, args ...string) ([]byte, error) {
		command := name + " " + strings.Join(args, " ")
		if command == "tailscale ip -4" {
			return []byte("100.64.0.10\n"), nil
		}
		if command == "tailscale status --json" {
			return []byte(`{"Self":{"HostName":"worker-1","TailscaleIPs":["100.64.0.10"]},"Peer":{}}`), nil
		}
		return nil, fmt.Errorf("unexpected command %s", command)
	}

	now := time.Now().UTC()
	desiredSpec := model.AppSpec{
		Image:     "nginx:1.27",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_external",
	}
	task := AgentTask{
		Operation: model.Operation{
			ID:                "op_deploy_route",
			TenantID:          "tenant_1",
			Type:              model.OperationTypeDeploy,
			Status:            model.OperationStatusWaitingAgent,
			ExecutionMode:     model.ExecutionModeAgent,
			AppID:             "app_1",
			TargetRuntimeID:   "runtime_external",
			AssignedRuntimeID: "runtime_external",
			DesiredSpec:       &desiredSpec,
			CreatedAt:         now,
			UpdatedAt:         now,
		},
		App: model.App{
			ID:        "app_1",
			TenantID:  "tenant_1",
			ProjectID: "project_1",
			Name:      "demo",
			Route: &model.AppRoute{
				Hostname:    "demo.apps.example.com",
				ServicePort: 8080,
			},
			Spec:      desiredSpec,
			CreatedAt: now,
			UpdatedAt: now,
		},
	}
	mustNoErr(t, cellStore.RecordDesiredTask(task))
	if _, err := service.RefreshCellSnapshot(context.Background()); err != nil {
		t.Fatalf("refresh snapshot: %v", err)
	}

	request := httptest.NewRequest(http.MethodGet, "/cell/bundle", nil)
	request.RemoteAddr = "127.0.0.1:10000"
	recorder := httptest.NewRecorder()
	service.cellHTTPHandler().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d: %s", recorder.Code, recorder.Body.String())
	}
	var payload struct {
		Snapshot CellSnapshot `json:"snapshot"`
		Routes   []CellRoute  `json:"routes"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &payload))
	testkit.Requiref(t, payload.Snapshot.Mesh.IP == "100.64.0.10", "expected mesh ip in snapshot, got %+v", payload.Snapshot.Mesh)
	if len(payload.Routes) != 1 || payload.Routes[0].Hostname != "demo.apps.example.com" {
		t.Fatalf("expected cached route, got %+v", payload.Routes)
	}
	if strings.Contains(recorder.Body.String(), "desired_tasks") {
		t.Fatalf("cell bundle leaked desired task state: %s", recorder.Body.String())
	}
}

func TestRefreshCellPeersStoresPeerSnapshot(t *testing.T) {
	t.Parallel()

	peerServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/cell/snapshot" {
			http.NotFound(w, r)
			return
		}
		if err := json.NewEncoder(w).Encode(CellSnapshot{
			RuntimeID:   "runtime_peer",
			RuntimeName: "worker-2",
			Endpoint:    "100.64.0.11",
			Mesh: CellMesh{
				Provider:        "tailscale",
				IP:              "100.64.0.11",
				Hostname:        "worker-2",
				DiscoverySource: "tailscale",
			},
			ObservedAt: time.Now().UTC(),
		}); err != nil {
			t.Fatalf("encode peer snapshot: %v", err)
		}
	}))
	defer peerServer.Close()

	host, portRaw, err := net.SplitHostPort(strings.TrimPrefix(peerServer.URL, "http://"))
	mustNoErr(t, err)
	port, err := strconv.Atoi(portRaw)
	mustNoErr(t, err)

	tempDir := t.TempDir()
	cellStore, err := OpenCellStore(filepath.Join(tempDir, "cell-store.json"))
	mustNoErr(t, err)
	service := NewAgentService(config.AgentConfig{
		RuntimeID:         "runtime_external",
		WorkDir:           filepath.Join(tempDir, "work"),
		CellStorePath:     filepath.Join(tempDir, "cell-store.json"),
		CellPeerProbe:     true,
		CellPeerProbePort: port,
		ApplyWithKubectl:  false,
	}, log.New(io.Discard, "", 0))
	service.CellStore = cellStore

	err = service.RefreshCellPeers(context.Background(), CellSnapshot{
		Mesh: CellMesh{IP: "100.64.0.10"},
		Peers: []CellPeer{{
			Hostname: "worker-2",
			IP:       host,
			Online:   true,
		}},
	})
	mustNoErr(t, err)
	observations, err := cellStore.ListPeerObservations()
	mustNoErr(t, err)
	testkit.Requiref(t, len(observations) == 1, "expected one peer observation, got %+v", observations)
	if observations[0].Snapshot == nil || observations[0].Snapshot.RuntimeID != "runtime_peer" {
		t.Fatalf("expected stored peer snapshot, got %+v", observations[0])
	}
	count, err := cellStore.CountPeerObservations()
	mustNoErr(t, err)
	testkit.Requiref(t, count == 1, "expected one observed peer, got %d", count)
}
