package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"fugue/internal/api/internal/nodepolicy"
	"fugue/internal/auth"
	"fugue/internal/model"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/testkit"
)

func TestListClusterNodesSeedsBootstrapControlPlaneMachineForPlatformAdmin(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	kubeServer := newBootstrapControlPlaneKubeServer(t)
	defer kubeServer.Close()

	server := NewServer(stateStore, auth.New(stateStore, "bootstrap-secret"), nil, ServerConfig{})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/cluster/nodes", "bootstrap-secret", nil, http.StatusOK)

	var response struct {
		ClusterNodes []model.ClusterNode `json:"cluster_nodes"`
	}
	mustDecodeJSON(t, recorder, &response)
	if len(response.ClusterNodes) != 1 {
		t.Fatalf("expected one cluster node, got %d", len(response.ClusterNodes))
	}

	node := response.ClusterNodes[0]
	testkit.Requiref(t, node.Machine != nil, "expected bootstrap control-plane node to expose machine metadata, got %#v", node)
	testkit.Requiref(t, node.Machine.Scope == model.MachineScopePlatformNode, "expected machine scope %q, got %q", model.MachineScopePlatformNode, node.Machine.Scope)
	testkit.Requiref(t, strings.TrimSpace(node.Machine.NodeKeyID) == "", "expected bootstrap machine to start without node key id, got %q", node.Machine.NodeKeyID)
	testkit.Requiref(t, node.Policy != nil, "expected bootstrap control-plane node policy, got %#v", node)
	testkit.Requiref(t, !node.Policy.AllowBuilds, "expected bootstrap control-plane node builds to default disabled, got %#v", node.Policy)
	testkit.Requiref(t, !node.Policy.AllowSharedPool, "expected bootstrap control-plane node shared-pool to default disabled, got %#v", node.Policy)
	testkit.Requiref(t, node.Policy.DesiredControlPlaneRole == model.MachineControlPlaneRoleMember, "expected desired role %q, got %q", model.MachineControlPlaneRoleMember, node.Policy.DesiredControlPlaneRole)
	testkit.Requiref(t, node.Policy.EffectiveControlPlaneRole == model.MachineControlPlaneRoleMember, "expected effective role %q, got %q", model.MachineControlPlaneRoleMember, node.Policy.EffectiveControlPlaneRole)

	machine, err := stateStore.GetMachineByClusterNodeName("gcp1")
	mustNoErr(t, err)
	testkit.Requiref(t, machine.Scope == model.MachineScopePlatformNode, "expected persisted machine scope %q, got %q", model.MachineScopePlatformNode, machine.Scope)
	testkit.Requiref(t, strings.TrimSpace(machine.NodeKeyID) == "", "expected persisted bootstrap machine to have no node key id, got %q", machine.NodeKeyID)
	testkit.Requiref(t, machine.Policy.DesiredControlPlaneRole == model.MachineControlPlaneRoleMember, "expected stored machine role %q, got %q", model.MachineControlPlaneRoleMember, machine.Policy.DesiredControlPlaneRole)
}

func TestClusterNodePolicyStatusReportsDesiredActualAndDrift(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	kubeServer := newBootstrapControlPlaneKubeServer(t)
	defer kubeServer.Close()

	server := NewServer(stateStore, auth.New(stateStore, "bootstrap-secret"), nil, ServerConfig{})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}

	statusRecorder := mustJSONRequest(t, server, http.MethodGet, "/v1/cluster/node-policies/status", "bootstrap-secret", nil, http.StatusOK)
	var statusResponse struct {
		Summary      model.ClusterNodePolicyStatusSummary `json:"summary"`
		NodePolicies []model.ClusterNodePolicyStatus      `json:"node_policies"`
	}
	mustDecodeJSON(t, statusRecorder, &statusResponse)
	testkit.Requiref(t, !(statusResponse.Summary.Total != 1 || statusResponse.Summary.Drifted != 1 || statusResponse.Summary.Ready != 1 || statusResponse.Summary.DiskPressure != 0), "unexpected policy status summary: %+v", statusResponse.Summary)
	if len(statusResponse.NodePolicies) != 1 {
		t.Fatalf("expected one node policy status, got %+v", statusResponse.NodePolicies)
	}
	nodePolicy := statusResponse.NodePolicies[0]
	testkit.Requiref(t, !(nodePolicy.NodeName != "gcp1" || nodePolicy.Policy == nil), "unexpected node policy status: %+v", nodePolicy)
	testkit.Requiref(t, nodePolicy.Policy.DesiredControlPlaneRole == model.MachineControlPlaneRoleMember, "expected desired control-plane role backfill, got %+v", nodePolicy.Policy)
	testkit.Requiref(t, !(nodePolicy.Reconciled || !strings.Contains(strings.Join(nodePolicy.ReconcileReasons, ";"), "node policy labels drift")), "expected unreconciled label drift, got %+v", nodePolicy)
	testkit.Requiref(t, nodePolicy.Labels["node-role.kubernetes.io/control-plane"] == "", "expected actual labels to include control-plane label, got %+v", nodePolicy.Labels)

	getRecorder := mustJSONRequest(t, server, http.MethodGet, "/v1/cluster/node-policies/gcp1", "bootstrap-secret", nil, http.StatusOK)
	var getResponse struct {
		NodePolicy model.ClusterNodePolicyStatus `json:"node_policy"`
	}
	mustDecodeJSON(t, getRecorder, &getResponse)
	testkit.Requiref(t, getResponse.NodePolicy.NodeName == "gcp1", "unexpected node policy get response: %+v", getResponse.NodePolicy)
}

func TestListClusterNodesSeedsBootstrapControlPlaneMachineBuildPolicyFromLiveLabels(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	kubeServer := newBootstrapControlPlaneKubeServerWithLabels(t, map[string]string{
		runtimepkg.BuildNodeLabelKey:       runtimepkg.BuildNodeLabelValue,
		nodepolicy.LegacyBuildTierLabelKey: "large",
		runtimepkg.SharedPoolLabelKey:      runtimepkg.SharedPoolLabelValue,
	})
	defer kubeServer.Close()

	server := NewServer(stateStore, auth.New(stateStore, "bootstrap-secret"), nil, ServerConfig{})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/cluster/nodes", "bootstrap-secret", nil, http.StatusOK)

	var response struct {
		ClusterNodes []model.ClusterNode `json:"cluster_nodes"`
	}
	mustDecodeJSON(t, recorder, &response)
	if len(response.ClusterNodes) != 1 {
		t.Fatalf("expected one cluster node, got %d", len(response.ClusterNodes))
	}

	node := response.ClusterNodes[0]
	testkit.Requiref(t, node.Policy != nil, "expected bootstrap control-plane node policy, got %#v", node)
	testkit.Requiref(t, node.Policy.AllowBuilds, "expected desired builds to inherit live labels, got %#v", node.Policy)
	testkit.Requiref(t, node.Policy.EffectiveBuilds, "expected effective builds enabled, got %#v", node.Policy)
	testkit.Requiref(t, node.Policy.AllowSharedPool, "expected desired shared-pool to inherit live labels, got %#v", node.Policy)

	machine, err := stateStore.GetMachineByClusterNodeName("gcp1")
	mustNoErr(t, err)
	testkit.Requiref(t, machine.Policy.AllowBuilds, "expected stored machine builds enabled, got %#v", machine.Policy)
	testkit.Requiref(t, machine.Policy.AllowSharedPool, "expected stored machine shared-pool enabled, got %#v", machine.Policy)
	testkit.Requiref(t, machine.Policy.DesiredControlPlaneRole == model.MachineControlPlaneRoleMember, "expected stored machine role %q, got %q", model.MachineControlPlaneRoleMember, machine.Policy.DesiredControlPlaneRole)
}

func TestReconcileLegacyBuildTierLabelsFromSnapshotsRemovesLabelWithoutMachine(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	kubeServer := newBootstrapControlPlaneKubeServerWithLabels(t, map[string]string{
		nodepolicy.LegacyBuildTierLabelKey: "large",
	})
	defer kubeServer.Close()

	server := NewServer(stateStore, auth.New(stateStore, "bootstrap-secret"), nil, ServerConfig{})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}

	refreshed, changed, err := server.reconcileLegacyBuildTierLabelsFromSnapshots([]clusterNodeSnapshot{
		{
			node: model.ClusterNode{
				Name: "gcp1",
			},
			labels: map[string]string{
				nodepolicy.LegacyBuildTierLabelKey: "large",
			},
		},
	})
	mustNoErr(t, err)
	testkit.Require(t, changed, "expected legacy build-tier cleanup to report changes")
	if len(refreshed) != 1 {
		t.Fatalf("expected one refreshed snapshot, got %d", len(refreshed))
	}
	if got := strings.TrimSpace(firstNodeLabel(refreshed[0].labels, nodepolicy.LegacyBuildTierLabelKey)); got != "" {
		t.Fatalf("expected legacy build-tier label removed, got %q", got)
	}
}

func TestStartBackgroundWarmersBackfillsLegacyBootstrapControlPlaneMachinePolicy(t *testing.T) {
	t.Parallel()

	storePath := filepath.Join(t.TempDir(), "postgres-fixture")
	stateStore := newStoreTestDatabase(t, storePath)

	seeded := legacyBootstrapControlPlaneMachine()
	if err := seedBootstrapControlPlaneMachine(t, storePath, func(machine *model.Machine) {
		*machine = seeded
	}); err != nil {
		t.Fatalf("seed legacy bootstrap control-plane machine: %v", err)
	}

	kubeServer := newBootstrapControlPlaneKubeServerWithLabels(t, map[string]string{
		runtimepkg.BuildNodeLabelKey:  runtimepkg.BuildNodeLabelValue,
		runtimepkg.SharedPoolLabelKey: runtimepkg.SharedPoolLabelValue,
	})
	defer kubeServer.Close()

	server := NewServer(stateStore, auth.New(stateStore, "bootstrap-secret"), nil, ServerConfig{})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	warmersDone := server.StartBackgroundWarmers(ctx)
	defer func() { cancel(); <-warmersDone }()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		machine, err := stateStore.GetMachineByClusterNodeName("gcp1")
		snapshots, snapshotErr := server.fetchClusterNodeInventory(context.Background())
		legacyLabelPresent := true
		if snapshotErr == nil && len(snapshots) > 0 {
			legacyLabelPresent = strings.TrimSpace(firstNodeLabel(snapshots[0].labels, nodepolicy.LegacyBuildTierLabelKey)) != ""
		}
		if err == nil &&
			machine.ID == seeded.ID &&
			machine.Policy.AllowBuilds &&
			machine.Policy.AllowSharedPool &&
			machine.Policy.DesiredControlPlaneRole == model.MachineControlPlaneRoleMember &&
			!legacyLabelPresent {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	machine, err := stateStore.GetMachineByClusterNodeName("gcp1")
	mustNoErr(t, err)
	snapshots, snapshotErr := server.fetchClusterNodeInventory(context.Background())
	testkit.Requiref(t, snapshotErr == nil, "load refreshed cluster node inventory: %v", snapshotErr)
	legacyLabel := ""
	if len(snapshots) > 0 {
		legacyLabel = strings.TrimSpace(firstNodeLabel(snapshots[0].labels, nodepolicy.LegacyBuildTierLabelKey))
	}
	t.Fatalf("expected background warmers to backfill legacy machine policy and remove build-tier label, got policy=%#v legacy_label=%q", machine.Policy, legacyLabel)
}

func TestStartBackgroundWarmersPublishesInventoryAfterPolicyReconciliation(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	patchStarted := make(chan struct{})
	allowPatch := make(chan struct{})
	var patchStartedOnce sync.Once
	var allowPatchOnce sync.Once
	releasePatch := func() { allowPatchOnce.Do(func() { close(allowPatch) }) }
	kubeServer := newBootstrapControlPlaneKubeServerWithLabels(t, map[string]string{
		nodepolicy.LegacyBuildTierLabelKey: "large",
	}, func() {
		patchStartedOnce.Do(func() { close(patchStarted) })
		<-allowPatch
	})
	defer kubeServer.Close()
	defer releasePatch()

	server := NewServer(stateStore, auth.New(stateStore, "bootstrap-secret"), nil, ServerConfig{})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	warmersDone := server.StartBackgroundWarmers(ctx)
	defer func() { releasePatch(); cancel(); <-warmersDone }()

	select {
	case <-patchStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("expected background policy reconciliation to reach the node patch")
	}
	if _, ok := server.clusterNodeInventoryCache.Get(); ok {
		t.Fatal("cluster inventory became visible before policy reconciliation completed")
	}

	releasePatch()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if snapshots, ok := server.clusterNodeInventoryCache.Get(); ok &&
			len(snapshots) == 1 &&
			snapshots[0].node.Name == "gcp1" &&
			strings.TrimSpace(firstNodeLabel(snapshots[0].labels, nodepolicy.LegacyBuildTierLabelKey)) == "" {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatal("expected reconciled cluster inventory to become visible")
}

func TestSyncBootstrapControlPlaneMachinesBackfillsAuditlessLegacyControlPlaneRole(t *testing.T) {
	t.Parallel()

	storePath := filepath.Join(t.TempDir(), "postgres-fixture")
	stateStore := newStoreTestDatabase(t, storePath)

	updatedAt := time.Date(2026, time.April, 20, 12, 0, 0, 0, time.UTC)
	if err := seedBootstrapControlPlaneMachine(t, storePath, func(machine *model.Machine) {
		*machine = legacyBootstrapControlPlaneMachine()
		machine.Policy.AllowBuilds = true
		machine.Policy.AllowSharedPool = true
		machine.UpdatedAt = updatedAt
		machine.LastSeenAt = &updatedAt
	}); err != nil {
		t.Fatalf("seed partially backfilled bootstrap control-plane machine: %v", err)
	}

	kubeServer := newBootstrapControlPlaneKubeServerWithLabels(t, map[string]string{
		runtimepkg.BuildNodeLabelKey:  runtimepkg.BuildNodeLabelValue,
		runtimepkg.SharedPoolLabelKey: runtimepkg.SharedPoolLabelValue,
	})
	defer kubeServer.Close()

	server := NewServer(stateStore, auth.New(stateStore, "bootstrap-secret"), nil, ServerConfig{})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}

	snapshots, err := server.fetchClusterNodeInventory(context.Background())
	mustNoErr(t, err)
	mustNoErr(t, server.syncBootstrapControlPlaneMachinesFromSnapshots(snapshots))

	machine, err := stateStore.GetMachineByClusterNodeName("gcp1")
	mustNoErr(t, err)
	testkit.Requiref(t, machine.Policy.DesiredControlPlaneRole == model.MachineControlPlaneRoleMember, "expected control-plane role backfill %q, got %q", model.MachineControlPlaneRoleMember, machine.Policy.DesiredControlPlaneRole)
}

func TestSyncBootstrapControlPlaneMachinesPreservesAuditedControlPlaneRole(t *testing.T) {
	t.Parallel()

	storePath := filepath.Join(t.TempDir(), "postgres-fixture")
	stateStore := newStoreTestDatabase(t, storePath)

	updatedAt := time.Date(2026, time.April, 20, 12, 0, 0, 0, time.UTC)
	if err := seedBootstrapControlPlaneMachine(t, storePath, func(machine *model.Machine) {
		*machine = legacyBootstrapControlPlaneMachine()
		machine.Policy.AllowBuilds = true
		machine.Policy.AllowSharedPool = true
		machine.UpdatedAt = updatedAt
		machine.LastSeenAt = &updatedAt
	}); err != nil {
		t.Fatalf("seed audited bootstrap control-plane machine: %v", err)
	}
	if err := stateStore.AppendAuditEvent(model.AuditEvent{
		ID:         model.NewID("audit"),
		ActorType:  model.ActorTypeSystem,
		ActorID:    "system",
		Action:     "cluster.node.policy",
		TargetType: "cluster_node",
		TargetID:   "gcp1",
		Metadata:   map[string]string{"cluster_node_name": "gcp1"},
		CreatedAt:  updatedAt.Add(time.Minute),
	}); err != nil {
		t.Fatalf("append cluster node policy audit event: %v", err)
	}

	kubeServer := newBootstrapControlPlaneKubeServerWithLabels(t, map[string]string{
		runtimepkg.BuildNodeLabelKey:  runtimepkg.BuildNodeLabelValue,
		runtimepkg.SharedPoolLabelKey: runtimepkg.SharedPoolLabelValue,
	})
	defer kubeServer.Close()

	server := NewServer(stateStore, auth.New(stateStore, "bootstrap-secret"), nil, ServerConfig{})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}

	snapshots, err := server.fetchClusterNodeInventory(context.Background())
	mustNoErr(t, err)
	mustNoErr(t, server.syncBootstrapControlPlaneMachinesFromSnapshots(snapshots))

	machine, err := stateStore.GetMachineByClusterNodeName("gcp1")
	mustNoErr(t, err)
	testkit.Requiref(t, machine.Policy.DesiredControlPlaneRole == model.MachineControlPlaneRoleNone, "expected audited control-plane role to remain %q, got %q", model.MachineControlPlaneRoleNone, machine.Policy.DesiredControlPlaneRole)
}

func TestSetClusterNodePolicySeedsBootstrapControlPlaneMachine(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")

	kubeServer := newBootstrapControlPlaneKubeServer(t)
	defer kubeServer.Close()

	server := NewServer(stateStore, auth.New(stateStore, "bootstrap-secret"), nil, ServerConfig{})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}

	recorder := performJSONRequest(t, server, http.MethodPatch, "/v1/cluster/nodes/gcp1/policy", "bootstrap-secret", map[string]any{
		"allow_app_runtime":          true,
		"allow_builds":               true,
		"allow_shared_pool":          true,
		"allow_edge":                 true,
		"allow_dns":                  true,
		"allow_internal_maintenance": true,
		"desired_control_plane_role": model.MachineControlPlaneRoleCandidate,
	})
	mustStatus(t, recorder, http.StatusOK)

	var response struct {
		ClusterNode    model.ClusterNode `json:"cluster_node"`
		NodeReconciled bool              `json:"node_reconciled"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, response.NodeReconciled, "expected node reconciliation to succeed, got %#v", response)
	if response.ClusterNode.Machine == nil {
		t.Fatalf("expected patched bootstrap control-plane node to expose machine metadata, got %#v", response.ClusterNode)
	}
	if response.ClusterNode.Policy == nil {
		t.Fatalf("expected patched bootstrap control-plane node policy, got %#v", response.ClusterNode)
	}
	testkit.Requiref(t, response.ClusterNode.Policy.AllowBuilds, "expected desired builds enabled after patch, got %#v", response.ClusterNode.Policy)
	testkit.Requiref(t, response.ClusterNode.Policy.AllowAppRuntime, "expected desired app-runtime enabled after patch, got %#v", response.ClusterNode.Policy)
	testkit.Requiref(t, response.ClusterNode.Policy.AllowSharedPool, "expected desired shared-pool enabled after patch, got %#v", response.ClusterNode.Policy)
	testkit.Requiref(t, !(!response.ClusterNode.Policy.AllowEdge || !response.ClusterNode.Policy.AllowDNS || !response.ClusterNode.Policy.AllowInternalMaintenance), "expected desired edge/dns/internal maintenance enabled after patch, got %#v", response.ClusterNode.Policy)
	testkit.Requiref(t, response.ClusterNode.Policy.DedicatedMode == model.MachineDedicatedModeNone, "expected mixed app/build/edge policy to be non-dedicated, got %#v", response.ClusterNode.Policy)
	testkit.Requiref(t, response.ClusterNode.Policy.DesiredControlPlaneRole == model.MachineControlPlaneRoleCandidate, "expected desired role %q, got %q", model.MachineControlPlaneRoleCandidate, response.ClusterNode.Policy.DesiredControlPlaneRole)
	testkit.Requiref(t, response.ClusterNode.Policy.EffectiveBuilds, "expected effective builds enabled after node reconcile, got %#v", response.ClusterNode.Policy)
	testkit.Requiref(t, response.ClusterNode.Policy.EffectiveSharedPool, "expected effective shared-pool enabled after node reconcile, got %#v", response.ClusterNode.Policy)
	testkit.Requiref(t, !(!response.ClusterNode.Policy.EffectiveEdge || !response.ClusterNode.Policy.EffectiveDNS || !response.ClusterNode.Policy.EffectiveInternalMaintenance), "expected effective edge/dns/internal maintenance enabled after node reconcile, got %#v", response.ClusterNode.Policy)
	testkit.Requiref(t, response.ClusterNode.Policy.EffectiveSchedulable, "expected healthy node to be effectively schedulable, got %#v", response.ClusterNode.Policy)

	machine, err := stateStore.GetMachineByClusterNodeName("gcp1")
	mustNoErr(t, err)
	testkit.Requiref(t, machine.Policy.AllowBuilds, "expected stored machine builds enabled, got %#v", machine.Policy)
	testkit.Requiref(t, machine.Policy.AllowAppRuntime, "expected stored machine app-runtime enabled, got %#v", machine.Policy)
	testkit.Requiref(t, machine.Policy.AllowSharedPool, "expected stored machine shared-pool enabled, got %#v", machine.Policy)
	testkit.Requiref(t, !(!machine.Policy.AllowEdge || !machine.Policy.AllowDNS || !machine.Policy.AllowInternalMaintenance), "expected stored machine edge/dns/internal maintenance enabled, got %#v", machine.Policy)
	testkit.Requiref(t, machine.Policy.DesiredControlPlaneRole == model.MachineControlPlaneRoleCandidate, "expected stored machine role %q, got %q", model.MachineControlPlaneRoleCandidate, machine.Policy.DesiredControlPlaneRole)

	statusRecorder := mustJSONRequest(t, server, http.MethodGet, "/v1/cluster/node-policies/gcp1", "bootstrap-secret", nil, http.StatusOK)
	var statusResponse struct {
		NodePolicy model.ClusterNodePolicyStatus `json:"node_policy"`
	}
	mustDecodeJSON(t, statusRecorder, &statusResponse)
	if !statusResponse.NodePolicy.Reconciled || len(statusResponse.NodePolicy.ReconcileReasons) != 0 {
		t.Fatalf("expected patched healthy node policy to be reconciled, got %+v", statusResponse.NodePolicy)
	}
}

func TestSetClusterNodePolicyRemovesStaleRuntimeAppRoleLabel(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Edge Tenant")
	_, nodeSecret, err := stateStore.CreateNodeKey(tenant.ID, "edge")
	mustNoErr(t, err)
	labels := map[string]string{
		runtimepkg.AppRuntimeRoleLabelKey:      runtimepkg.NodeRoleLabelValue,
		runtimepkg.EdgeRoleLabelKey:            runtimepkg.NodeRoleLabelValue,
		runtimepkg.LocationCountryCodeLabelKey: "us",
	}
	if _, _, err := stateStore.BootstrapClusterNode(nodeSecret, "gcp1", "https://node.example", labels, "edge-node", "edge-fingerprint"); err != nil {
		t.Fatalf("bootstrap cluster node: %v", err)
	}

	kubeServer := newBootstrapControlPlaneKubeServerWithLabels(t, labels)
	defer kubeServer.Close()

	server := NewServer(stateStore, auth.New(stateStore, "bootstrap-secret"), nil, ServerConfig{})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}

	recorder := performJSONRequest(t, server, http.MethodPatch, "/v1/cluster/nodes/gcp1/policy", "bootstrap-secret", map[string]any{
		"allow_app_runtime":          false,
		"allow_builds":               false,
		"allow_shared_pool":          false,
		"allow_edge":                 true,
		"allow_dns":                  false,
		"allow_internal_maintenance": false,
	})
	mustStatus(t, recorder, http.StatusOK)

	statusRecorder := mustJSONRequest(t, server, http.MethodGet, "/v1/cluster/node-policies/gcp1", "bootstrap-secret", nil, http.StatusOK)
	var statusResponse struct {
		NodePolicy model.ClusterNodePolicyStatus `json:"node_policy"`
	}
	mustDecodeJSON(t, statusRecorder, &statusResponse)
	testkit.Requiref(t, statusResponse.NodePolicy.Labels[runtimepkg.AppRuntimeRoleLabelKey] == "", "expected stale app-runtime role label removed, got %+v", statusResponse.NodePolicy)
	if !statusResponse.NodePolicy.Reconciled || len(statusResponse.NodePolicy.ReconcileReasons) != 0 {
		t.Fatalf("expected edge-only runtime node policy to be reconciled, got %+v", statusResponse.NodePolicy)
	}
}

func TestSetClusterNodePolicyDisablingEdgeRemovesDynamicSchedulingLabels(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Mixed Role Tenant")
	_, nodeSecret, err := stateStore.CreateNodeKey(tenant.ID, "mixed-role")
	mustNoErr(t, err)
	labels := map[string]string{
		runtimepkg.AppRuntimeRoleLabelKey:      runtimepkg.NodeRoleLabelValue,
		runtimepkg.EdgeRoleLabelKey:            runtimepkg.NodeRoleLabelValue,
		runtimepkg.EdgeGroupIDLabelKey:         "edge-group-country-us",
		runtimepkg.EdgeWorkloadLabelKey:        runtimepkg.EdgeWorkloadDynamicValue,
		runtimepkg.EdgeLocationStatusLabelKey:  runtimepkg.EdgeLocationStatusReady,
		runtimepkg.LocationCountryCodeLabelKey: "us",
		runtimepkg.PublicIPLabelKey:            "203.0.113.10",
	}
	if _, _, err := stateStore.BootstrapClusterNode(nodeSecret, "gcp1", "https://node.example", labels, "mixed-node", "mixed-fingerprint"); err != nil {
		t.Fatalf("bootstrap cluster node: %v", err)
	}

	kubeServer := newBootstrapControlPlaneKubeServerWithLabels(t, labels)
	defer kubeServer.Close()

	server := NewServer(stateStore, auth.New(stateStore, "bootstrap-secret"), nil, ServerConfig{})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}

	recorder := performJSONRequest(t, server, http.MethodPatch, "/v1/cluster/nodes/gcp1/policy", "bootstrap-secret", map[string]any{
		"allow_app_runtime": true,
		"allow_edge":        false,
	})
	mustStatus(t, recorder, http.StatusOK)

	statusRecorder := mustJSONRequest(t, server, http.MethodGet, "/v1/cluster/node-policies/gcp1", "bootstrap-secret", nil, http.StatusOK)
	var statusResponse struct {
		NodePolicy model.ClusterNodePolicyStatus `json:"node_policy"`
	}
	mustDecodeJSON(t, statusRecorder, &statusResponse)

	for _, key := range []string{
		runtimepkg.EdgeRoleLabelKey,
		runtimepkg.EdgeGroupIDLabelKey,
		runtimepkg.EdgeWorkloadLabelKey,
		runtimepkg.EdgeLocationStatusLabelKey,
	} {
		if got := strings.TrimSpace(statusResponse.NodePolicy.Labels[key]); got != "" {
			t.Fatalf("expected edge-only scheduling label %s removed, got %q in %+v", key, got, statusResponse.NodePolicy)
		}
	}
	for key, want := range map[string]string{
		runtimepkg.AppRuntimeRoleLabelKey:      runtimepkg.NodeRoleLabelValue,
		runtimepkg.LocationCountryCodeLabelKey: "us",
		runtimepkg.PublicIPLabelKey:            "203.0.113.10",
	} {
		if got := statusResponse.NodePolicy.Labels[key]; got != want {
			t.Fatalf("expected cross-role label %s=%q preserved, got %q in %+v", key, want, got, statusResponse.NodePolicy)
		}
	}

	dynamicSelector := map[string]string{
		runtimepkg.EdgeRoleLabelKey:        runtimepkg.NodeRoleLabelValue,
		runtimepkg.NodeSchedulableLabelKey: "true",
		runtimepkg.EdgeWorkloadLabelKey:    runtimepkg.EdgeWorkloadDynamicValue,
	}
	dynamicMatches := true
	for key, want := range dynamicSelector {
		if statusResponse.NodePolicy.Labels[key] != want {
			dynamicMatches = false
			break
		}
	}
	if dynamicMatches {
		t.Fatalf("expected disabled edge node not to match dynamic edge DaemonSet selector, labels=%+v", statusResponse.NodePolicy.Labels)
	}
	if statusResponse.NodePolicy.Policy == nil || statusResponse.NodePolicy.Policy.EffectiveEdge {
		t.Fatalf("expected effective edge policy disabled after label reconcile, got %+v", statusResponse.NodePolicy)
	}
	if !statusResponse.NodePolicy.Reconciled || len(statusResponse.NodePolicy.ReconcileReasons) != 0 {
		t.Fatalf("expected disabled edge policy to be reconciled, got %+v", statusResponse.NodePolicy)
	}
}

func TestSharedPoolDriftReconcileHonorsEdgeOnlyMachinePolicy(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Edge Tenant")
	_, nodeSecret, err := stateStore.CreateNodeKey(tenant.ID, "edge")
	mustNoErr(t, err)
	_, runtimeObj, err := stateStore.BootstrapClusterNode(nodeSecret, "gcp1", "https://node.example", map[string]string{
		runtimepkg.AppRuntimeRoleLabelKey: runtimepkg.NodeRoleLabelValue,
		runtimepkg.EdgeRoleLabelKey:       runtimepkg.NodeRoleLabelValue,
	}, "edge-node", "edge-fingerprint")
	mustNoErr(t, err)
	if _, err := stateStore.SetMachinePolicyByClusterNodeName("gcp1", model.MachinePolicy{
		AllowAppRuntime: false,
		AllowBuilds:     false,
		AllowSharedPool: false,
		AllowEdge:       true,
	}); err != nil {
		t.Fatalf("set machine policy: %v", err)
	}

	liveLabels := runtimepkg.JoinNodeLabelMap(runtimeObj)
	liveLabels[runtimepkg.EdgeRoleLabelKey] = runtimepkg.NodeRoleLabelValue
	liveLabels[runtimepkg.LocationCountryCodeLabelKey] = "us"
	kubeServer := newBootstrapControlPlaneKubeServerWithLabels(t, liveLabels)
	defer kubeServer.Close()

	server := NewServer(stateStore, auth.New(stateStore, "bootstrap-secret"), nil, ServerConfig{})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}

	refreshed, _, err := server.reconcileSharedPoolPolicyDriftFromSnapshots([]clusterNodeSnapshot{{
		node: model.ClusterNode{
			Name: "gcp1",
			Conditions: map[string]model.ClusterNodeCondition{
				clusterNodeConditionReady: {Status: "true"},
			},
		},
		labels: liveLabels,
	}})
	mustNoErr(t, err)
	if len(refreshed) != 1 {
		t.Fatalf("expected one refreshed snapshot, got %d", len(refreshed))
	}
	if got := strings.TrimSpace(firstNodeLabel(refreshed[0].labels, runtimepkg.AppRuntimeRoleLabelKey)); got != "" {
		t.Fatalf("expected shared-pool drift reconcile to preserve edge-only app-runtime removal, got %q", got)
	}
}

func TestBuildClusterNodePolicyStatusSurfacesFilesystemPressureBeforeDiskPressure(t *testing.T) {
	t.Parallel()

	imageUsage := 91.2
	nodeUsage := 12.3
	snapshot := clusterNodeSnapshot{
		node: model.ClusterNode{
			Name: "worker-storage-hot",
			Conditions: map[string]model.ClusterNodeCondition{
				clusterNodeConditionReady: {Status: "true"},
				clusterNodeConditionDisk:  {Status: "false"},
			},
			EphemeralStorage: &model.ClusterNodeStorageStats{
				UsagePercent: &nodeUsage,
			},
			ImageFilesystem: &model.ClusterNodeStorageStats{
				UsagePercent: &imageUsage,
			},
		},
	}

	status := buildClusterNodePolicyStatus(snapshot, nil, nil, nil)
	testkit.Requiref(t, !(!status.Ready || status.DiskPressure || !status.NodeSchedulable), "expected node to be Ready without DiskPressure, got %+v", status)
	testkit.Requiref(t, status.FilesystemPressure, "expected filesystem pressure before kubelet DiskPressure, got %+v", status)
	if status.FilesystemUsage == nil || *status.FilesystemUsage != imageUsage {
		t.Fatalf("expected filesystem usage %.1f, got %+v", imageUsage, status.FilesystemUsage)
	}
	testkit.Requiref(t, !(status.FilesystemReason == "" || !strings.Contains(status.FilesystemReason, "image filesystem") || !strings.Contains(status.FilesystemReason, "image-gc high watermark")), "expected filesystem pressure reason, got %q", status.FilesystemReason)
	testkit.Requiref(t, !(status.BlockRollout || status.GateReason != ""), "expected filesystem pressure to stay visible without blocking rollout, got block=%v reason=%q", status.BlockRollout, status.GateReason)

	summary := summarizeClusterNodePolicyStatuses([]model.ClusterNodePolicyStatus{status})
	testkit.Requiref(t, !(summary.FilesystemPressure != 1 || summary.DiskPressure != 0 || summary.Ready != 1), "unexpected filesystem pressure summary: %+v", summary)
}

func TestReconcileSharedPoolPolicyDriftFromSnapshotsRemovesBootstrapControlPlaneLabel(t *testing.T) {
	t.Parallel()

	storePath := filepath.Join(t.TempDir(), "postgres-fixture")
	stateStore := newStoreTestDatabase(t, storePath)
	if err := seedBootstrapControlPlaneMachine(t, storePath, func(machine *model.Machine) {
		*machine = legacyBootstrapControlPlaneMachine()
		machine.Policy.AllowSharedPool = false
	}); err != nil {
		t.Fatalf("seed bootstrap control-plane machine: %v", err)
	}

	kubeServer := newBootstrapControlPlaneKubeServerWithLabels(t, map[string]string{
		runtimepkg.SharedPoolLabelKey: runtimepkg.SharedPoolLabelValue,
	})
	defer kubeServer.Close()

	server := NewServer(stateStore, auth.New(stateStore, "bootstrap-secret"), nil, ServerConfig{})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}

	refreshed, changed, err := server.reconcileSharedPoolPolicyDriftFromSnapshots([]clusterNodeSnapshot{
		{
			node:       model.ClusterNode{Name: "gcp1"},
			sharedPool: true,
		},
	})
	mustNoErr(t, err)
	testkit.Require(t, changed, "expected shared-pool policy drift reconciliation to report changes")
	if len(refreshed) != 1 {
		t.Fatalf("expected one refreshed snapshot, got %d", len(refreshed))
	}
	if got := strings.TrimSpace(firstNodeLabel(refreshed[0].labels, runtimepkg.SharedPoolLabelKey)); got != "" {
		t.Fatalf("expected shared-pool label removed after reconciliation, got %q", got)
	}
}

func TestReconcileSharedPoolPolicyDriftFromSnapshotsAddsBootstrapControlPlaneLabel(t *testing.T) {
	t.Parallel()

	storePath := filepath.Join(t.TempDir(), "postgres-fixture")
	stateStore := newStoreTestDatabase(t, storePath)
	if err := seedBootstrapControlPlaneMachine(t, storePath, func(machine *model.Machine) {
		*machine = legacyBootstrapControlPlaneMachine()
		machine.Policy.AllowSharedPool = true
	}); err != nil {
		t.Fatalf("seed bootstrap control-plane machine: %v", err)
	}

	kubeServer := newBootstrapControlPlaneKubeServer(t)
	defer kubeServer.Close()

	server := NewServer(stateStore, auth.New(stateStore, "bootstrap-secret"), nil, ServerConfig{})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{
			client:      kubeServer.Client(),
			baseURL:     kubeServer.URL,
			bearerToken: "test-token",
		}, nil
	}

	refreshed, changed, err := server.reconcileSharedPoolPolicyDriftFromSnapshots([]clusterNodeSnapshot{
		{
			node:       model.ClusterNode{Name: "gcp1"},
			sharedPool: false,
		},
	})
	mustNoErr(t, err)
	testkit.Require(t, changed, "expected shared-pool policy drift reconciliation to report changes")
	if len(refreshed) != 1 {
		t.Fatalf("expected one refreshed snapshot, got %d", len(refreshed))
	}
	if got := strings.TrimSpace(firstNodeLabel(refreshed[0].labels, runtimepkg.SharedPoolLabelKey)); got != runtimepkg.SharedPoolLabelValue {
		t.Fatalf("expected shared-pool label restored after reconciliation, got %q", got)
	}
}

func newBootstrapControlPlaneKubeServer(t *testing.T) *httptest.Server {
	return newBootstrapControlPlaneKubeServerWithLabels(t, nil)
}

func legacyBootstrapControlPlaneMachine() model.Machine {
	now := time.Date(2026, time.April, 20, 0, 0, 0, 0, time.UTC)
	return model.Machine{
		ID:              model.NewID("machine"),
		Name:            "gcp1",
		Scope:           model.MachineScopePlatformNode,
		ConnectionMode:  model.MachineConnectionModeCluster,
		Status:          model.RuntimeStatusActive,
		Endpoint:        "203.0.113.10",
		Labels:          map[string]string{"node-role.kubernetes.io/control-plane": ""},
		ClusterNodeName: "gcp1",
		Policy: model.MachinePolicy{
			AllowBuilds:             false,
			AllowSharedPool:         false,
			DesiredControlPlaneRole: model.MachineControlPlaneRoleNone,
		},
		CreatedAt:  now,
		UpdatedAt:  now,
		LastSeenAt: &now,
	}
}

func seedBootstrapControlPlaneMachine(t *testing.T, fixture string, mutate func(machine *model.Machine)) error {
	t.Helper()
	machine := legacyBootstrapControlPlaneMachine()
	mutate(&machine)
	labels, err := json.Marshal(machine.Labels)
	if err != nil {
		return err
	}
	policy, err := json.Marshal(machine.Policy)
	if err != nil {
		return err
	}
	_, err = openStoreTestSQL(t, fixture).Exec(`
INSERT INTO fugue_machines (id, name, scope, connection_mode, status, endpoint,
    labels_json, cluster_node_name, policy_json, last_seen_at, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, $9::jsonb, $10, $11, $12)`,
		machine.ID, machine.Name, machine.Scope, machine.ConnectionMode, machine.Status,
		machine.Endpoint, labels, machine.ClusterNodeName, policy, machine.LastSeenAt,
		machine.CreatedAt, machine.UpdatedAt)
	return err
}

func newBootstrapControlPlaneKubeServerWithLabels(
	t *testing.T,
	extraLabels map[string]string,
	beforePatch ...func(),
) *httptest.Server {
	t.Helper()
	testkit.Require(t, len(beforePatch) <= 1, "expected at most one before-patch hook")

	var (
		mu     = sync.Mutex{}
		labels = map[string]string{
			"node-role.kubernetes.io/control-plane": "",
			"topology.kubernetes.io/region":         "us-central1",
			"topology.kubernetes.io/zone":           "us-central1-a",
		}
		taints []map[string]string
	)
	for key, value := range extraLabels {
		labels[key] = value
	}

	return httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Helper()
		w.Header().Set("Content-Type", "application/json")

		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes":
			mu.Lock()
			node := bootstrapControlPlaneKubeNodeJSON(labels, taints)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{node},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes/gcp1":
			mu.Lock()
			node := bootstrapControlPlaneKubeNodeJSON(labels, taints)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(node)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes/gcp1/proxy/stats/summary":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"node": map[string]any{
					"nodeName": "gcp1",
					"cpu": map[string]any{
						"usageNanoCores": 500_000_000,
					},
					"memory": map[string]any{
						"workingSetBytes": 2 * 1024 * 1024 * 1024,
					},
					"fs": map[string]any{
						"capacityBytes": 100 * 1024 * 1024 * 1024,
						"usedBytes":     25 * 1024 * 1024 * 1024,
					},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/pods":
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
		case r.Method == http.MethodPatch && r.URL.Path == "/api/v1/nodes/gcp1":
			if len(beforePatch) == 1 && beforePatch[0] != nil {
				beforePatch[0]()
			}
			var payload struct {
				Metadata struct {
					Labels map[string]*string `json:"labels"`
				} `json:"metadata"`
				Spec struct {
					Taints []map[string]string `json:"taints"`
				} `json:"spec"`
			}
			mustNoErr(t, json.NewDecoder(r.Body).Decode(&payload))
			mu.Lock()
			for key, value := range payload.Metadata.Labels {
				if value == nil {
					delete(labels, key)
					continue
				}
				labels[key] = *value
			}
			if payload.Spec.Taints != nil {
				taints = payload.Spec.Taints
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok"})
		default:
			http.NotFound(w, r)
		}
	}))
}

func bootstrapControlPlaneKubeNodeJSON(labels map[string]string, taints ...[]map[string]string) map[string]any {
	clonedLabels := make(map[string]string, len(labels))
	for key, value := range labels {
		clonedLabels[key] = value
	}
	node := map[string]any{
		"metadata": map[string]any{
			"name":              "gcp1",
			"creationTimestamp": "2026-04-20T00:00:00Z",
			"labels":            clonedLabels,
		},
		"status": map[string]any{
			"addresses": []map[string]string{
				{"type": "InternalIP", "address": "10.0.0.10"},
				{"type": "ExternalIP", "address": "203.0.113.10"},
				{"type": "Hostname", "address": "gcp1-host"},
			},
			"conditions": []map[string]string{
				{
					"type":               "Ready",
					"status":             "True",
					"reason":             "KubeletReady",
					"message":            "kubelet is posting ready status",
					"lastTransitionTime": "2026-04-20T00:01:00Z",
				},
				{
					"type":               "DiskPressure",
					"status":             "False",
					"reason":             "KubeletHasNoDiskPressure",
					"message":            "kubelet has no disk pressure",
					"lastTransitionTime": "2026-04-20T00:01:00Z",
				},
			},
			"capacity": map[string]string{
				"cpu":               "4",
				"memory":            "16Gi",
				"ephemeral-storage": "100Gi",
			},
			"allocatable": map[string]string{
				"cpu":               "3900m",
				"memory":            "15Gi",
				"ephemeral-storage": "90Gi",
			},
			"nodeInfo": map[string]string{
				"kubeletVersion":          "v1.32.2",
				"osImage":                 "Ubuntu 24.04.1 LTS",
				"kernelVersion":           "6.8.0",
				"containerRuntimeVersion": "containerd://2.0.0",
				"machineID":               "machine-id-gcp1",
				"systemUUID":              "uuid-gcp1",
			},
		},
	}
	if len(taints) > 0 && taints[0] != nil {
		node["spec"] = map[string]any{"taints": taints[0]}
	}
	return node
}
