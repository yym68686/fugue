package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"fugue/internal/api/internal/edgeidentity"
	"fugue/internal/api/internal/nodeinstaller"
	"fugue/internal/auth"
	"fugue/internal/model"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestNodeUpdaterAPILifecycle(t *testing.T) {
	t.Parallel()
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Node Updater API Tenant")
	_, nodeSecret := testkit.Must2(s.CreateNodeKey(tenant.ID, "default"))(t)
	_, apiSecret := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"runtime.attach"})
	_, platformAdminKey := mustCreateAPIKey(t, s, tenant.ID, "platform-admin", []string{"platform.admin"})
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	enrollForm := url.Values{}
	enrollForm.Set("node_key", nodeSecret)
	enrollForm.Set("node_name", "worker-1")
	enrollForm.Set("machine_name", "worker-1")
	enrollForm.Set("machine_fingerprint", "machine-1")
	enrollForm.Set("endpoint", "https://worker-1.example.com")
	enrollForm.Set("labels", "zone=test-a,tier=edge")
	enrollForm.Set("updater_version", "v1")
	enrollForm.Set("join_script_version", "join-v1")
	enrollForm.Set("capabilities", "heartbeat,tasks,upgrade-k3s-agent")
	enrollRecorder := performFormRequest(t, server, http.MethodPost, "/v1/node-updater/enroll", "", enrollForm)
	mustStatus(t, enrollRecorder, http.StatusCreated)
	enrollEnv := parseEnvResponse(enrollRecorder.Body.String())
	updaterID := enrollEnv["FUGUE_NODE_UPDATER_ID"]
	updaterToken := enrollEnv["FUGUE_NODE_UPDATER_TOKEN"]
	testkit.Requiref(t, !(updaterID == "" || !strings.HasPrefix(updaterToken, "fugue_nu")), "expected updater id and token in env response, got %q", enrollRecorder.Body.String())
	heartbeatForm := url.Values{}
	heartbeatForm.Set("updater_version", "v2")
	heartbeatForm.Set("join_script_version", "join-v2")
	heartbeatForm.Set("capabilities", "heartbeat,tasks,upgrade-k3s-agent")
	heartbeatForm.Set("k3s_version", "k3s version v1.32.0+k3s1")
	heartbeatForm.Set("os", "linux")
	heartbeatForm.Set("arch", "amd64")
	heartbeatRecorder := performFormRequest(t, server, http.MethodPost, "/v1/node-updater/heartbeat", updaterToken, heartbeatForm)
	mustStatus(t, heartbeatRecorder, http.StatusOK)
	deepHealthRecorder := performJSONRequest(t, server, http.MethodPost, "/v1/node-updater/heartbeat", updaterToken, map[string]any{"updater_version": "v2", "capabilities": []string{"heartbeat", "tasks", "diagnose-node", "upgrade-k3s-agent"}, "deep_health": map[string]any{"reported_at": time.Now().UTC(), "checks": []map[string]any{{"name": model.NodeDeepHealthCheckPodDNSToKubeDNSService, "category": "dns", "status": model.NodeDeepHealthStatusFail, "hard_fail": true, "observed": "timeout to 10.43.0.10:53", "expected": "DNS response"}}}})
	mustStatus(t, deepHealthRecorder, http.StatusOK)
	var heartbeatResponse struct {
		DeepHealth model.NodeDeepHealthResult `json:"deep_health"`
	}
	mustDecodeJSON(t, deepHealthRecorder, &heartbeatResponse)
	testkit.Requiref(t, !(heartbeatResponse.DeepHealth.QuarantineState != model.NodeQuarantineStateDegraded || heartbeatResponse.DeepHealth.QuarantineReason != "warning_or_soft_fail" || !heartbeatResponse.DeepHealth.ObservedOnly), "expected observe-only DNS failure to degrade without quarantine, got %+v", heartbeatResponse.DeepHealth)
	healthRecorder := mustJSONRequest(t, server, http.MethodGet, "/v1/admin/node-health/"+updaterID, platformAdminKey, nil, http.StatusOK)
	var healthResponse model.NodeDeepHealthResponse
	mustDecodeJSON(t, healthRecorder, &healthResponse)
	testkit.Requiref(t, !(healthResponse.Result.QuarantineState != model.NodeQuarantineStateDegraded || healthResponse.Result.QuarantineReason != "warning_or_soft_fail"), "unexpected stored deep health response: %+v", healthResponse.Result)
	desiredRecorder := performFormRequest(t, server, http.MethodGet, "/v1/node-updater/desired-state", updaterToken, nil)
	mustStatus(t, desiredRecorder, http.StatusOK)
	var desired struct {
		DesiredState model.NodeUpdaterDesiredState `json:"desired_state"`
	}
	mustDecodeJSON(t, desiredRecorder, &desired)
	testkit.Requiref(t, !(desired.DesiredState.NodeUpdater.ID != updaterID || desired.DesiredState.DiscoveryBundle.Generation == ""), "unexpected desired state: %+v", desired.DesiredState)
	forbiddenRecorder := performFormRequest(t, server, http.MethodGet, "/v1/node-updaters", updaterToken, nil)
	mustStatus(t, forbiddenRecorder, http.StatusForbidden)
	forbiddenRecorder = performFormRequest(t, server, http.MethodGet, "/v1/node-updater/tasks", apiSecret, nil)
	mustStatus(t, forbiddenRecorder, http.StatusForbidden)
	createRecorder := performJSONRequest(t, server, http.MethodPost, "/v1/node-update-tasks", apiSecret, map[string]any{"node_updater_id": updaterID, "type": model.NodeUpdateTaskTypeUpgradeK3SAgent, "payload": map[string]string{"k3s_channel": "stable", "target_k3s_version": "v1.32.0+k3s1"}})
	mustStatus(t, createRecorder, http.StatusCreated)
	var created struct {
		Task model.NodeUpdateTask `json:"task"`
	}
	mustDecodeJSON(t, createRecorder, &created)
	testkit.Requiref(t, !(created.Task.ID == "" || created.Task.NodeUpdaterID != updaterID), "unexpected created task: %+v", created.Task)
	pollRecorder := performFormRequest(t, server, http.MethodGet, "/v1/node-updater/tasks?format=env&limit=1", updaterToken, nil)
	mustStatus(t, pollRecorder, http.StatusOK)
	taskEnv := parseEnvResponse(pollRecorder.Body.String())
	testkit.Requiref(t, !(taskEnv["FUGUE_NODE_UPDATE_TASK_ID"] != created.Task.ID || taskEnv["FUGUE_NODE_UPDATE_TASK_TYPE"] != model.NodeUpdateTaskTypeUpgradeK3SAgent), "unexpected task env: %q", pollRecorder.Body.String())
	testkit.Requiref(t, taskEnv["FUGUE_NODE_UPDATE_TASK_TARGET_K3S_VERSION"] == "v1.32.0+k3s1", "expected target version payload in task env, got %q", pollRecorder.Body.String())
	claimRecorder := performFormRequest(t, server, http.MethodPost, "/v1/node-updater/tasks/"+created.Task.ID+"/claim", updaterToken, nil)
	mustStatus(t, claimRecorder, http.StatusOK)
	logForm := url.Values{}
	logForm.Set("message", "k3s upgrade started")
	logRecorder := performFormRequest(t, server, http.MethodPost, "/v1/node-updater/tasks/"+created.Task.ID+"/log", updaterToken, logForm)
	mustStatus(t, logRecorder, http.StatusOK)
	completeForm := url.Values{}
	completeForm.Set("status", model.NodeUpdateTaskStatusCompleted)
	completeForm.Set("message", "k3s upgraded")
	completeRecorder := performFormRequest(t, server, http.MethodPost, "/v1/node-updater/tasks/"+created.Task.ID+"/complete", updaterToken, completeForm)
	mustStatus(t, completeRecorder, http.StatusOK)
	listRecorder := mustJSONRequest(t, server, http.MethodGet, "/v1/node-update-tasks?status=completed", apiSecret, nil, http.StatusOK)
	var listed struct {
		Tasks []model.NodeUpdateTask `json:"tasks"`
	}
	mustDecodeJSON(t, listRecorder, &listed)
	testkit.Requiref(t, !(len(listed.Tasks) != 1 || listed.Tasks[0].ID != created.Task.ID || len(listed.Tasks[0].Logs) != 1), "expected completed task with log, got %+v", listed.Tasks)
}

func TestNodeUpdaterTaskCreateConflictDoesNotQueueDependency(t *testing.T) {
	t.Parallel()
	const fixture = "task-admission"
	s := newStoreTestDatabase(t, fixture)
	// Dependency checks are enforced only after history admission cutover.
	// Exercise the real PostgreSQL contract in that phase.
	db := openStoreTestSQL(t, fixture)
	testkit.NoErr(t, testkit.Err(db.ExecContext(t.Context(), `UPDATE fugue_platform_input_history_admission
 SET phase='enforced', plan_sha256=repeat('a',64), enforced_at=now() WHERE singleton`)))
	tenant := mustCreateTenant(t, s, "Neutral Task Admission")
	_, nodeSecret, err := s.CreateNodeKey(tenant.ID, "neutral")
	mustNoErr(t, err)
	updater, _, err := s.EnrollNodeUpdater(nodeSecret, "worker-neutral", "https://worker.invalid", nil, "worker-neutral", "neutral-fingerprint", "v1", "v1", []string{model.NodeUpdateTaskTypeDiagnoseNode})
	mustNoErr(t, err)
	_, apiSecret := mustCreateAPIKey(t, s, tenant.ID, "neutral-task-key", []string{"runtime.attach"})
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	response := performJSONRequest(t, server, http.MethodPost, "/v1/node-update-tasks", apiSecret, map[string]any{"node_updater_id": updater.ID, "type": model.NodeUpdateTaskTypeDiagnoseNode, "payload": map[string]string{"arguments_json": `{"artifact_id":"unavailable-artifact"}`}})
	mustStatus(t, response, http.StatusConflict)
	var failure struct {
		Error string `json:"error"`
	}
	mustDecodeJSON(t, response, &failure)
	testkit.Require(t, failure.Error != "", "409 did not use the contract error envelope")
	tasks, err := s.ListNodeUpdateTasksWithOptions(tenant.ID, false, updater.ID, "", store.NodeUpdateTaskListOptions{})
	testkit.Require(t, !(err != nil || len(tasks) != 0), "rejected HTTP create queued a task", tasks, err)
	response = performJSONRequest(t, server, http.MethodPost, "/v1/node-update-tasks", apiSecret, map[string]any{"node_updater_id": updater.ID, "type": model.NodeUpdateTaskTypeDiagnoseNode, "payload": map[string]string{"targets_json": `[]`}})
	mustStatus(t, response, http.StatusCreated)
}

func TestNodeUpdaterEdgeCredentialRequiresExplicitGroupIdentity(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	req := httptest.NewRequest(http.MethodGet, "https://api.fugue.pro/v1/node-updater/desired-state", nil)
	credential, warnings := testkit.Must2(server.nodeUpdaterEdgeCredential(req, model.NodeUpdater{ClusterNodeName: "dmit", Labels: map[string]string{"fugue.io/public-ip": "191.222.213.223", "fugue.io/role.edge": "true", runtimepkg.LocationCountryCodeLabelKey: "us", runtimepkg.EdgeGroupIDLabelKey: "edge-group-public-a"}}, &model.ClusterNodePolicyStatus{NodeName: "dmit", Policy: &model.ClusterNodePolicy{AllowEdge: true, AllowDNS: false, DedicatedMode: "edge"}, Labels: map[string]string{"fugue.io/public-ip": "191.222.213.223", "fugue.io/role.edge": "true", runtimepkg.LocationCountryCodeLabelKey: "us", runtimepkg.EdgeGroupIDLabelKey: "edge-group-public-a"}}))(t)
	testkit.Requiref(t, credential != nil, "expected edge credential, warnings=%v", warnings)
	testkit.Requiref(t, !(credential.Token == "" || credential.TokenPrefix == ""), "expected first credential response to include token, got %+v", credential)
	testkit.Requiref(t, !(credential.EdgeGroupID != "edge-group-public-a" || credential.Country != "us" || credential.WorkloadMode != "dynamic"), "unexpected explicit credential: %+v warnings=%v", credential, warnings)
	reportedCredential, _ := testkit.Must2(server.nodeUpdaterEdgeCredential(req, model.NodeUpdater{ClusterNodeName: "dmit", EdgeEnvGeneration: "v2:" + credential.TokenPrefix + ":already-installed", Labels: map[string]string{"fugue.io/public-ip": "191.222.213.223", "fugue.io/role.edge": "true", runtimepkg.LocationCountryCodeLabelKey: "us", runtimepkg.EdgeGroupIDLabelKey: "edge-group-public-a"}}, &model.ClusterNodePolicyStatus{NodeName: "dmit", Policy: &model.ClusterNodePolicy{AllowEdge: true, AllowDNS: false, DedicatedMode: "edge"}, Labels: map[string]string{"fugue.io/public-ip": "191.222.213.223", "fugue.io/role.edge": "true", runtimepkg.LocationCountryCodeLabelKey: "us", runtimepkg.EdgeGroupIDLabelKey: "edge-group-public-a"}}))(t)
	testkit.Requiref(t, !(reportedCredential == nil || reportedCredential.Token != "" || reportedCredential.TokenPrefix != credential.TokenPrefix), "expected installed token prefix to avoid reissue, got %+v", reportedCredential)
	reissuedCredential, _ := testkit.Must2(server.nodeUpdaterEdgeCredential(req, model.NodeUpdater{ClusterNodeName: "dmit", EdgeEnvGeneration: "v2:missing:empty-file", Labels: map[string]string{"fugue.io/public-ip": "191.222.213.223", "fugue.io/role.edge": "true", runtimepkg.LocationCountryCodeLabelKey: "us", runtimepkg.EdgeGroupIDLabelKey: "edge-group-public-a"}}, &model.ClusterNodePolicyStatus{NodeName: "dmit", Policy: &model.ClusterNodePolicy{AllowEdge: true, AllowDNS: false, DedicatedMode: "edge"}, Labels: map[string]string{"fugue.io/public-ip": "191.222.213.223", "fugue.io/role.edge": "true", runtimepkg.LocationCountryCodeLabelKey: "us", runtimepkg.EdgeGroupIDLabelKey: "edge-group-public-a"}}))(t)
	testkit.Requiref(t, !(reissuedCredential == nil || reissuedCredential.Token == "" || reissuedCredential.TokenPrefix == credential.TokenPrefix), "expected missing token prefix to reissue credential, got %+v", reissuedCredential)
	policy := edgeidentity.PolicyWithCredentialLabels(&model.ClusterNodePolicyStatus{NodeName: "dmit", Policy: &model.ClusterNodePolicy{AllowEdge: true, AllowDNS: false, DedicatedMode: "edge"}, Labels: map[string]string{"fugue.io/public-ip": "191.222.213.223", "fugue.io/role.edge": "true"}}, credential)
	testkit.Requiref(t, policy != nil, "expected policy labels to be augmented")
	for key, want := range map[string]string{"fugue.io/location-country-code": "us", "fugue.io/edge-group-id": "edge-group-public-a", "fugue.io/edge-workload": "dynamic", "fugue.io/edge-location-status": "ready"} {
		testkit.Equal(t, policy.Labels[key], want)
	}
	node, _ := testkit.Must2(s.GetEdgeNode("dmit"))(t)
	testkit.Requiref(t, !(node.EdgeGroupID != "edge-group-public-a" || node.Country != "us" || node.WorkloadMode != "dynamic"), "unexpected stored edge node: %+v", node)
}

func TestNodeUpdaterEdgeCredentialDefaultsLegacyDNSNodeToStatic(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	existingNode, _ := testkit.Must2(s.CreateEdgeNodeToken(model.EdgeNode{ID: "vps-591f4447", EdgeGroupID: "edge-group-country-us", WorkloadMode: "static", CanaryState: model.EdgeCanaryStateJoined, CanaryWeight: 1, Country: "us", PublicIPv4: "15.204.94.71", Status: model.EdgeHealthUnknown}))(t)
	req := httptest.NewRequest(http.MethodGet, "https://api.fugue.pro/v1/node-updater/desired-state", nil)
	legacyLabels := map[string]string{"fugue.io/location-country-code": "us", "fugue.io/public-ip": "15.204.94.71", "fugue.io/role.dns": "true", "fugue.io/role.edge": "true"}
	credential, warnings := testkit.Must2(server.nodeUpdaterEdgeCredential(req, model.NodeUpdater{ClusterNodeName: "vps-591f4447", Labels: legacyLabels}, &model.ClusterNodePolicyStatus{NodeName: "vps-591f4447", Policy: &model.ClusterNodePolicy{AllowAppRuntime: true, AllowEdge: true, AllowDNS: true, DedicatedMode: "none"}, Labels: legacyLabels}))(t)
	testkit.Requiref(t, credential != nil, "expected edge credential, warnings=%v", warnings)
	testkit.Requiref(t, credential.WorkloadMode == "static", "expected legacy edge/DNS node to default static, got %+v", credential)
	testkit.Requiref(t, credential.Token == "", "expected node-updater not to rotate static edge token, got %+v", credential)
	testkit.Requiref(t, credential.TokenPrefix == existingNode.TokenPrefix, "expected static edge token prefix to stay %q, got %+v", existingNode.TokenPrefix, credential)
	testkit.Requiref(t, !(credential.EdgeGroupID != "edge-group-country-us" || credential.Country != "us"), "unexpected legacy credential location: %+v", credential)
	policy := edgeidentity.PolicyWithCredentialLabels(&model.ClusterNodePolicyStatus{NodeName: "vps-591f4447", Policy: &model.ClusterNodePolicy{AllowAppRuntime: true, AllowEdge: true, AllowDNS: true, DedicatedMode: "none"}, Labels: legacyLabels}, credential)
	testkit.Requiref(t, !(policy == nil || policy.Labels["fugue.io/edge-workload"] != "static"), "expected legacy node policy to be augmented as static, got %+v", policy)
	node, _ := testkit.Must2(s.GetEdgeNode("vps-591f4447"))(t)
	testkit.Requiref(t, node.WorkloadMode == "static", "expected stored legacy edge node to be static, got %+v", node)
	testkit.Requiref(t, node.TokenPrefix == existingNode.TokenPrefix, "expected stored legacy edge token to be preserved, got %+v", node)
	metrics := httptest.NewRecorder()
	mustNoErr(t, server.refreshMetrics(context.Background()))
	server.MetricsHandler().ServeHTTP(metrics, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	testkit.Requiref(t, strings.Contains(metrics.Body.String(), `fugue_node_updater_edge_identity_lookup_total{outcome="matched"} 1.000000`), "expected exact edge identity lookup metric, got:\n%s", metrics.Body.String())
}

func TestNodeUpdaterEdgeCredentialFailsClosedWhenIdentityIsMissing(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	testkit.NoErr(t, testkit.Err2(s.CreateEdgeNodeToken(model.EdgeNode{ID: "legacy-edge", EdgeGroupID: "edge-group-country-us", PublicIPv4: "15.204.94.71", WorkloadMode: "static"})), "seed edge node")
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	req := httptest.NewRequest(http.MethodGet, "https://api.fugue.pro/v1/node-updater/desired-state", nil)
	// Location is known here: only the edge identity should be missing.
	labels := map[string]string{"fugue.io/location-country-code": "us", "fugue.io/public-ip": "15.204.94.71", "fugue.io/role.edge": "true"}
	credential, warnings := testkit.Must2(server.nodeUpdaterEdgeCredential(req, model.NodeUpdater{ClusterNodeName: "missing-edge", Labels: labels}, &model.ClusterNodePolicyStatus{Policy: &model.ClusterNodePolicy{AllowEdge: true}, Labels: labels}))(t)
	testkit.Requiref(t, !(credential != nil || !strings.Contains(strings.Join(warnings, "\n"), "identity not found")), "expected missing edge identity to fail closed, credential=%+v warnings=%v", credential, warnings)
	metrics := httptest.NewRecorder()
	mustNoErr(t, server.refreshMetrics(context.Background()))
	server.MetricsHandler().ServeHTTP(metrics, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := metrics.Body.String()
	testkit.Requiref(t, strings.Contains(body, `fugue_node_updater_edge_identity_lookup_total{outcome="missing"} 1.000000`), "expected missing identity metric, got:\n%s", body)
}

func TestNodeUpdaterClaimRefusesProtectedImageCacheDeleteTask(t *testing.T) {
	t.Parallel()
	stateStore, _, updaterToken, server := newImageCacheAdminAPITest(t, "Node Updater Image Cache Claim Tenant")
	updaters := testkit.Must(stateStore.ListNodeUpdaters("", true))(t)
	testkit.Requiref(t, len(updaters) == 1, "expected one updater, got %+v", updaters)
	updater := updaters[0]
	digest := "sha256:570d3b2870631111111111111111111111111111111111111111111111111111"
	reportImageCacheTestManifest(t, server, updaterToken, digest)
	testkit.NoErr(t, testkit.Err(stateStore.UpsertImage(model.Image{TenantID: updater.TenantID, AppID: "app_1", ImageRef: "registry.fugue.internal:5000/fugue-apps/demo@" + digest, CanonicalDigest: digest, LifecycleState: model.ImageLifecycleAvailable})), "upsert image")
	rawTargets := testkit.Must(json.Marshal([]map[string]string{{"repo": "fugue-apps/demo", "target": "old", "digest": digest}}))(t)
	task := testkit.Must(stateStore.CreateNodeUpdateTask(model.Principal{ActorType: model.ActorTypeSystem, ActorID: "test", TenantID: updater.TenantID, Scopes: map[string]struct{}{"platform.admin": {}}}, updater.ID, updater.ClusterNodeName, updater.RuntimeID, model.NodeUpdateTaskTypePruneImageCache, map[string]string{"dry_run": "false", "allow_delete": "true", "prune_reason": "image-cache-orphan", "targets_json": string(rawTargets), "min_manifest_age": "24h"}))(t)
	claim := performFormRequest(t, server, http.MethodPost, "/v1/node-updater/tasks/"+task.ID+"/claim", updaterToken, nil)
	mustStatus(t, claim, http.StatusConflict)
	testkit.Requiref(t, strings.Contains(claim.Body.String(), "not present in the latest prune plan"), "expected latest plan refusal, got %s", claim.Body.String())
	failed := testkit.Must(stateStore.ListNodeUpdateTasks("", true, "", model.NodeUpdateTaskStatusCanceled))(t)
	testkit.Requiref(t, !(len(failed) != 1 || failed[0].ID != task.ID || !strings.Contains(failed[0].ResultMessage, "latest prune plan")), "expected task to be deferred by claim guard, got %+v", failed)
}

func TestImageCacheAutomaticDeleteRejectsMissingControlPlaneMetadata(t *testing.T) {
	t.Parallel()
	if reason := imageCacheAutomaticDeleteUnsafeCandidateReason("missing_control_plane_image"); reason == "" {
		t.Fatal("missing control-plane metadata must not authorize destructive image-cache pruning")
	}
	if reason := imageCacheAutomaticDeleteUnsafeCandidateReason("lost_image"); reason == "" {
		t.Fatal("a lost image must preserve any rediscovered physical manifest for recovery")
	}
}

func TestNodeUpdaterLocalPVDecommissionCompletionWritesAudit(t *testing.T) {
	t.Parallel()
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Node Updater LocalPV Audit Tenant")
	_, nodeSecret := testkit.Must2(s.CreateNodeKey(tenant.ID, "default"))(t)
	updater, updaterToken := testkit.Must2(s.EnrollNodeUpdater(nodeSecret, "worker-1", "https://worker-1.example.com", nil, "machine-1", "fingerprint-worker-1", "v10", "join-v10", []string{"heartbeat", "tasks", model.NodeUpdateTaskTypeDecommissionLocalPV}))(t)
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	task := testkit.Must(s.CreateNodeUpdateTask(model.Principal{ActorType: model.ActorTypeSystem, ActorID: "test", TenantID: tenant.ID, Scopes: map[string]struct{}{"platform.admin": {}}}, updater.ID, updater.ClusterNodeName, updater.RuntimeID, model.NodeUpdateTaskTypeDecommissionLocalPV, map[string]string{"dry_run": "false", "allow_delete": "true", "allow_localpv_decommission": "true", "expected_image_size_bytes": "1024", "expected_lv_count": "0", "expected_bound_pv_count": "0"}))(t)
	testkit.NoErr(t, testkit.Err(s.ClaimNodeUpdateTask(task.ID, updater.ID)), "claim task")
	completeForm := url.Values{}
	completeForm.Set("status", model.NodeUpdateTaskStatusCompleted)
	completeForm.Set("message", `LocalPV decommission completed {"expected_freed_bytes":1024}`)
	completeRecorder := performFormRequest(t, server, http.MethodPost, "/v1/node-updater/tasks/"+task.ID+"/complete", updaterToken, completeForm)
	mustStatus(t, completeRecorder, http.StatusOK)
	events := testkit.Must(s.ListAuditEvents("", true, 10))(t)
	for _, event := range events {
		if event.Action != "localpv_decommission_completed" {
			continue
		}
		testkit.Requiref(t, !(event.TargetID != task.ID || event.Metadata["allow_delete"] != "true" || event.Metadata["expected_lv_count"] != "0"), "unexpected audit event: %+v", event)
		return
	}
	t.Fatalf("expected localpv decommission audit event, got %+v", events)
}

func TestNodeRepairTaskGuardsUnsafeExecutionAndWritesAudit(t *testing.T) {
	t.Parallel()
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Node Repair Guard Tenant")
	_, nodeSecret := testkit.Must2(s.CreateNodeKey(tenant.ID, "default"))(t)
	updater, updaterToken := testkit.Must2(s.EnrollNodeUpdater(nodeSecret, "repair-node-1", "https://repair-node-1.example.com", nil, "machine-repair-1", "fingerprint-repair-1", "v20", "join-v20", []string{"heartbeat", "tasks", model.NodeUpdateTaskTypeRepairManagedIPTables, model.NodeUpdateTaskTypeRestartStatelessNodeService, model.NodeUpdateTaskTypeReconcileHostZRAM}))(t)
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	requester := model.Principal{ActorType: model.ActorTypeSystem, ActorID: "repair-guardian", TenantID: tenant.ID, Scopes: map[string]struct{}{"platform.admin": {}}}
	unsafeRepair := testkit.Must(s.CreateNodeUpdateTask(requester, updater.ID, updater.ClusterNodeName, updater.RuntimeID, model.NodeUpdateTaskTypeRepairManagedIPTables, map[string]string{"dry_run": "false", "allow_delete": "false"}))(t)
	claimUnsafe := performFormRequest(t, server, http.MethodPost, "/v1/node-updater/tasks/"+unsafeRepair.ID+"/claim", updaterToken, nil)
	testkit.Requiref(t, !(claimUnsafe.Code != http.StatusConflict || !strings.Contains(claimUnsafe.Body.String(), "allow_delete=true")), "expected unsafe repair refusal, code=%d body=%s", claimUnsafe.Code, claimUnsafe.Body.String())
	unsafeRestart := testkit.Must(s.CreateNodeUpdateTask(requester, updater.ID, updater.ClusterNodeName, updater.RuntimeID, model.NodeUpdateTaskTypeRestartStatelessNodeService, map[string]string{"service": "postgresql.service"}))(t)
	claimRestart := performFormRequest(t, server, http.MethodPost, "/v1/node-updater/tasks/"+unsafeRestart.ID+"/claim", updaterToken, nil)
	testkit.Requiref(t, !(claimRestart.Code != http.StatusConflict || !strings.Contains(claimRestart.Body.String(), "allowlist")), "expected unsafe restart refusal, code=%d body=%s", claimRestart.Code, claimRestart.Body.String())
	unsafeZRAM := testkit.Must(s.CreateNodeUpdateTask(requester, updater.ID, updater.ClusterNodeName, updater.RuntimeID, model.NodeUpdateTaskTypeReconcileHostZRAM, map[string]string{"allow_restart": "false"}))(t)
	claimZRAM := performFormRequest(t, server, http.MethodPost, "/v1/node-updater/tasks/"+unsafeZRAM.ID+"/claim", updaterToken, nil)
	testkit.Requiref(t, !(claimZRAM.Code != http.StatusConflict || !strings.Contains(claimZRAM.Body.String(), "allow_restart=true")), "expected unsafe host zram refusal, code=%d body=%s", claimZRAM.Code, claimZRAM.Body.String())
	safePayload := map[string]string{"dry_run": "true", "repair_id": "repair-dns-dnat", "repair_action": "stale-managed-dnat-dry-run", "safety_class": model.NodeRepairSafetyDryRun}
	safeRepair := testkit.Must(s.CreateNodeUpdateTask(requester, updater.ID, updater.ClusterNodeName, updater.RuntimeID, model.NodeUpdateTaskTypeRepairManagedIPTables, safePayload))(t)
	duplicate := testkit.Must(s.CreateNodeUpdateTask(requester, updater.ID, updater.ClusterNodeName, updater.RuntimeID, model.NodeUpdateTaskTypeRepairManagedIPTables, safePayload))(t)
	testkit.Requiref(t, duplicate.ID == safeRepair.ID, "expected duplicate pending repair task to reuse lock/lease task id, first=%s duplicate=%s", safeRepair.ID, duplicate.ID)
	claimSafe := performFormRequest(t, server, http.MethodPost, "/v1/node-updater/tasks/"+safeRepair.ID+"/claim", updaterToken, nil)
	mustStatus(t, claimSafe, http.StatusOK)
	completeForm := url.Values{}
	completeForm.Set("status", model.NodeUpdateTaskStatusCompleted)
	completeForm.Set("message", "dry-run managed iptables repair completed")
	completeRecorder := performFormRequest(t, server, http.MethodPost, "/v1/node-updater/tasks/"+safeRepair.ID+"/complete", updaterToken, completeForm)
	mustStatus(t, completeRecorder, http.StatusOK)
	events := testkit.Must(s.ListAuditEvents("", true, 20))(t)
	for _, event := range events {
		if event.Action != "node_repair_dry_run_completed" {
			continue
		}
		testkit.Requiref(t, !(event.TargetID != safeRepair.ID || event.Metadata["repair_id"] != "repair-dns-dnat" || event.Metadata["dry_run"] != "true"), "unexpected repair audit event: %+v", event)
		return
	}
	t.Fatalf("expected node repair dry-run audit event, got %+v", events)
}

func TestNodeUpdaterTaskPollExpiresStaleRunningTasks(t *testing.T) {
	t.Parallel()
	storePath := filepath.Join(t.TempDir(), "postgres-fixture")
	s := newStoreTestDatabase(t, storePath)
	tenant := mustCreateTenant(t, s, "Node Updater Stale API Tenant")
	_, nodeSecret := testkit.Must2(s.CreateNodeKey(tenant.ID, "default"))(t)
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	enrollForm := url.Values{}
	enrollForm.Set("node_key", nodeSecret)
	enrollForm.Set("node_name", "worker-stale")
	enrollForm.Set("machine_name", "worker-stale")
	enrollForm.Set("machine_fingerprint", "machine-stale")
	enrollForm.Set("endpoint", "https://worker-stale.example.com")
	enrollForm.Set("updater_version", "v1")
	enrollForm.Set("join_script_version", "join-v1")
	enrollForm.Set("capabilities", "heartbeat,tasks,diagnose-node")
	enrollRecorder := performFormRequest(t, server, http.MethodPost, "/v1/node-updater/enroll", "", enrollForm)
	mustStatus(t, enrollRecorder, http.StatusCreated)
	enrollEnv := parseEnvResponse(enrollRecorder.Body.String())
	updaterID := enrollEnv["FUGUE_NODE_UPDATER_ID"]
	updaterToken := enrollEnv["FUGUE_NODE_UPDATER_TOKEN"]
	requester := model.Principal{ActorType: model.ActorTypeAPIKey, ActorID: "apikey_test", TenantID: tenant.ID}
	staleTask := testkit.Must(s.CreateNodeUpdateTask(requester, updaterID, "", "", model.NodeUpdateTaskTypeDiagnoseNode, map[string]string{"reason": "stale"}))(t)
	nextTask := testkit.Must(s.CreateNodeUpdateTask(requester, updaterID, "", "", model.NodeUpdateTaskTypeDiagnoseNode, map[string]string{"reason": "next"}))(t)
	testkit.NoErr(t, testkit.Err(s.ClaimNodeUpdateTask(staleTask.ID, updaterID)), "claim stale task")
	ageNodeUpdateTask(t, storePath, staleTask.ID, time.Now().UTC().Add(-staleNodeUpdateTaskTimeout-time.Minute))
	pollRecorder := performFormRequest(t, server, http.MethodGet, "/v1/node-updater/tasks?format=env&limit=1", updaterToken, nil)
	mustStatus(t, pollRecorder, http.StatusOK)
	taskEnv := parseEnvResponse(pollRecorder.Body.String())
	testkit.Requiref(t, taskEnv["FUGUE_NODE_UPDATE_TASK_ID"] == nextTask.ID, "expected next pending task after stale task cleanup, got %q", pollRecorder.Body.String())
	tasks := testkit.Must(s.ListNodeUpdateTasks(tenant.ID, false, updaterID, ""))(t)
	byID := map[string]model.NodeUpdateTask{}
	for _, task := range tasks {
		byID[task.ID] = task
	}
	testkit.Requiref(t, !(byID[staleTask.ID].Status != model.NodeUpdateTaskStatusFailed || byID[staleTask.ID].CompletedAt == nil), "expected stale task failed, got %+v", byID[staleTask.ID])
	testkit.Requiref(t, byID[nextTask.ID].Status == model.NodeUpdateTaskStatusPending, "expected next task to remain pending until claimed, got %+v", byID[nextTask.ID])
}

func TestNodeUpdaterCanReportImageLocationForAppTenant(t *testing.T) {
	t.Parallel()
	s := newStoreTestDatabase(t, "")
	nodeTenant := mustCreateTenant(t, s, "Node Tenant")
	appTenant := mustCreateTenant(t, s, "App Tenant")
	project := mustCreateProject(t, s, appTenant.ID, "apps", "")
	app := testkit.Must(s.CreateApp(appTenant.ID, project.ID, "web", "", model.AppSpec{Image: "registry.fugue.internal:5000/fugue-apps/web:test", Ports: []int{80}, Replicas: 1, RuntimeID: "runtime_managed_shared"}))(t)
	testkit.NoErr(t, testkit.Err(s.UpsertImage(model.Image{TenantID: app.TenantID, AppID: app.ID, ImageRef: app.Spec.Image, CanonicalDigest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", LifecycleState: model.ImageLifecycleAvailable})), "create verified image identity")
	_, nodeSecret := testkit.Must2(s.CreateNodeKey(nodeTenant.ID, "default"))(t)
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{RegistryPullBase: "registry.fugue.internal:5000"})
	enrollForm := url.Values{}
	enrollForm.Set("node_key", nodeSecret)
	enrollForm.Set("node_name", "worker-image")
	enrollForm.Set("machine_name", "worker-image")
	enrollForm.Set("machine_fingerprint", "machine-image")
	enrollForm.Set("endpoint", "https://worker-image.example.com")
	enrollForm.Set("updater_version", "v1")
	enrollForm.Set("join_script_version", "join-v1")
	enrollForm.Set("capabilities", "heartbeat,tasks,prepull-app-images")
	enrollRecorder := performFormRequest(t, server, http.MethodPost, "/v1/node-updater/enroll", "", enrollForm)
	mustStatus(t, enrollRecorder, http.StatusCreated)
	updaterToken := parseEnvResponse(enrollRecorder.Body.String())["FUGUE_NODE_UPDATER_TOKEN"]
	reportForm := url.Values{}
	reportForm.Set("app_id", app.ID)
	reportForm.Set("image_ref", "registry.fugue.internal:5000/fugue-apps/web:test")
	reportForm.Set("status", model.ImageLocationStatusPulling)
	reportForm.Set("cache_endpoint", "http://127.0.0.1:5000")
	reportRecorder := performFormRequest(t, server, http.MethodPost, "/v1/node-updater/image-locations", updaterToken, reportForm)
	mustStatus(t, reportRecorder, http.StatusOK)
	var response struct {
		ImageLocation model.ImageLocation `json:"image_location"`
	}
	mustDecodeJSON(t, reportRecorder, &response)
	testkit.Requiref(t, !(response.ImageLocation.TenantID != appTenant.ID || response.ImageLocation.AppID != app.ID), "expected app tenant image location, got %+v", response.ImageLocation)
	testkit.Requiref(t, !(response.ImageLocation.ClusterNodeName != "worker-image" || response.ImageLocation.Status != model.ImageLocationStatusPulling), "expected node metadata and pulling status, got %+v", response.ImageLocation)
	presentForm := url.Values{}
	presentForm.Set("app_id", app.ID)
	presentForm.Set("image_ref", "registry.fugue.internal:5000/fugue-apps/web:test")
	presentForm.Set("status", model.ImageLocationStatusPresent)
	presentRecorder := performFormRequest(t, server, http.MethodPost, "/v1/node-updater/image-locations", updaterToken, presentForm)
	mustStatus(t, presentRecorder, http.StatusOK)
	mustDecodeJSON(t, presentRecorder, &response)
	testkit.Requiref(t, response.ImageLocation.CacheEndpoint == "http://worker-image.example.com:5000", "expected inferred cache endpoint, got %+v", response.ImageLocation)
	listRecorder := performFormRequest(t, server, http.MethodGet, "/v1/node-updater/image-locations?image_ref=registry.fugue.internal:5000/fugue-apps/web:test&status=present", updaterToken, nil)
	mustStatus(t, listRecorder, http.StatusOK)
	var listResponse struct {
		ImageLocations []model.ImageLocation `json:"image_locations"`
	}
	mustDecodeJSON(t, listRecorder, &listResponse)
	testkit.Requiref(t, !(len(listResponse.ImageLocations) != 1 || listResponse.ImageLocations[0].TenantID != appTenant.ID), "expected cross-tenant app image location, got %+v", listResponse.ImageLocations)
	unfilteredRecorder := performFormRequest(t, server, http.MethodGet, "/v1/node-updater/image-locations", updaterToken, nil)
	mustStatus(t, unfilteredRecorder, http.StatusBadRequest)
}

func TestNodeUpdaterInstallScriptHasValidBashSyntax(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}
	var server Server
	script := server.nodeUpdaterInstallScript("https://api.fugue.pro")
	testkit.ContainsAll(t, script, `/v1/discovery/bundle`, `/v1/node-updater/desired-state`, `refresh-join-config`, `rejoin-k3s-node`, `safe-k3s-node-rejoin`, `reconcile_cluster_rejoin_credential`, `quarantine_stale_k3s_client_identity_for_rejoin`, `short_lived_kubernetes_bootstrap_token`, `k3s_cluster_membership`, `prepull-app-images`, `FUGUE_NODE_UPDATER_SCRIPT_VERSION="`+nodeinstaller.Version+`"`, `export FUGUE_NODE_UPDATER_SCRIPT_VERSION FUGUE_NODE_UPDATER_VERSION FUGUE_NODE_UPDATER_CAPABILITIES`, `restore_node_updater_static_env`, `FUGUE_NODE_UPDATER_CAPABILITIES=`, `FUGUE_NODE_GUARDIAN_AUTONOMY_WAL_PATH=`, `verify_image_cache_manifest`, `pre-pull succeeded but node image cache does not serve registry manifest`, `restart_k3s_agent_for_config_reload`, `request_k3s_agent_restart_for_cluster_rejoin`, `systemctl --no-block restart k3s-agent`, `restarting k3s-agent so containerd reloads updated join/registry configuration`, `time-sync`, `render_desired_k3s_policy_lists`, `reconcile_node_policy_k3s_config`, `node-external-ip`, `flannel-iface`, `--data-urlencode "capabilities=${FUGUE_NODE_UPDATER_CAPABILITIES}"`, `capabilities)`, `/etc/rancher/k3s/config.yaml`, `/etc/rancher/k3s/registries.yaml`, `/etc/systemd/timesyncd.conf.d/10-fugue-managed.conf`, `PollIntervalMaxSec=%ss`, `control_plane_date_epoch`, `reconcile_cni_bridge_mtu`, `FLANNEL_MTU`, `fugue-edge.env`, `fugue-dns.env`, `reconcile_node_dns_escape_hatch`, `FUGUE_NODE_UPDATER_DNS_ESCAPE_HATCH_ENABLED="${FUGUE_NODE_UPDATER_DNS_ESCAPE_HATCH_ENABLED:-false}"`, `disable_node_dns_escape_hatch`, `disabled local DNS escape hatch so pod DNS uses Kubernetes CoreDNS`, `discovery_generation=`, `import os`, `image-cache inventory produced no chunks`, `image-cache inventory chunk list count ${chunk_file_count} did not match expected ${expected_chunks}`, `--data-binary @"${chunk_file}"`, `image-cache inventory POST failed for chunk ${next_chunk_number}/${expected_chunks}`, `image-cache inventory posted ${posted_chunks} chunks, expected ${expected_chunks}`, `raw_unreferenced_blobs = inventory.get("unreferenced_blobs") or []`, `base["unreferenced_blobs"] = unreferenced_blobs`, `base = {"disk": disk, "pins": pins}`, `"unreferenced_blob_count": unreferenced_blob_count`, `"unreferenced_blob_bytes": unreferenced_blob_bytes`, `"planned_delete_bytes"[[:space:]]*:[[:space:]]*\([0-9][0-9]*\)`, `image-cache prune delete completed; reporting post-prune inventory`, `repair-managed-iptables`, `refresh-desired-state`, `reload-lkg-bundle`, `restart-stateless-node-service`, `run-deep-health`, `reconcile-host-zram`, `reconcile-host-journald-policy`, `reconcile_host_zram_task`, `reconcile_host_journald_policy_task`, `allow_restart=true`, `fugue_k3s_config_ensure_fail_swap_on_false`, `host-only zram active`, `journalctl --vacuum-time=`, `MaxRetentionSec=`, `SystemMaxUse=`, `checks.append(check("host_zram", "resource"`, `Fugue-managed host zram active at its planned size`, `record_node_guardian_wal "deep_health_heartbeat"`, `write_file_hash_sidecar`, `verify_file_hash_sidecar`, `cached env hash verification failed`)
	testkit.Requiref(t, !strings.Contains(script, `api_json POST /v1/node-updater/image-cache/inventory "$(cat "${chunk_file}")"`), "node-updater script must not pass image-cache inventory chunks through argv")
	testkit.NotContainsAny(t, script, `socket.getaddrinfo("kubernetes.default.svc", 443)`, `with socket.create_connection(("kubernetes.default.svc", 443), timeout=3):`, `"kubernetes.default.svc resolves", True`, `"same-namespace service DNS resolves", True`, `"TCP connect to service", True`, `"DNS query to kube-dns service IP", True`, `"DNS query to CoreDNS pod IP", not ok`, `host-context DNS probe`, `skipped from host resolver namespace`, `__FUGUE_NODE_UPDATER_SCRIPT_VERSION__`, `"kube-proxy iptables/ipvs rules present", not has_proxy`)
	testkit.ContainsAll(t, script, `crictl", "inspectp", sandbox_id`, `nsenter", "--target", str(ctx["pid"]), "--net", "--"`, `kubernetes.default.svc.cluster.local`, `pod-netns DNS query to kube-dns service IP`, `optional_probe_skipped("pod_dns_to_kube_dns_service"`, `optional_probe_skipped("kubernetes_default_svc_dns"`, `optional_probe_skipped("pod_dns_to_coredns_pod"`, `optional_probe_skipped("same_namespace_service_dns"`, `pod-netns resolver resolves same-namespace ClusterIP service FQDN`, `def pod_context_probe_eligible(ctx):`, `app.kubernetes.io/component") != "edge-control"`, `missing marker requires corroborating node evidence before hard gating`, `ok_link, link_out = run_capture(["ip", "link", "show"], 3)`, `def direct_k3s_server_url(raw):`, `return ["kubectl", "--kubeconfig", kubeconfig_path, "--server=" + query_server]`, `tcp_listener_check("local_apiserver_127_0_0_1_6444"`, `"kubernetes_apiserver_query_transport"`)
	testkit.Require(t, !strings.Contains(script, `ok_link, link_out = run(["ip", "link", "show"], 3)`), "node-updater deep health must inspect the complete ip link output before deciding whether cni0 is absent")
	testkit.Require(t, !strings.Contains(script, `tcp_connect_check("local_apiserver_127_0_0_1_6444"`), "node-updater deep health must not open a connection through the local k3s agent load balancer")
	testkit.Require(t, !(strings.Contains(script, `node_name = os.uname().nodename`) || strings.Contains(script, `["get", "node", os.uname().nodename`)), "node-updater deep health must use the resolved Kubernetes node identity instead of the host OS hostname")
	testkit.ContainsAll(t, script, `FUGUE_HEARTBEAT_CLUSTER_NODE_NAME="$(node_deep_health_cluster_node_name)"`, `node_name = os.environ.get("FUGUE_HEARTBEAT_CLUSTER_NODE_NAME", "").strip() or os.uname().nodename`, `["get", "node", node_name, "-o", "jsonpath={.metadata.name} {.spec.podCIDR}"]`, `edge_role = os.environ.get("FUGUE_HEARTBEAT_EDGE_ROLE", "unknown").strip().lower()`, `if edge_role == "edge":`, `elif edge_role != "non-edge":`)
	scriptPath := filepath.Join(t.TempDir(), "node-updater.sh")
	mustNoErr(t, os.WriteFile(scriptPath, []byte(script), 0o700))
	cmd := exec.Command("bash", "-n", scriptPath)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("bash -n %s: %v\n%s", scriptPath, err, output)
	}
}

func TestNodeUpdaterDeepHealthBuildsOnlySafeKubectlCommands(t *testing.T) {
	t.Parallel()
	pythonPath, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not available")
	}
	var server Server
	script := server.nodeUpdaterInstallScript("https://api.fugue.pro")
	_, pythonScript, ok := strings.Cut(script, "python3 - <<'PY_NODE_DEEP_HEALTH'\n")
	testkit.Require(t, ok, "node updater script missing deep-health Python heredoc")
	pythonPrefix, _, ok := strings.Cut(pythonScript, `systemd_or_process_check("k3s_agent_process"`)
	testkit.Require(t, ok, "node updater deep-health Python missing first active check")
	pythonHarness := pythonPrefix + `
safe_kubectl = kubectl_base_command()
os.environ["FUGUE_HEARTBEAT_K3S_SERVER"] = "https://127.0.0.1:6444"
loopback_kubectl = kubectl_base_command()
print(json.dumps({
    "direct": direct_k3s_server_url("https://203.0.113.10:7443/"),
    "kubectl": safe_kubectl,
    "loopback_kubectl": loopback_kubectl,
    "loopback": direct_k3s_server_url("https://127.0.0.1:6444"),
    "ipv6_loopback": direct_k3s_server_url("https://[::1]:6443"),
    "plaintext": direct_k3s_server_url("http://203.0.113.10:6443"),
    "credentialed": direct_k3s_server_url("https://user:password@203.0.113.10:6443"),
    "invalid_port": direct_k3s_server_url("https://203.0.113.10:not-a-port"),
    "control_api": normalized_k3s_server_url("https://127.0.0.1:6443", True),
    "control_proxy": normalized_k3s_server_url("https://127.0.0.1:6444", True),
    "listener_present": tcp_listener_present([
        "0: 0100007F:192C 00000000:0000 0A 00000000:00000000 00:00000000 00000000 0 0 0 1 0000000000000000 100 0 0 10 0"
    ], "127.0.0.1", 6444),
}, separators=(",", ":")))
`
	tmpDir := t.TempDir()
	binDir := filepath.Join(tmpDir, "bin")
	mustNoErr(t, os.MkdirAll(binDir, 0o755))
	writeFakeNodeUpdaterCommand(t, binDir, "kubectl", "#!/bin/sh\nexit 0\n")
	cmd := exec.Command(pythonPath, "-")
	cmd.Stdin = strings.NewReader(pythonHarness)
	cmd.Env = append(os.Environ(), "PATH="+binDir+":"+os.Getenv("PATH"), "KUBECONFIG="+filepath.Join(tmpDir, "kubeconfig"), "FUGUE_HEARTBEAT_K3S_SERVER=https://203.0.113.10:7443/")
	output := testkit.Must(cmd.CombinedOutput())(t)
	var got struct {
		Direct          string   `json:"direct"`
		Kubectl         []string `json:"kubectl"`
		LoopbackKubectl []string `json:"loopback_kubectl"`
		Loopback        string   `json:"loopback"`
		IPv6Loopback    string   `json:"ipv6_loopback"`
		Plaintext       string   `json:"plaintext"`
		Credentialed    string   `json:"credentialed"`
		InvalidPort     string   `json:"invalid_port"`
		ControlAPI      string   `json:"control_api"`
		ControlProxy    string   `json:"control_proxy"`
		ListenerPresent bool     `json:"listener_present"`
	}
	mustNoErr(t, json.Unmarshal(output, &got))
	testkit.Requiref(t, got.Direct == "https://203.0.113.10:7443", "direct server = %q, want normalized non-loopback HTTPS endpoint", got.Direct)
	wantKubectl := []string{"kubectl", "--server=https://203.0.113.10:7443"}
	testkit.Requiref(t, fmt.Sprint(got.Kubectl) == fmt.Sprint(wantKubectl), "kubectl base = %v, want %v", got.Kubectl, wantKubectl)
	testkit.Requiref(t, got.LoopbackKubectl == nil, "loopback endpoint must disable kubectl health queries, got %v", got.LoopbackKubectl)
	testkit.Requiref(t, !(got.Loopback != "" || got.IPv6Loopback != "" || got.Plaintext != "" || got.Credentialed != "" || got.InvalidPort != ""), "unsafe endpoints must be rejected: %+v", got)
	testkit.Requiref(t, !(got.ControlAPI != "https://127.0.0.1:6443" || got.ControlProxy != ""), "only the control-plane-local 6443 API may use loopback: %+v", got)
	testkit.Require(t, got.ListenerPresent, "passive /proc/net/tcp listener fixture was not detected")
}

func TestNodeUpdaterDeepHealthUsesKubernetesIdentityAndExplicitEdgeRole(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not available")
	}
	var server Server
	script := server.nodeUpdaterInstallScript("https://api.fugue.pro")
	prefix, _, ok := strings.Cut(script, "\ncase \"${1:-run-once}\" in")
	testkit.Requiref(t, ok, "node updater script missing command dispatch")
	harness := prefix + `
tmpdir="$(mktemp -d)"
FUGUE_NODE_UPDATER_DESIRED_STATE_FILE="${tmpdir}/desired-state.json"
cat >"${FUGUE_NODE_UPDATER_DESIRED_STATE_FILE}" <<'JSON'
{
  "desired_state": {
    "node_updater": {"cluster_node_name": "desired-node"},
    "node_policy": {
      "node_name": "policy-node",
      "policy": {"allow_edge": false, "effective_edge": false},
      "labels": {"fugue.io/role.edge": "false"}
    }
  }
}
JSON

FUGUE_NODE_UPDATER_CLUSTER_NODE_NAME="explicit-node"
if [ "$(node_deep_health_cluster_node_name)" != "explicit-node" ]; then
  echo "explicit cluster node identity did not take precedence" >&2
  exit 1
fi
unset FUGUE_NODE_UPDATER_CLUSTER_NODE_NAME
if [ "$(node_deep_health_cluster_node_name)" != "desired-node" ]; then
  echo "desired node-updater identity was not used as the fallback" >&2
  exit 1
fi
if [ "$(node_deep_health_edge_role)" != "non-edge" ]; then
  echo "explicit non-edge desired policy was not classified as non-edge" >&2
  exit 1
fi

cat >"${FUGUE_NODE_UPDATER_DESIRED_STATE_FILE}" <<'JSON'
{
  "desired_state": {
    "node_updater": {"cluster_node_name": "edge-node"},
    "node_policy": {
      "node_name": "edge-node",
      "policy": {"allow_edge": true, "effective_edge": true},
      "labels": {"fugue.io/role.edge": "true"}
    }
  }
}
JSON
if [ "$(node_deep_health_edge_role)" != "edge" ]; then
  echo "explicit edge desired policy was not classified as edge" >&2
  exit 1
fi
`
	scriptPath := filepath.Join(t.TempDir(), "node-updater-deep-health-identity-test.sh")
	mustNoErr(t, os.WriteFile(scriptPath, []byte(harness), 0o700))
	cmd := exec.Command("bash", scriptPath)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("node updater deep health identity harness failed: %v\n%s", err, output)
	}
}

func TestNodeUpdaterCachedLKGEnvRejectsHashCorruption(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}
	var server Server
	script := server.nodeUpdaterInstallScript("https://api.fugue.pro")
	prefix, _, ok := strings.Cut(script, "\ncase \"${1:-run-once}\" in")
	testkit.Requiref(t, ok, "node updater script missing command dispatch")
	harness := prefix + `
tmpdir="$(mktemp -d)"
source_file="${tmpdir}/source.env"
target_file="${tmpdir}/cached.env"
printf 'FUGUE_TEST_LKG_VALUE=good\n' >"${source_file}"
write_file_if_changed "${source_file}" "${target_file}" >/dev/null
if ! load_cached_env_file "${target_file}"; then
  echo "expected hash-verified cache load to pass" >&2
  exit 1
fi
if [ "${FUGUE_TEST_LKG_VALUE:-}" != "good" ]; then
  echo "expected good cached value" >&2
  exit 1
fi
printf 'FUGUE_TEST_LKG_VALUE=corrupt\n' >"${target_file}"
unset FUGUE_TEST_LKG_VALUE
if load_cached_env_file "${target_file}"; then
  echo "corrupt cached env should not load" >&2
  exit 1
fi
if [ -n "${FUGUE_TEST_LKG_VALUE:-}" ]; then
  echo "corrupt cached env leaked variables" >&2
  exit 1
fi
`
	scriptPath := filepath.Join(t.TempDir(), "node-updater-lkg-cache-corruption.sh")
	mustNoErr(t, os.WriteFile(scriptPath, []byte(harness), 0o700))
	cmd := exec.Command("bash", scriptPath)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("run node-updater LKG corruption harness: %v\n%s", err, output)
	}
}

func TestNodeUpdaterEdgeEnvGenerationUsesSecretPrefix(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}
	var server Server
	script := server.nodeUpdaterInstallScript("https://api.fugue.pro")
	prefix, _, ok := strings.Cut(script, "\ncase \"${1:-run-once}\" in")
	testkit.Requiref(t, ok, "node updater script missing command dispatch")
	harness := prefix + `
tmpdir="$(mktemp -d)"
FUGUE_NODE_UPDATER_EDGE_NODE_ENV_FILE="${tmpdir}/edge-node.env"
cat >"${FUGUE_NODE_UPDATER_EDGE_NODE_ENV_FILE}" <<'EOF_EDGE_NODE_ENV'
FUGUE_EDGE_NODE_TOKEN='fugue_edge_abcd1234_0123456789abcdef0123456789abcdef'
EOF_EDGE_NODE_ENV

got="$(current_edge_node_token_prefix)"
if [ "${got}" != "abcd1234" ]; then
  printf 'expected secret prefix abcd1234, got %s\n' "${got}" >&2
  exit 1
fi
`
	scriptPath := filepath.Join(t.TempDir(), "node-updater-prefix.sh")
	mustNoErr(t, os.WriteFile(scriptPath, []byte(harness), 0o700))
	cmd := exec.Command("bash", scriptPath)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("run node-updater prefix harness: %v\n%s", err, output)
	}
}

func TestNodeUpdaterDisablesDNSEscapeHatchByDefault(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}
	var server Server
	script := server.nodeUpdaterInstallScript("https://api.fugue.pro")
	prefix, _, ok := strings.Cut(script, "\ncase \"${1:-run-once}\" in")
	testkit.Requiref(t, ok, "node updater script missing command dispatch")
	harness := prefix + `
tmpdir="$(mktemp -d)"
actions="${tmpdir}/actions.log"
iptables_rules="${tmpdir}/iptables.rules"
FUGUE_NODE_UPDATER_DNS_ESCAPE_HATCH_CONFIG_FILE="${tmpdir}/fugue-node-dns-escape-hatch.conf"
FUGUE_NODE_UPDATER_DNS_ESCAPE_HATCH_SERVICE="fugue-node-dns-escape-hatch.service"
FUGUE_NODE_UPDATER_DNS_ESCAPE_HATCH_TIMER="fugue-node-dns-escape-hatch.timer"
FUGUE_NODE_UPDATER_DNSMASQ_SERVICE="dnsmasq.service"
FUGUE_NODE_UPDATER_DNSMASQ_CONFIG_FILE="${tmpdir}/dnsmasq.conf"
FUGUE_NODE_UPDATER_DNSMASQ_CONFIG_DIR="${tmpdir}/dnsmasq.d"
FUGUE_NODE_UPDATER_RESOLV_CONF_FILE="${tmpdir}/resolv.conf"
FUGUE_NODE_UPDATER_SYSTEMD_RESOLV_CONF_FILE="${tmpdir}/systemd-resolv.conf"
FUGUE_NODE_UPDATER_RESOLVECTL_BIN="${tmpdir}/missing-resolvectl"
mkdir -p "${FUGUE_NODE_UPDATER_DNSMASQ_CONFIG_DIR}"
FUGUE_NODE_UPDATER_DNS_ESCAPE_HATCH_CONFIG_FILE="${FUGUE_NODE_UPDATER_DNSMASQ_CONFIG_DIR}/fugue-node-dns-escape-hatch.conf"
cat >"${FUGUE_NODE_UPDATER_DNS_ESCAPE_HATCH_CONFIG_FILE}" <<'EOF_DNSMASQ'
interface=cni0
bind-interfaces
listen-address=127.0.0.1
no-resolv
no-hosts
cache-size=1000
addn-hosts=/var/lib/fugue-node-dns/hosts.generated
server=1.1.1.1
server=8.8.8.8
EOF_DNSMASQ
: >"${FUGUE_NODE_UPDATER_DNSMASQ_CONFIG_FILE}"
printf 'nameserver 127.0.0.53\n' >"${FUGUE_NODE_UPDATER_RESOLV_CONF_FILE}"
cat >"${iptables_rules}" <<'EOF_IPTABLES_RULES'
-A KUBE-SERVICES -d 10.43.0.10/32 -p udp -m comment --comment "kube-system/kube-dns:dns cluster IP" -m udp --dport 53 -j KUBE-SVC-TCOU7JCQXEZGVUNU
-A PREROUTING -d 10.43.0.10/32 -i cni0 -p udp --dport 53 -j DNAT --to-destination 10.42.8.1:53
-A PREROUTING -d 10.43.0.10/32 -i cni0 -p tcp --dport 53 -j DNAT --to-destination 10.42.8.1:53
-A OUTPUT -d 10.43.0.10/32 -p udp --dport 53 -j DNAT --to-destination 10.42.8.1:53
-A OUTPUT -d 10.43.0.10/32 -p tcp --dport 53 -j DNAT --to-destination 10.42.8.1:53
-A PREROUTING -i cni0 -d 10.43.0.10/32 -p udp --dport 53 -j DNAT --to-destination 10.42.7.1:53
-A PREROUTING -i cni0 -d 10.43.0.10/32 -p tcp --dport 53 -j DNAT --to-destination 10.42.7.1:53
-A OUTPUT -d 10.43.0.10/32 -p udp --dport 53 -j DNAT --to-destination 10.42.7.1:53
-A OUTPUT -d 10.43.0.10/32 -p tcp --dport 53 -j DNAT --to-destination 10.42.7.1:53
EOF_IPTABLES_RULES

dnsmasq_active=1
dnsmasq_enabled=1
escape_timer_active=1
escape_timer_enabled=1
escape_service_active=1
escape_service_enabled=1
systemd_resolved_active=0
systemctl() {
  printf 'systemctl %s\n' "$*" >>"${actions}"
  if [ "${1:-}" = "disable" ] && [ "${3:-}" = "dnsmasq.service" ] && [ "${dnsmasq_disable_fail:-0}" -eq 1 ]; then
    return 1
  fi
  if [ "${1:-}" = "disable" ] && [ "${3:-}" = "fugue-node-dns-escape-hatch.timer" ] && [ "${escape_timer_disable_fail:-0}" -eq 1 ]; then
    return 1
  fi
  case "$1" in
    is-active)
      case "${3:-${2:-}}" in
        dnsmasq.service) [ "${dnsmasq_active}" -eq 1 ] ;;
        fugue-node-dns-escape-hatch.timer) [ "${escape_timer_active}" -eq 1 ] ;;
        fugue-node-dns-escape-hatch.service) [ "${escape_service_active}" -eq 1 ] ;;
        systemd-resolved.service) [ "${systemd_resolved_active}" -eq 1 ] ;;
        *) return 1 ;;
      esac
      return
      ;;
    is-enabled)
      case "${3:-${2:-}}" in
        dnsmasq.service) [ "${dnsmasq_enabled}" -eq 1 ] && echo enabled || echo disabled ;;
        fugue-node-dns-escape-hatch.timer) [ "${escape_timer_enabled}" -eq 1 ] && echo enabled || echo disabled ;;
        fugue-node-dns-escape-hatch.service) [ "${escape_service_enabled}" -eq 1 ] && echo enabled || echo static ;;
        *) return 1 ;;
      esac
      return 0
      ;;
    list-unit-files)
      return 0
      ;;
    disable)
      case "${3:-}" in
        dnsmasq.service) dnsmasq_active=0; dnsmasq_enabled=0 ;;
        fugue-node-dns-escape-hatch.timer) escape_timer_active=0; escape_timer_enabled=0 ;;
        fugue-node-dns-escape-hatch.service) escape_service_active=0; escape_service_enabled=0 ;;
      esac
      return 0
      ;;
    enable)
      [ "${2:-}" = "dnsmasq.service" ] && dnsmasq_enabled=1
      return 0
      ;;
    restart)
      [ "${2:-}" = "dnsmasq.service" ] && dnsmasq_active=1
      return 0
      ;;
  esac
  return 0
}

ip() {
  if [ "$1" = "-4" ]; then
    printf '3: cni0: <BROADCAST> mtu 1450\n    inet 10.42.7.1/24 scope global cni0\n'
    return 0
  fi
  return 1
}

iptables_save_called=0
iptables-save() {
  iptables_save_called=$((iptables_save_called + 1))
  cat "${iptables_rules}"
}

iptables() {
  printf 'iptables %s\n' "$*" >>"${actions}"
  if [ "${1:-}" = "-t" ]; then
    shift 2
  fi
  local op="${1:-}"
  local chain="${2:-}"
  shift 2 || true
  local rule="-A ${chain}"
  local arg=""
  for arg in "$@"; do
    rule="${rule} ${arg}"
  done
  case "${op}" in
    -C)
      grep -Fxq -- "${rule}" "${iptables_rules}"
      return $?
      ;;
    -D)
      if ! grep -Fxq -- "${rule}" "${iptables_rules}"; then
        return 1
      fi
      awk -v target="${rule}" '
        $0 == target && !removed {
          removed = 1
          next
        }
        { print }
      ' "${iptables_rules}" >"${iptables_rules}.tmp"
      mv "${iptables_rules}.tmp" "${iptables_rules}"
      return 0
      ;;
  esac
  return 1
}

dnsmasq() {
  echo "dnsmasq must not run when escape hatch is disabled" >&2
  return 1
}

if ! reconcile_node_dns_escape_hatch; then
  echo "expected DNS escape hatch reconciliation to report a change" >&2
  cat "${actions}" >&2
  exit 1
fi
grep -q 'systemctl disable --now fugue-node-dns-escape-hatch.timer' "${actions}"
grep -q 'systemctl disable --now fugue-node-dns-escape-hatch.service' "${actions}"
grep -q 'iptables -t nat -D PREROUTING -d 10.43.0.10/32 -i cni0 -p udp --dport 53 -j DNAT --to-destination 10.42.8.1:53' "${actions}"
grep -q 'iptables -t nat -D OUTPUT -d 10.43.0.10/32 -p tcp --dport 53 -j DNAT --to-destination 10.42.8.1:53' "${actions}"
grep -q 'iptables -t nat -D PREROUTING -i cni0 -d 10.43.0.10/32 -p udp --dport 53 -j DNAT --to-destination 10.42.7.1:53' "${actions}"
if grep -q '10.42.8.1:53' "${iptables_rules}"; then
  echo "stale DNS escape hatch redirect rules were not removed" >&2
  cat "${iptables_rules}" >&2
  cat "${actions}" >&2
  exit 1
fi
grep -q 'systemctl disable --now dnsmasq.service' "${actions}"
if [ -e "${FUGUE_NODE_UPDATER_DNS_ESCAPE_HATCH_CONFIG_FILE}" ]; then
  echo "Fugue-owned dnsmasq config was not removed while disabling the escape hatch" >&2
  cat "${actions}" >&2
  exit 1
fi

printf 'server=192.0.2.53\n' >"${FUGUE_NODE_UPDATER_DNS_ESCAPE_HATCH_CONFIG_FILE}"
if cleanup_node_dns_escape_hatch_dnsmasq; then
  echo "non-standard dnsmasq config must not be removed" >&2
  exit 1
fi
grep -q '^server=192.0.2.53$' "${FUGUE_NODE_UPDATER_DNS_ESCAPE_HATCH_CONFIG_FILE}"

cat >"${FUGUE_NODE_UPDATER_DNS_ESCAPE_HATCH_CONFIG_FILE}" <<'EOF_DNSMASQ'
interface=cni0
bind-interfaces
listen-address=127.0.0.1
no-resolv
no-hosts
cache-size=1000
addn-hosts=/var/lib/fugue-node-dns/hosts.generated
server=1.1.1.1
server=8.8.8.8
EOF_DNSMASQ
printf 'nameserver 127.0.0.1\n' >"${FUGUE_NODE_UPDATER_RESOLV_CONF_FILE}"
if cleanup_node_dns_escape_hatch_dnsmasq; then
  echo "dnsmasq config must remain while the host resolver depends on it" >&2
  exit 1
fi
test -e "${FUGUE_NODE_UPDATER_DNS_ESCAPE_HATCH_CONFIG_FILE}"

printf 'nameserver 127.0.0.53\n' >"${FUGUE_NODE_UPDATER_RESOLV_CONF_FILE}"
: >"${FUGUE_NODE_UPDATER_SYSTEMD_RESOLV_CONF_FILE}"
systemd_resolved_active=1
if cleanup_node_dns_escape_hatch_dnsmasq; then
  echo "dnsmasq config must remain when active resolved upstreams cannot be inspected" >&2
  exit 1
fi
test -e "${FUGUE_NODE_UPDATER_DNS_ESCAPE_HATCH_CONFIG_FILE}"
systemd_resolved_active=0

printf 'nameserver 127.0.0.1\n' >"${FUGUE_NODE_UPDATER_SYSTEMD_RESOLV_CONF_FILE}"
if cleanup_node_dns_escape_hatch_dnsmasq; then
  echo "dnsmasq config must remain while resolved uses dnsmasq upstream" >&2
  exit 1
fi
test -e "${FUGUE_NODE_UPDATER_DNS_ESCAPE_HATCH_CONFIG_FILE}"

: >"${FUGUE_NODE_UPDATER_SYSTEMD_RESOLV_CONF_FILE}"
dnsmasq_disable_fail=1
dnsmasq_active=1
dnsmasq_enabled=1
if cleanup_node_dns_escape_hatch_dnsmasq; then
  echo "dnsmasq cleanup must fail when service disable fails" >&2
  exit 1
fi
test -e "${FUGUE_NODE_UPDATER_DNS_ESCAPE_HATCH_CONFIG_FILE}"
grep -q 'systemctl enable dnsmasq.service' "${actions}"
grep -q 'systemctl restart dnsmasq.service' "${actions}"
dnsmasq_disable_fail=0

escape_timer_disable_fail=1
escape_timer_active=1
escape_timer_enabled=1
if disable_node_dns_escape_hatch; then
  echo "escape hatch cleanup must fail when its timer cannot be disabled" >&2
  exit 1
fi
test -e "${FUGUE_NODE_UPDATER_DNS_ESCAPE_HATCH_CONFIG_FILE}"
`
	scriptPath := filepath.Join(t.TempDir(), "node-updater-disable-dns-escape-hatch.sh")
	mustNoErr(t, os.WriteFile(scriptPath, []byte(harness), 0o700))
	cmd := exec.Command("bash", scriptPath)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("node updater DNS escape hatch harness failed: %v\n%s", err, output)
	}
}

func writeFakeNodeUpdaterCommand(t *testing.T, dir, name, body string) {
	t.Helper()
	mustNoErr(t, os.WriteFile(filepath.Join(dir, name), []byte(body), 0o700))
}

func TestNodeUpdaterPrepullAppImagesFailsWhenAnyManifestIsMissing(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}
	var server Server
	script := server.nodeUpdaterInstallScript("https://api.fugue.pro")
	prefix, _, ok := strings.Cut(script, "\ncase \"${1:-run-once}\" in")
	testkit.Requiref(t, ok, "node updater script missing command dispatch")
	harness := prefix + `
tmpdir="$(mktemp -d)"
reports="${tmpdir}/reports"
logs="${tmpdir}/logs"
log_task() {
  printf '%s\n' "$*" >>"${logs}"
}
report_image_location() {
  printf '%s\t%s\n' "$1" "$2" >>"${reports}"
}
verify_image_cache_manifest() {
  return 0
}
pull_container_image() {
  case "$1" in
    *missing*)
      printf 'rpc error: code = NotFound desc = failed to resolve reference "registry.example/app:missing": registry.example/app:missing: not found'
      return 1
      ;;
    *retryable*)
      printf 'rpc error: code = Unavailable desc = connection refused'
      return 1
      ;;
  esac
  return 0
}

FUGUE_NODE_UPDATE_TASK_IMAGES="registry.example/app:present,registry.example/app:missing"
if prepull_app_images; then
  echo "missing manifest must fail pre-pull"
  exit 1
fi
grep -q $'registry.example/app:present\tpresent' "${reports}"
grep -q $'registry.example/app:missing\tmissing' "${reports}"
grep -q 'app image registry.example/app:missing is missing from the registry' "${logs}"
grep -q 'pre-pull failed with 1 missing registry manifest(s) and 1 present app image(s)' "${logs}"

: >"${reports}"
: >"${logs}"
FUGUE_NODE_UPDATE_TASK_IMAGES="registry.example/app:retryable"
if prepull_app_images; then
  echo "retryable pull failure should still fail"
  exit 1
fi
grep -q $'registry.example/app:retryable\tfailed' "${reports}"
`
	scriptPath := filepath.Join(t.TempDir(), "node-updater-prepull-missing-test.sh")
	mustNoErr(t, os.WriteFile(scriptPath, []byte(harness), 0o700))
	cmd := exec.Command("bash", scriptPath)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("node updater prepull harness failed: %v\n%s", err, output)
	}
}

func TestNodeUpdaterImageCacheFailuresPreserveExitStatus(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}
	var server Server
	script := server.nodeUpdaterInstallScript("https://api.fugue.pro")
	prefix, _, ok := strings.Cut(script, "\ncase \"${1:-run-once}\" in")
	testkit.Requiref(t, ok, "node updater script missing command dispatch")
	harness := prefix + `
log_task() { :; }
report_image_replica() {
  printf '%s\t%s\n' "$1" "$3" >>"${REPORTS}"
}
image_cache_api_json() {
  case "$1" in
    */replicate) return 23 ;;
    */verify) return 24 ;;
    *) return 25 ;;
  esac
}

tmpdir="$(mktemp -d)"
REPORTS="${tmpdir}/reports"
export REPORTS
FUGUE_NODE_UPDATE_TASK_ID="task-image-integrity"
FUGUE_NODE_UPDATE_TASK_IMAGE_ID="image-image-integrity"
FUGUE_NODE_UPDATE_TASK_IMAGE_REF="registry.example/app:integrity"
FUGUE_NODE_UPDATE_TASK_DIGEST="sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

if replicate_app_image; then
  echo "replicate_app_image unexpectedly succeeded"
  exit 1
else
  rc=$?
  [ "${rc}" -eq 23 ] || { echo "replicate exit status=${rc}, want 23"; exit 1; }
fi
grep -q $'image-image-integrity\tfailed' "${REPORTS}"

: >"${REPORTS}"
if verify_image_cache; then
  echo "verify_image_cache unexpectedly succeeded"
  exit 1
else
  rc=$?
  [ "${rc}" -eq 24 ] || { echo "verify exit status=${rc}, want 24"; exit 1; }
fi
grep -q $'image-image-integrity\tmissing' "${REPORTS}"
`
	scriptPath := filepath.Join(t.TempDir(), "node-updater-image-integrity-test.sh")
	mustNoErr(t, os.WriteFile(scriptPath, []byte(harness), 0o700))
	cmd := exec.Command("bash", scriptPath)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("node updater image integrity harness failed: %v\n%s", err, output)
	}
}

func TestNodeUpdaterImageTasksRequireReplicaReportAcknowledgement(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}
	var server Server
	script := server.nodeUpdaterInstallScript("https://api.fugue.pro")
	prefix, _, ok := strings.Cut(script, "\ncase \"${1:-run-once}\" in")
	testkit.Requiref(t, ok, "node updater script missing command dispatch")
	harness := prefix + `
log_task() { :; }
REPORT_CALLS=0
CACHE_CALLS=0
REPORT_FAIL_AT=0
report_image_replica() {
  REPORT_CALLS=$((REPORT_CALLS + 1))
  if [ "${REPORT_CALLS}" -eq "${REPORT_FAIL_AT}" ]; then
    return 41
  fi
  return 0
}
image_cache_api_json() {
  CACHE_CALLS=$((CACHE_CALLS + 1))
  return 0
}

FUGUE_NODE_UPDATE_TASK_ID="task-report-ack"
FUGUE_NODE_UPDATE_TASK_IMAGE_ID="image-report-ack"
FUGUE_NODE_UPDATE_TASK_IMAGE_REF="registry.example/app:report-ack"
FUGUE_NODE_UPDATE_TASK_DIGEST="sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

REPORT_FAIL_AT=1
if replicate_app_image; then
  echo "replication succeeded without copying report acknowledgement"
  exit 1
else
  rc=$?
  [ "${rc}" -eq 1 ] || { echo "copying report failure status=${rc}, want 1"; exit 1; }
fi
[ "${CACHE_CALLS}" -eq 0 ] || { echo "cache called before copying report acknowledgement"; exit 1; }

REPORT_CALLS=0
CACHE_CALLS=0
REPORT_FAIL_AT=2
if replicate_app_image; then
  echo "replication succeeded without present report acknowledgement"
  exit 1
else
  rc=$?
  [ "${rc}" -eq 1 ] || { echo "present report failure status=${rc}, want 1"; exit 1; }
fi
[ "${CACHE_CALLS}" -eq 1 ] || { echo "cache calls=${CACHE_CALLS}, want 1"; exit 1; }

REPORT_CALLS=0
CACHE_CALLS=0
REPORT_FAIL_AT=1
if verify_image_cache; then
  echo "verification succeeded without replica report acknowledgement"
  exit 1
else
  rc=$?
  [ "${rc}" -eq 1 ] || { echo "verification report failure status=${rc}, want 1"; exit 1; }
fi
[ "${CACHE_CALLS}" -eq 1 ] || { echo "verify cache calls=${CACHE_CALLS}, want 1"; exit 1; }
`
	scriptPath := filepath.Join(t.TempDir(), "node-updater-image-report-ack-test.sh")
	mustNoErr(t, os.WriteFile(scriptPath, []byte(harness), 0o700))
	cmd := exec.Command("bash", scriptPath)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("node updater image report acknowledgement harness failed: %v\n%s", err, output)
	}
}

func TestNodeUpdaterRunOnceAcknowledgesFailedTaskUnderErrexit(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not available")
	}
	var server Server
	script := server.nodeUpdaterInstallScript("https://api.fugue.pro")
	prefix, _, ok := strings.Cut(script, "\ncase \"${1:-run-once}\" in")
	testkit.Requiref(t, ok, "node updater script missing command dispatch")
	harness := prefix + `
load_cached_env_file() { return 1; }
restore_node_updater_static_env() { :; }
reconcile_node_state() { return 1; }
heartbeat() { :; }
log() { :; }
claim_task() { :; }
record_last_error() { LAST_ERROR="$1"; }
last_error() { printf '%s' "${LAST_ERROR:-}"; }
api_form() {
  if [ "$1" = "GET" ]; then
    printf '%s\n' \
      "FUGUE_NODE_UPDATE_TASK_ID='task-failure'" \
      "FUGUE_NODE_UPDATE_TASK_TYPE='diagnose-node'"
  fi
}
run_task() { return 37; }
complete_task() {
  printf '%s\t%s\t%s\n' "$1" "$2" "${3:-}" >>"${COMPLETIONS}"
}
run_once
`
	tmpDir := t.TempDir()
	scriptPath := filepath.Join(tmpDir, "node-updater-run-once-failure-test.sh")
	completionPath := filepath.Join(tmpDir, "completions")
	mustNoErr(t, os.WriteFile(scriptPath, []byte(harness), 0o700))
	cmd := exec.Command("bash", scriptPath)
	cmd.Env = append(os.Environ(), "COMPLETIONS="+completionPath, "FUGUE_NODE_UPDATER_WORK_DIR="+filepath.Join(tmpDir, "work"))
	output, err := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	testkit.Requiref(t, !(!errors.As(err, &exitErr) || exitErr.ExitCode() != 37), "run-once failure status=%v, want 37\n%s", err, output)
	completed := testkit.Must(os.ReadFile(completionPath))(t)
	testkit.Requiref(t, strings.HasPrefix(string(completed), "failed\tnode update task failed\t"), "unexpected failed task acknowledgement %q", completed)
}

func ageNodeUpdateTask(t *testing.T, fixture, taskID string, updatedAt time.Time) {
	t.Helper()
	result := testkit.Must(openStoreTestSQL(t, fixture).Exec(`UPDATE fugue_node_update_tasks SET updated_at = $2, claimed_at = $2 WHERE id = $1`, taskID, updatedAt))(t)
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("age node update task: updated %d records: %v", n, err)
	}
}

func TestNodeUpdaterTaskEnvNormalizesLegacyManagedPrepullImageRefs(t *testing.T) {
	t.Parallel()
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Node Updater API Tenant")
	_, nodeSecret := testkit.Must2(stateStore.CreateNodeKey(tenant.ID, "default"))(t)
	_, apiSecret := mustCreateAPIKey(t, stateStore, tenant.ID, "tenant-admin", []string{"runtime.attach"})
	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{RegistryPushBase: "fugue-fugue-registry.fugue-system.svc.cluster.local:5000", RegistryPullBase: "registry.fugue.internal:5000"})
	enrollForm := url.Values{}
	enrollForm.Set("node_key", nodeSecret)
	enrollForm.Set("node_name", "worker-1")
	enrollForm.Set("machine_name", "worker-1")
	enrollForm.Set("machine_fingerprint", "machine-1")
	enrollForm.Set("endpoint", "https://worker-1.example.com")
	enrollForm.Set("capabilities", "heartbeat,tasks,prepull-app-images")
	enrollRecorder := performFormRequest(t, server, http.MethodPost, "/v1/node-updater/enroll", "", enrollForm)
	mustStatus(t, enrollRecorder, http.StatusCreated)
	enrollEnv := parseEnvResponse(enrollRecorder.Body.String())
	updaterToken := enrollEnv["FUGUE_NODE_UPDATER_TOKEN"]
	updaterID := enrollEnv["FUGUE_NODE_UPDATER_ID"]
	testkit.Requiref(t, !(updaterID == "" || updaterToken == ""), "expected updater enrollment env, got %q", enrollRecorder.Body.String())
	legacyRef := "fugue-fugue-registry.fugue-system.svc.cluster.local:5000/fugue-apps/demo:git-abc"
	createRecorder := performJSONRequest(t, server, http.MethodPost, "/v1/node-update-tasks", apiSecret, map[string]any{"node_updater_id": updaterID, "type": model.NodeUpdateTaskTypePrepullAppImages, "payload": map[string]string{"images": legacyRef, "image_ref": legacyRef}})
	mustStatus(t, createRecorder, http.StatusCreated)
	pollRecorder := performFormRequest(t, server, http.MethodGet, "/v1/node-updater/tasks?format=env&limit=1", updaterToken, nil)
	mustStatus(t, pollRecorder, http.StatusOK)
	taskEnv := parseEnvResponse(pollRecorder.Body.String())
	wantRef := "registry.fugue.internal:5000/fugue-apps/demo:git-abc"
	testkit.Requiref(t, !(taskEnv["FUGUE_NODE_UPDATE_TASK_IMAGES"] != wantRef || taskEnv["FUGUE_NODE_UPDATE_TASK_IMAGE_REF"] != wantRef), "expected normalized prepull refs %q, got %q", wantRef, pollRecorder.Body.String())
}

func TestJoinClusterInstallScriptIncludesNodeUpdaterInstaller(t *testing.T) {
	t.Parallel()
	var server Server
	script := server.joinClusterInstallScript("https://api.fugue.pro")
	testkit.ContainsAll(t, script, `FUGUE_NODE_UPDATER_ENABLED="${FUGUE_NODE_UPDATER_ENABLED:-true}"`, `/install/node-updater.sh`, `/v1/node-updater/enroll`, `fugue-node-updater.service`, `fugue-node-updater.timer`, `Installing NFS client tools`, `install-nfs-client-tools`, `time-sync`, `local updater_version="v6"`, `reconcile_cni_bridge_mtu`, `FLANNEL_MTU`, `/v1/discovery/bundle`, `FUGUE_DISCOVERY_GENERATION`, `refresh-join-config`, `rejoin-k3s-node`, `safe-k3s-node-rejoin`, `updater_capabilities="$(/usr/local/bin/fugue-node-updater capabilities`)
}

func performFormRequest(t *testing.T, server *Server, method, target, token string, form url.Values) *httptest.ResponseRecorder {
	t.Helper()
	var body *strings.Reader
	if form != nil {
		body = strings.NewReader(form.Encode())
	} else {
		body = strings.NewReader("")
	}
	req := httptest.NewRequest(method, target, body)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if form != nil {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, req)
	return recorder
}

func parseEnvResponse(body string) map[string]string {
	values := map[string]string{}
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		values[strings.TrimSpace(key)] = strings.Trim(strings.TrimSpace(value), "'")
	}
	return values
}

func TestAgentMemoryTaskAdmissionAndDelivery(t *testing.T) {
	const kind = "reconcile-k3s-agent-memory"
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "maintenance")
	_, key := testkit.Must2(s.CreateNodeKey(tenant.ID, "default"))(t)
	updater, token := testkit.Must2(s.EnrollNodeUpdater(key, "edge-one", "https://edge-one.example.test", nil, "agent-one", "fingerprint", "v55", "join", []string{"heartbeat", "tasks", kind}))(t)
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	_, admin := mustCreateAPIKey(t, s, tenant.ID, "platform-admin", []string{"platform.admin"})
	payload := map[string]string{"dry_run": "true", "allow_restart": "false", "policy_json": `{"schema":"fugue.k3s-agent-memory/v1","node":"edge-one","boot_id":"00000000-1111-2222-3333-444444444444","invocation_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","previous":"absent","memory_mib":160,"gogc":40}`}
	principal := model.Principal{TenantID: tenant.ID, ActorID: "ordinary"}
	if _, err := s.CreateNodeUpdateTask(principal, updater.ID, "", "", kind, payload); !errors.Is(err, store.ErrInvalidInput) {
		t.Fatalf("non-admin accepted: %v", err)
	}
	body := map[string]any{"type": kind, "node_updater_id": updater.ID, "payload": payload}
	for _, selector := range []string{"runtime_id", "cluster_node_name"} {
		body[selector] = "another-target"
		mustStatus(t, performJSONRequest(t, server, http.MethodPost, "/v1/node-update-tasks", admin, body), http.StatusBadRequest)
		delete(body, selector)
	}
	wrongNode := map[string]any{"type": kind, "node_updater_id": updater.ID, "payload": map[string]string{
		"dry_run": "true", "allow_restart": "false", "policy_json": strings.Replace(payload["policy_json"], `"edge-one"`, `"edge-two"`, 1),
	}}
	mustStatus(t, performJSONRequest(t, server, http.MethodPost, "/v1/node-update-tasks", admin, wrongNode), http.StatusBadRequest)
	var created struct {
		Task model.NodeUpdateTask `json:"task"`
	}
	for i := 0; i < 2; i++ {
		response := mustJSONRequest(t, server, http.MethodPost, "/v1/node-update-tasks", admin, body, http.StatusCreated)
		prior := created.Task.ID
		mustDecodeJSON(t, response, &created)
		if created.Task.ID == "" || i > 0 && created.Task.ID != prior {
			t.Fatal("duplicate maintenance dispatched")
		}
	}
	old := created.Task
	old.CreatedAt = time.Now().Add(-time.Hour)
	if refuseUnsafeNodeRepairTaskClaim(old) == "" {
		t.Fatal("stale maintenance accepted")
	}
	poll := performFormRequest(t, server, http.MethodGet, "/v1/node-updater/tasks?format=env&limit=1", token, nil)
	mustStatus(t, poll, http.StatusOK)
	env := parseEnvResponse(poll.Body.String())
	if env["FUGUE_NODE_UPDATE_TASK_TYPE"] != kind || env["FUGUE_NODE_UPDATE_TASK_POLICY_JSON"] != payload["policy_json"] || env["FUGUE_NODE_UPDATE_TASK_ALLOW_RESTART"] != "false" {
		t.Fatalf("unexpected delivery: %s", poll.Body)
	}
	claim := performFormRequest(t, server, http.MethodPost, "/v1/node-updater/tasks/"+created.Task.ID+"/claim", token, nil)
	mustStatus(t, claim, http.StatusOK)
}
