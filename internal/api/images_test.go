package api

import (
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestNodeUpdaterCanReportDistributedImageReplica(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Image Replica Tenant")
	_, nodeSecret := testkit.Must2(s.CreateNodeKey(tenant.ID, "default"))(t)
	updater, updaterToken := testkit.Must2(s.EnrollNodeUpdater(
		nodeSecret,
		"worker-image",
		"https://worker-image.example.com",
		nil,
		"worker-image",
		"machine-image",
		"v2",
		"join-v2",
		[]string{"heartbeat", "tasks", model.NodeUpdateTaskTypeReplicateAppImage},
	))(t)
	image := testkit.Must(s.UpsertImage(model.Image{
		TenantID:             tenant.ID,
		AppID:                "app_1",
		ImageRef:             "registry.fugue.internal:5000/fugue-apps/demo:git-abc",
		CanonicalDigest:      "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		LifecycleState:       model.ImageLifecycleAvailable,
		RequiredReplicaCount: 2,
	}))(t)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{RegistryPullBase: "registry.fugue.internal:5000"})
	form := url.Values{}
	form.Set("image_id", image.ID)
	form.Set("app_id", image.AppID)
	form.Set("digest", image.CanonicalDigest)
	form.Set("status", model.ImageReplicaStatusPresent)
	form.Set("cache_endpoint", "http://worker-image.example.com:5000")
	recorder := performFormRequest(t, server, http.MethodPost, "/v1/node-updater/image-replicas/report", updaterToken, form)
	mustStatus(t, recorder, http.StatusOK)

	replicas := testkit.Must(s.ListImageReplicas(model.ImageReplicaFilter{ImageID: image.ID, TenantID: tenant.ID, Status: model.ImageReplicaStatusPresent}))(t)
	testkit.Requiref(t, len(replicas) == 1, "expected one reported replica, got %+v", replicas)
	testkit.Requiref(t, !(replicas[0].RuntimeID != updater.RuntimeID || replicas[0].ClusterNodeName != updater.ClusterNodeName), "expected updater target metadata, got %+v updater=%+v", replicas[0], updater)
	locations := testkit.Must(s.ListImageLocations(model.ImageLocationFilter{ImageRef: image.ImageRef, TenantID: tenant.ID, Status: model.ImageLocationStatusPresent}))(t)
	testkit.Requiref(t, !(len(locations) != 1 || locations[0].CacheEndpoint != "http://worker-image.example.com:5000"), "expected compatibility image location, got %+v", locations)
}

func TestCreateImageReplicationTaskDispatchesExecutableNodeTask(t *testing.T) {
	t.Parallel()
	stateStore, server, readKey, app := setupSearchTestServer(t)
	_, deployKey := mustCreateAPIKey(t, stateStore, app.TenantID, "replication-owner", []string{"app.read", "app.deploy"})
	_, nodeSecret := testkit.Must2(stateStore.CreateNodeKey(app.TenantID, "replication-node"))(t)
	updater, _ := testkit.Must2(stateStore.EnrollNodeUpdater(nodeSecret, "replication-node", "https://replication-node.example", nil, "replication-node", "machine-replication", "v1", "v1", []string{"tasks", model.NodeUpdateTaskTypeReplicateAppImage}))(t)
	image := testkit.Must(stateStore.UpsertImage(model.Image{TenantID: app.TenantID, AppID: app.ID, ImageRef: "registry.example/app:build", CanonicalDigest: "sha256:" + strings.Repeat("a", 64), LifecycleState: model.ImageLifecycleAvailable}))(t)
	now := time.Now().UTC()
	testkit.NoErr(t, testkit.Err(stateStore.UpsertImageReplica(model.ImageReplica{ImageID: image.ID, TenantID: app.TenantID, AppID: app.ID, NodeID: "source-machine", RuntimeID: "source-runtime", ClusterNodeName: "source-node", CacheEndpoint: "http://source.example:5000", Digest: image.CanonicalDigest, Status: model.ImageReplicaStatusPresent, LastVerifiedAt: &now, LeaseExpiresAt: ptrTime(now.Add(time.Hour))})))
	var task model.ImageReplicationTask
	for _, selector := range []map[string]string{{"target_cluster_node_name": updater.ClusterNodeName}, {"target_runtime_id": updater.RuntimeID}, {"target_node_id": updater.MachineID}} {
		selector["image_id"] = image.ID
		response := mustJSONRequest(t, server, http.MethodPost, "/v1/image-replication-tasks", deployKey, selector, http.StatusOK)
		var body struct {
			Task model.ImageReplicationTask `json:"task"`
		}
		mustDecodeJSON(t, response, &body)
		testkit.Require(t, !(task.ID != "" && task.ID != body.Task.ID), "retry created a different replication task")
		task = body.Task
	}
	testkit.Requiref(t, !(task.SourceReplicaID == "" || task.TargetNodeID != updater.MachineID || task.TargetRuntimeID != updater.RuntimeID || task.TargetClusterNodeName != updater.ClusterNodeName), "task identities were not resolved: %+v", task)
	queued := testkit.Must(stateStore.ListNodeUpdateTasks(app.TenantID, false, updater.ID, model.NodeUpdateTaskStatusPending))(t)
	testkit.Requiref(t, !(len(queued) != 1 || queued[0].Type != model.NodeUpdateTaskTypeReplicateAppImage), "expected executable node task, got %+v", queued)
	testkit.Require(t, !(queued[0].Payload["replication_task_id"] != task.ID || queued[0].Payload["digest"] != image.CanonicalDigest), "node task is not bound to this transfer and immutable digest")
	request := map[string]string{"image_id": image.ID, "target_cluster_node_name": updater.ClusterNodeName}
	if response := performJSONRequest(t, server, http.MethodPost, "/v1/image-replication-tasks", readKey, request); response.Code != http.StatusForbidden {
		t.Fatalf("read-only key can dispatch node work: %d", response.Code)
	}
	for _, invalid := range []map[string]string{
		{"image_id": image.ID},
		{"image_id": image.ID, "target_cluster_node_name": updater.ClusterNodeName, "target_runtime_id": "different-runtime"},
		{"image_id": image.ID, "target_cluster_node_name": updater.ClusterNodeName, "app_id": "different-app"},
		{"image_id": image.ID, "target_cluster_node_name": updater.ClusterNodeName, "source_cache_endpoint": "http://unreported-source.example:5000"},
	} {
		if response := performJSONRequest(t, server, http.MethodPost, "/v1/image-replication-tasks", deployKey, invalid); response.Code < 400 {
			t.Fatalf("invalid transfer accepted: %+v", invalid)
		}
	}
}

func ptrTime(value time.Time) *time.Time { return &value }
