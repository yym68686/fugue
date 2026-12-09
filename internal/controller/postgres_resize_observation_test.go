package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestObserveManagedPostgresResizeUsesActualContainerResources(t *testing.T) {
	var pod kubeResizePod
	if err := json.Unmarshal([]byte(`{
		"metadata":{"namespace":"tenant-a","name":"database-1","uid":"pod-uid","resourceVersion":"42","generation":7,"labels":{"cnpg.io/cluster":"database"},"ownerReferences":[{"apiVersion":"postgresql.cnpg.io/v1","kind":"Cluster","name":"database","uid":"cluster-uid","controller":true}]},
		"spec":{"nodeName":"worker-a","resources":{"requests":{"cpu":"200m"}},"initContainers":[{"name":"bootstrap-controller","resources":{"requests":{"cpu":"100m","memory":"512Mi"}}}],"containers":[{"name":"postgres","resources":{"requests":{"cpu":"100m","memory":"512Mi"},"limits":{"cpu":"500m","memory":"1Gi"}},"resizePolicy":[{"resourceName":"cpu","restartPolicy":"NotRequired"},{"resourceName":"memory","restartPolicy":"NotRequired"}]}]},
		"status":{"observedGeneration":7,"phase":"Running","conditions":[{"type":"Ready","status":"True"},{"type":"PodResizePending","status":"True","reason":"Deferred","message":"waiting for node capacity"}],"containerStatuses":[{"name":"postgres","ready":true,"restartCount":0,"state":{"running":{"startedAt":"2026-07-28T00:00:00Z"}},"resources":{"requests":{"cpu":"150m","memory":"512Mi"},"limits":{"cpu":"500m","memory":"1Gi"}}}]}
	}`), &pod); err != nil {
		t.Fatalf("decode pod: %v", err)
	}

	got, err := observeManagedPostgresResize(pod, managedPostgresMainContainerName)
	mustNoErr(t, err)
	testkit.Requiref(t, !(got.PodUID != "pod-uid" || got.ResourceVersion != "42" || got.Generation != 7 || got.ObservedGeneration != 7), "unexpected pod identity observation: %+v", got)
	testkit.Requiref(t, !(!got.PodReady || !got.ContainerReady || got.RestartCount != 0), "unexpected readiness observation: %+v", got)
	testkit.Requiref(t, !(got.ContainerStartedAt != "2026-07-28T00:00:00Z" || got.Labels[cloudNativePGClusterLabel] != "database" ||
		len(got.OwnerReferences) != 1 || got.OwnerReferences[0].UID != "cluster-uid"), "expected immutable identity evidence, got %+v", got)
	testkit.Requiref(t, got.DesiredResources.Requests["cpu"] == "100m", "expected desired CPU from pod spec, got %+v", got.DesiredResources)
	if got.ActualResources == nil || got.ActualResources.Requests["cpu"] != "150m" {
		t.Fatalf("expected actual CPU from container status, got %+v", got.ActualResources)
	}
	if len(got.Conditions) != 1 || got.Conditions[0].Reason != "Deferred" {
		t.Fatalf("expected Deferred resize condition, got %+v", got.Conditions)
	}
	if len(got.ResizePolicy) != 2 || got.ResizePolicy[0].RestartPolicy != "NotRequired" {
		t.Fatalf("unexpected resize policy: %+v", got.ResizePolicy)
	}
	if len(got.Containers) != 1 || len(got.InitContainers) != 1 || got.InitContainers[0].Name != "bootstrap-controller" {
		t.Fatalf("expected complete Pod resource layout, got containers=%+v init=%+v", got.Containers, got.InitContainers)
	}
	if got.PodResources == nil || got.PodResources.Requests["cpu"] != "200m" {
		t.Fatalf("expected Pod-level resources, got %+v", got.PodResources)
	}
}

func TestObserveManagedPostgresResizeRejectsMissingContainerStatus(t *testing.T) {
	pod := kubeResizePod{}
	pod.Metadata.Name = "database-1"
	pod.Spec.Containers = []kubeResizeContainerSpec{{Name: managedPostgresMainContainerName}}
	if _, err := observeManagedPostgresResize(pod, managedPostgresMainContainerName); err == nil {
		t.Fatal("expected missing container status to fail closed")
	}
}

func TestGetPodResizeStateReadsTheOrdinaryPodResource(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Requiref(t, !(r.Method != http.MethodGet || r.URL.Path != "/api/v1/namespaces/tenant-a/pods/database-1"), "unexpected Kubernetes request %s %s", r.Method, r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"metadata":{"namespace":"tenant-a","name":"database-1"}}`))
	}))
	t.Cleanup(server.Close)

	client := &kubeClient{
		client:      server.Client(),
		baseURL:     server.URL,
		bearerToken: "test",
		namespace:   "tenant-a",
	}
	pod, found, err := client.getPodResizeState(context.Background(), "tenant-a", "database-1")
	mustNoErr(t, err)
	testkit.Requiref(t, !(!found || pod.Metadata.Name != "database-1"), "unexpected pod response found=%t pod=%+v", found, pod)
}

func TestPatchPodContainerResourcesUsesResizeSubresource(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Requiref(t, !(r.Method != http.MethodPatch || r.URL.Path != "/api/v1/namespaces/tenant-a/pods/database-1/resize"), "unexpected Kubernetes request %s %s", r.Method, r.URL.Path)
		if got := r.Header.Get("Content-Type"); got != kubeStrategicMergePatchContentType {
			t.Fatalf("unexpected content type %q", got)
		}
		var patch kubeResizePodPatch
		mustNoErr(t, json.NewDecoder(r.Body).Decode(&patch))
		testkit.Requiref(t, patch.Metadata.ResourceVersion == "42", "expected resourceVersion guard, got %+v", patch.Metadata)
		if len(patch.Spec.Containers) != 1 || patch.Spec.Containers[0].Name != managedPostgresMainContainerName {
			t.Fatalf("unexpected resize containers: %+v", patch.Spec.Containers)
		}
		resources := patch.Spec.Containers[0].Resources
		testkit.Requiref(t, !(resources.Requests["cpu"] != "150m" || resources.Requests["ephemeral-storage"] != "2Gi" || resources.Limits["memory"] != "1Gi"), "unexpected resize resources: %+v", resources)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"metadata":{"namespace":"tenant-a","name":"database-1","uid":"pod-uid","resourceVersion":"43","generation":8},"spec":{"containers":[{"name":"postgres","resources":{"requests":{"cpu":"150m","memory":"512Mi","ephemeral-storage":"2Gi"},"limits":{"cpu":"500m","memory":"1Gi"}}}]}}`))
	}))
	t.Cleanup(server.Close)

	client := &kubeClient{
		client:      server.Client(),
		baseURL:     server.URL,
		bearerToken: "test",
		namespace:   "tenant-a",
	}
	pod, err := client.patchPodContainerResources(
		context.Background(),
		"tenant-a",
		"database-1",
		"pod-uid",
		"42",
		managedPostgresMainContainerName,
		kubeResourceRequirements{
			Requests: map[string]string{"cpu": "100m", "memory": "512Mi", "ephemeral-storage": "2Gi"},
			Limits:   map[string]string{"cpu": "500m", "memory": "1Gi"},
		},
		kubeResourceRequirements{
			Requests: map[string]string{"cpu": "150m", "memory": "512Mi"},
		},
	)
	mustNoErr(t, err)
	testkit.Requiref(t, !(pod.Metadata.ResourceVersion != "43" || pod.Metadata.Generation != 8), "unexpected resized pod response: %+v", pod.Metadata)
}

func TestPatchPodContainerResourcesFailsClosed(t *testing.T) {
	t.Run("invalid resource is rejected before transport", func(t *testing.T) {
		client := &kubeClient{}
		_, err := client.patchPodContainerResources(
			context.Background(),
			"tenant-a",
			"database-1",
			"pod-uid",
			"42",
			managedPostgresMainContainerName,
			kubeResourceRequirements{},
			kubeResourceRequirements{Requests: map[string]string{"ephemeral-storage": "1Gi"}},
		)
		testkit.Require(t, err != nil, "expected unsupported resource to fail closed")
	})

	t.Run("stale observation reports conflict", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "conflict", http.StatusConflict)
		}))
		t.Cleanup(server.Close)
		client := &kubeClient{client: server.Client(), baseURL: server.URL, bearerToken: "test", namespace: "tenant-a"}
		_, err := client.patchPodContainerResources(
			context.Background(),
			"tenant-a",
			"database-1",
			"pod-uid",
			"42",
			managedPostgresMainContainerName,
			kubeResourceRequirements{},
			kubeResourceRequirements{Requests: map[string]string{"cpu": "150m"}},
		)
		testkit.Requiref(t, errors.Is(err, errKubeConflict), "expected Kubernetes conflict, got %v", err)
	})
}
