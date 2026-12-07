package controller

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"fugue/internal/runtime"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func TestFormatKubeTimestampUsesMicrosecondPrecision(t *testing.T) {
	value := time.Date(2026, time.March, 24, 12, 34, 56, 123456789, time.UTC)

	formatted := formatKubeTimestamp(value)
	expected := "2026-03-24T12:34:56.123456Z"
	if formatted != expected {
		t.Fatalf("expected %q, got %q", expected, formatted)
	}

	parsed, err := time.Parse("2006-01-02T15:04:05.000000Z07:00", formatted)
	if err != nil {
		t.Fatalf("parse formatted timestamp: %v", err)
	}
	if !parsed.UTC().Equal(time.Date(2026, time.March, 24, 12, 34, 56, 123456000, time.UTC)) {
		t.Fatalf("unexpected parsed time: %s", parsed.UTC().Format(time.RFC3339Nano))
	}
}

func TestKubePodUnmarshalCapturesEvictionIdentityWithoutChangingFixtureShape(t *testing.T) {
	var pod kubePod
	if err := json.Unmarshal([]byte(`{
		"metadata": {
			"name": "app-demo-rs-abc",
			"uid": "pod-uid",
			"creationTimestamp": "2026-07-23T09:40:57Z",
			"ownerReferences": [{"apiVersion":"apps/v1","kind":"ReplicaSet","name":"app-demo-rs","uid":"rs-uid","controller":true}]
		},
		"status": {
			"phase": "Failed",
			"reason": "Evicted",
			"startTime": "2026-07-23T09:46:42Z",
			"conditions": [{"type":"DisruptionTarget","status":"True","lastTransitionTime":"2026-07-23T09:54:34Z"}]
		}
	}`), &pod); err != nil {
		t.Fatalf("unmarshal pod: %v", err)
	}
	if pod.Metadata.Name != "app-demo-rs-abc" || pod.ObservedUID != "pod-uid" || pod.ObservedStartTime.IsZero() {
		t.Fatalf("expected pod identity and start time, got %+v", pod)
	}
	if len(pod.ObservedOwnerReferences) != 1 || pod.ObservedOwnerReferences[0].Kind != "ReplicaSet" || !pod.ObservedOwnerReferences[0].Controller {
		t.Fatalf("expected ReplicaSet owner identity, got %+v", pod.ObservedOwnerReferences)
	}
	if len(pod.Status.Conditions) != 1 || pod.Status.Conditions[0].LastTransitionTime.IsZero() {
		t.Fatalf("expected disruption transition timestamp, got %+v", pod.Status.Conditions)
	}
}

func TestGetPodIPReadsStatusPodIP(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Fatalf("unexpected request method %s", r.Method)
		}
		if r.URL.Path != "/api/v1/namespaces/tenant-a/pods/target" {
			t.Fatalf("unexpected request path %s", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"status":{"podIP":"10.42.6.74"}}`))
	}))
	defer server.Close()

	client := &kubeClient{
		client:      server.Client(),
		baseURL:     server.URL,
		bearerToken: "token",
		namespace:   "tenant-a",
	}
	ip, found, err := client.getPodIP(context.Background(), "tenant-a", "target")
	if err != nil {
		t.Fatalf("get pod IP: %v", err)
	}
	if !found {
		t.Fatal("expected pod to be found")
	}
	if ip != "10.42.6.74" {
		t.Fatalf("expected target pod IP, got %q", ip)
	}
}

func TestPatchManagedAppStatusIncludesZeroReplicaCounts(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPatch {
			t.Fatalf("unexpected request method %s", r.Method)
		}
		if r.URL.Path != "/apis/fugue.pro/v1alpha1/namespaces/tenant-a/managedapps/app-demo/status" {
			t.Fatalf("unexpected request path %s", r.URL.Path)
		}
		if got := r.Header.Get("Content-Type"); got != "application/merge-patch+json" {
			t.Fatalf("unexpected content type %q", got)
		}

		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode status patch: %v", err)
		}
		status, ok := body["status"].(map[string]any)
		if !ok {
			t.Fatalf("expected status object, got %#v", body["status"])
		}
		for _, field := range []string{"readyReplicas", "desiredReplicas"} {
			value, found := status[field]
			if !found {
				t.Fatalf("expected zero-valued %s to be present in merge patch: %#v", field, status)
			}
			if value != float64(0) {
				t.Fatalf("expected %s=0, got %#v", field, value)
			}
		}
		for _, field := range []string{
			"currentReleaseKey",
			"currentReleaseStartedAt",
			"currentReleaseReadyAt",
			"pendingReleaseKey",
			"pendingReleaseStartedAt",
		} {
			value, found := status[field]
			if !found {
				t.Fatalf("expected empty %s to be present in merge patch: %#v", field, status)
			}
			if value != "" {
				t.Fatalf("expected %s to be empty, got %#v", field, value)
			}
		}
		for _, field := range []string{"backingServices", "conditions"} {
			value, found := status[field]
			if !found {
				t.Fatalf("expected nil %s to be present in merge patch: %#v", field, status)
			}
			if value != nil {
				t.Fatalf("expected %s to be null, got %#v", field, value)
			}
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	defer server.Close()

	client := &kubeClient{
		client:      server.Client(),
		baseURL:     server.URL,
		bearerToken: "token",
		namespace:   "tenant-a",
	}
	if err := client.patchManagedAppStatus(context.Background(), "tenant-a", "app-demo", runtime.ManagedAppStatus{}); err != nil {
		t.Fatalf("patch managed app status: %v", err)
	}
}

func TestManagedAppNoopApplyAndSpecReplaceAreSkipped(t *testing.T) {
	t.Parallel()

	object := map[string]any{
		"apiVersion": runtime.ManagedAppAPIVersion,
		"kind":       runtime.ManagedAppKind,
		"metadata": map[string]any{
			"name":      "app-demo",
			"namespace": "tenant-demo",
		},
		"spec": map[string]any{
			"appID":    "app_demo",
			"tenantID": "tenant_demo",
			"name":     "demo",
			"appSpec": map[string]any{
				"image":    "registry.example/demo:current",
				"replicas": float64(1),
			},
		},
	}
	var getCount int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Fatalf("no-op managed app write must be skipped, got %s %s", r.Method, r.URL.Path)
		}
		getCount++
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(object)
	}))
	defer server.Close()

	client := &kubeClient{client: server.Client(), baseURL: server.URL, namespace: "tenant-demo"}
	if err := client.applyObjects(context.Background(), []map[string]any{object}); err != nil {
		t.Fatalf("apply managed app: %v", err)
	}
	if err := client.replaceObjectSpec(context.Background(), object); err != nil {
		t.Fatalf("replace managed app spec: %v", err)
	}
	if getCount != 2 {
		t.Fatalf("expected two read-before-write checks, got %d", getCount)
	}
}

func TestCloudNativePGWriteHoldDoesNotSkipManagedAppSpecChange(t *testing.T) {
	t.Parallel()

	desired := map[string]any{
		"apiVersion": runtime.ManagedAppAPIVersion,
		"kind":       runtime.ManagedAppKind,
		"metadata":   map[string]any{"name": "app-demo", "namespace": "tenant-demo"},
		"spec": map[string]any{
			"appID":    "app_demo",
			"tenantID": "tenant_demo",
			"name":     "demo",
			"appSpec":  map[string]any{"replicas": float64(0)},
		},
	}
	current := map[string]any{
		"apiVersion": runtime.ManagedAppAPIVersion,
		"kind":       runtime.ManagedAppKind,
		"metadata":   map[string]any{"name": "app-demo", "namespace": "tenant-demo"},
		"spec": map[string]any{
			"appID":    "app_demo",
			"tenantID": "tenant_demo",
			"name":     "demo",
			"appSpec":  map[string]any{"replicas": float64(1)},
		},
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(current)
	}))
	defer server.Close()
	client := &kubeClient{client: server.Client(), baseURL: server.URL, namespace: "tenant-demo"}

	_, skip, err := client.shouldSkipApply(
		withSkipExistingCloudNativePGWrites(context.Background()),
		managedAppAPIPath("tenant-demo", "app-demo"),
		desired,
	)
	if err != nil {
		t.Fatalf("check managed app write: %v", err)
	}
	if skip {
		t.Fatal("CloudNativePG write hold must not suppress a ManagedApp spec change")
	}
}

func TestApplyObjectsAppliesSamePhaseConcurrently(t *testing.T) {
	t.Parallel()

	entered := make(chan string, 2)
	release := make(chan struct{})
	var releaseOnce sync.Once
	closeRelease := func() {
		releaseOnce.Do(func() {
			close(release)
		})
	}
	defer closeRelease()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPatch {
			t.Fatalf("unexpected request method %s", r.Method)
		}
		switch r.URL.Path {
		case "/api/v1/namespaces/tenant-demo":
			_, _ = w.Write([]byte(`{}`))
		case "/api/v1/namespaces/tenant-demo/secrets/one", "/api/v1/namespaces/tenant-demo/secrets/two":
			entered <- r.URL.Path
			select {
			case <-release:
			case <-r.Context().Done():
			}
			_, _ = w.Write([]byte(`{}`))
		default:
			t.Fatalf("unexpected request path %s", r.URL.Path)
		}
	}))
	defer server.Close()

	client := &kubeClient{
		client:           server.Client(),
		baseURL:          server.URL,
		bearerToken:      "token",
		namespace:        "tenant-demo",
		applyConcurrency: 2,
	}
	objects := []map[string]any{
		{
			"apiVersion": "v1",
			"kind":       "Namespace",
			"metadata": map[string]any{
				"name": "tenant-demo",
			},
		},
		{
			"apiVersion": "v1",
			"kind":       "Secret",
			"metadata": map[string]any{
				"name":      "one",
				"namespace": "tenant-demo",
			},
		},
		{
			"apiVersion": "v1",
			"kind":       "Secret",
			"metadata": map[string]any{
				"name":      "two",
				"namespace": "tenant-demo",
			},
		},
	}

	done := make(chan error, 1)
	go func() {
		done <- client.applyObjects(context.Background(), objects)
	}()

	for range 2 {
		select {
		case <-entered:
		case <-time.After(time.Second):
			closeRelease()
			t.Fatal("expected both same-phase secret applies to start before either was released")
		}
	}
	closeRelease()

	if err := <-done; err != nil {
		t.Fatalf("apply objects: %v", err)
	}
}

func TestApplyObjectClearsRollingUpdateWhenApplyingRecreate(t *testing.T) {
	t.Parallel()

	var payload map[string]any
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.Method != http.MethodPatch || req.URL.Path != "/apis/apps/v1/namespaces/tenant-demo/deployments/app-demo" {
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.Path)
		}
		if got := req.Header.Get("Content-Type"); got != "application/apply-patch+yaml" {
			t.Fatalf("expected apply patch content type, got %q", got)
		}
		if err := json.NewDecoder(req.Body).Decode(&payload); err != nil {
			t.Fatalf("decode apply payload: %v", err)
		}
		return okJSONResponse(`{}`), nil
	})
	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
		namespace:   "tenant-demo",
	}
	object := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   map[string]any{"name": "app-demo", "namespace": "tenant-demo"},
		"spec": map[string]any{
			"replicas": 1,
			"strategy": map[string]any{"type": "Recreate"},
		},
	}
	if err := client.applyObject(context.Background(), object, nil); err != nil {
		t.Fatalf("apply Recreate deployment: %v", err)
	}
	strategy, ok := payload["spec"].(map[string]any)["strategy"].(map[string]any)
	if !ok {
		t.Fatalf("expected strategy in apply payload: %#v", payload)
	}
	if value, exists := strategy["rollingUpdate"]; !exists || value != nil {
		t.Fatalf("Recreate apply must explicitly clear rollingUpdate, got %#v", strategy)
	}
}

func TestApplyObjectsAppliesRoleBeforeRoleBinding(t *testing.T) {
	t.Parallel()

	roleApplied := false
	var requests []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPatch {
			t.Fatalf("unexpected request method %s", r.Method)
		}
		requests = append(requests, r.URL.Path)
		switch r.URL.Path {
		case "/apis/rbac.authorization.k8s.io/v1/namespaces/tenant-demo/roles/app-demo-drain-events":
			roleApplied = true
			_, _ = w.Write([]byte(`{}`))
		case "/apis/rbac.authorization.k8s.io/v1/namespaces/tenant-demo/rolebindings/app-demo-drain-events":
			if !roleApplied {
				http.Error(w, `{"kind":"Status","status":"Failure","reason":"NotFound"}`, http.StatusNotFound)
				return
			}
			_, _ = w.Write([]byte(`{}`))
		default:
			t.Fatalf("unexpected request path %s", r.URL.Path)
		}
	}))
	defer server.Close()

	client := &kubeClient{
		client:           server.Client(),
		baseURL:          server.URL,
		bearerToken:      "token",
		namespace:        "tenant-demo",
		applyConcurrency: 2,
	}
	objects := []map[string]any{
		{
			"apiVersion": "rbac.authorization.k8s.io/v1",
			"kind":       "RoleBinding",
			"metadata": map[string]any{
				"name":      "app-demo-drain-events",
				"namespace": "tenant-demo",
			},
			"roleRef": map[string]any{
				"apiGroup": "rbac.authorization.k8s.io",
				"kind":     "Role",
				"name":     "app-demo-drain-events",
			},
			"subjects": []map[string]any{
				{"kind": "ServiceAccount", "name": "default", "namespace": "tenant-demo"},
			},
		},
		{
			"apiVersion": "rbac.authorization.k8s.io/v1",
			"kind":       "Role",
			"metadata": map[string]any{
				"name":      "app-demo-drain-events",
				"namespace": "tenant-demo",
			},
			"rules": []map[string]any{
				{"apiGroups": []string{""}, "resources": []string{"events"}, "verbs": []string{"create", "patch", "update"}},
			},
		},
	}

	if err := client.applyObjects(context.Background(), objects); err != nil {
		t.Fatalf("apply objects: %v", err)
	}
	expected := []string{
		"/apis/rbac.authorization.k8s.io/v1/namespaces/tenant-demo/roles/app-demo-drain-events",
		"/apis/rbac.authorization.k8s.io/v1/namespaces/tenant-demo/rolebindings/app-demo-drain-events",
	}
	if strings.Join(requests, "\n") != strings.Join(expected, "\n") {
		t.Fatalf("expected request sequence %v, got %v", expected, requests)
	}
}

func TestReplaceObjectSpecsByKindUsesExactJSONPatch(t *testing.T) {
	t.Parallel()

	var patch []map[string]any
	var requests []string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req.Method+" "+req.URL.Path)
		if req.URL.Path != "/apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres" {
			t.Fatalf("unexpected request path %s", req.URL.Path)
		}
		switch req.Method {
		case http.MethodGet:
			return &http.Response{
				StatusCode: http.StatusOK,
				Body: io.NopCloser(strings.NewReader(`{
					"apiVersion":"postgresql.cnpg.io/v1",
					"kind":"Cluster",
					"metadata":{"name":"demo-postgres","namespace":"tenant-demo"},
					"spec":{"instances":2,"minSyncReplicas":0,"maxSyncReplicas":0}
				}`)),
				Header: make(http.Header),
			}, nil
		case http.MethodPatch:
			if got := req.Header.Get("Content-Type"); got != "application/json-patch+json" {
				t.Fatalf("expected json patch content type, got %q", got)
			}
			if err := json.NewDecoder(req.Body).Decode(&patch); err != nil {
				t.Fatalf("decode spec patch: %v", err)
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{}`)),
				Header:     make(http.Header),
			}, nil
		default:
			t.Fatalf("unexpected request method %s", req.Method)
			return nil, nil
		}
	})

	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
		namespace:   "tenant-demo",
	}
	objects := []map[string]any{
		{
			"apiVersion": "v1",
			"kind":       "Namespace",
			"metadata": map[string]any{
				"name": "tenant-demo",
			},
		},
		{
			"apiVersion": "postgresql.cnpg.io/v1",
			"kind":       "Cluster",
			"metadata": map[string]any{
				"name": "demo-postgres",
			},
			"spec": map[string]any{
				"instances":       1,
				"minSyncReplicas": 0,
				"maxSyncReplicas": 0,
			},
		},
	}

	if err := client.replaceObjectSpecsByKind(context.Background(), objects, "postgresql.cnpg.io/v1", "Cluster"); err != nil {
		t.Fatalf("replace object specs by kind: %v", err)
	}
	expectedRequests := []string{
		"GET /apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres",
		"PATCH /apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres",
	}
	if strings.Join(requests, "\n") != strings.Join(expectedRequests, "\n") {
		t.Fatalf("expected request sequence %v, got %v", expectedRequests, requests)
	}
	if len(patch) != 1 {
		t.Fatalf("expected one patch operation, got %#v", patch)
	}
	if patch[0]["op"] != "replace" || patch[0]["path"] != "/spec" {
		t.Fatalf("expected replace /spec patch, got %#v", patch)
	}
	value, ok := patch[0]["value"].(map[string]any)
	if !ok {
		t.Fatalf("expected spec map value, got %#v", patch[0]["value"])
	}
	if got := value["instances"]; got != float64(1) {
		t.Fatalf("expected instances 1, got %#v", got)
	}
}

func TestApplyObjectSkipsNoopCloudNativePGCluster(t *testing.T) {
	t.Parallel()

	var requests []string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req.Method+" "+req.URL.Path)
		if req.Method != http.MethodGet {
			t.Fatalf("expected only GET request, got %s %s", req.Method, req.URL.Path)
		}
		if req.URL.Path != "/apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres" {
			t.Fatalf("unexpected request path %s", req.URL.Path)
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Body: io.NopCloser(strings.NewReader(`{
				"apiVersion":"postgresql.cnpg.io/v1",
				"kind":"Cluster",
				"metadata":{
					"name":"demo-postgres",
					"namespace":"tenant-demo",
					"labels":{"app.kubernetes.io/managed-by":"fugue","extra":"kept"}
				},
				"spec":{
					"instances":1,
					"minSyncReplicas":0,
					"maxSyncReplicas":0,
					"bootstrap":{"initdb":{"database":"demo","owner":"demo_user","secret":{"name":"demo-secret"},"encoding":"UTF8","localeCollate":"C","localeCType":"C"}},
					"storage":{"size":"1Gi","resizeInUseVolumes":true},
					"resources":{"requests":{"cpu":"500m","memory":"1Gi"},"limits":{"cpu":"500m","memory":"1Gi"}},
					"affinity":{"nodeAffinity":{"requiredDuringSchedulingIgnoredDuringExecution":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"fugue.io/runtime-id","operator":"In","values":["runtime-demo"]}]}]}},"podAntiAffinityType":"preferred"}
				}
			}`)),
			Header: make(http.Header),
		}, nil
	})

	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
		namespace:   "tenant-demo",
	}
	obj := map[string]any{
		"apiVersion": "postgresql.cnpg.io/v1",
		"kind":       "Cluster",
		"metadata": map[string]any{
			"name":      "demo-postgres",
			"namespace": "tenant-demo",
			"labels": map[string]string{
				"app.kubernetes.io/managed-by": "fugue",
			},
		},
		"spec": map[string]any{
			"instances":       1,
			"minSyncReplicas": 0,
			"maxSyncReplicas": 0,
			"bootstrap": map[string]any{
				"initdb": map[string]any{
					"database": "demo",
					"owner":    "demo_user",
					"secret": map[string]any{
						"name": "demo-secret",
					},
				},
			},
			"storage": map[string]any{
				"size": "1Gi",
			},
			"resources": map[string]any{
				"requests": map[string]string{
					"cpu":    "500m",
					"memory": "1024Mi",
				},
				"limits": map[string]string{
					"cpu":    "500m",
					"memory": "1024Mi",
				},
			},
			"affinity": map[string]any{
				"nodeAffinity": map[string]any{
					"requiredDuringSchedulingIgnoredDuringExecution": map[string]any{
						"nodeSelectorTerms": []map[string]any{
							{
								"matchExpressions": []map[string]any{
									{
										"key":      "fugue.io/runtime-id",
										"operator": "In",
										"values":   []string{"runtime-demo"},
									},
								},
							},
						},
					},
				},
			},
		},
	}

	if err := client.applyObject(context.Background(), obj, nil); err != nil {
		t.Fatalf("apply object: %v", err)
	}
	expected := []string{"GET /apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres"}
	if strings.Join(requests, "\n") != strings.Join(expected, "\n") {
		t.Fatalf("expected request sequence %v, got %v", expected, requests)
	}
	if summary := client.writeStats.summary(); !strings.Contains(summary, "apply_skipped_noop[postgresql.cnpg.io/v1/Cluster]=1") {
		t.Fatalf("expected no-op skip in write summary, got %q", summary)
	}
}

func TestReplaceObjectSpecsByKindSkipsNoopCloudNativePGCluster(t *testing.T) {
	t.Parallel()

	var requests []string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req.Method+" "+req.URL.Path)
		if req.Method != http.MethodGet {
			t.Fatalf("expected only GET request, got %s %s", req.Method, req.URL.Path)
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Body: io.NopCloser(strings.NewReader(`{
				"apiVersion":"postgresql.cnpg.io/v1",
				"kind":"Cluster",
				"metadata":{"name":"demo-postgres","namespace":"tenant-demo"},
				"spec":{
					"instances":1,
					"minSyncReplicas":0,
					"maxSyncReplicas":0,
					"bootstrap":{"initdb":{"database":"demo","owner":"demo_user","secret":{"name":"demo-secret"},"encoding":"UTF8","localeCollate":"C","localeCType":"C"}},
					"storage":{"size":"1Gi","resizeInUseVolumes":true},
					"resources":{"requests":{"cpu":"500m","memory":"1Gi"},"limits":{"cpu":"500m","memory":"1Gi"}},
					"affinity":{"nodeAffinity":{"requiredDuringSchedulingIgnoredDuringExecution":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"fugue.io/runtime-id","operator":"In","values":["runtime-demo"]}]}]}},"podAntiAffinityType":"preferred"}
				}
			}`)),
			Header: make(http.Header),
		}, nil
	})

	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
		namespace:   "tenant-demo",
	}
	objects := []map[string]any{{
		"apiVersion": "postgresql.cnpg.io/v1",
		"kind":       "Cluster",
		"metadata": map[string]any{
			"name": "demo-postgres",
		},
		"spec": map[string]any{
			"instances":       1,
			"minSyncReplicas": 0,
			"maxSyncReplicas": 0,
			"bootstrap": map[string]any{
				"initdb": map[string]any{
					"database": "demo",
					"owner":    "demo_user",
					"secret": map[string]any{
						"name": "demo-secret",
					},
				},
			},
			"storage": map[string]any{
				"size": "1Gi",
			},
			"resources": map[string]any{
				"requests": map[string]string{
					"cpu":    "500m",
					"memory": "1024Mi",
				},
				"limits": map[string]string{
					"cpu":    "500m",
					"memory": "1024Mi",
				},
			},
			"affinity": map[string]any{
				"nodeAffinity": map[string]any{
					"requiredDuringSchedulingIgnoredDuringExecution": map[string]any{
						"nodeSelectorTerms": []map[string]any{
							{
								"matchExpressions": []map[string]any{
									{
										"key":      "fugue.io/runtime-id",
										"operator": "In",
										"values":   []string{"runtime-demo"},
									},
								},
							},
						},
					},
				},
			},
		},
	}}

	if err := client.replaceObjectSpecsByKind(context.Background(), objects, "postgresql.cnpg.io/v1", "Cluster"); err != nil {
		t.Fatalf("replace object specs by kind: %v", err)
	}
	expected := []string{"GET /apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres"}
	if strings.Join(requests, "\n") != strings.Join(expected, "\n") {
		t.Fatalf("expected request sequence %v, got %v", expected, requests)
	}
	if summary := client.writeStats.summary(); !strings.Contains(summary, "replace_spec_skipped_noop[postgresql.cnpg.io/v1/Cluster]=1") {
		t.Fatalf("expected no-op replace skip in write summary, got %q", summary)
	}
}

func TestApplyObjectSkipsExistingCloudNativePGClusterWhenContextRequestsIt(t *testing.T) {
	t.Parallel()

	var requests []string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req.Method+" "+req.URL.Path)
		if req.Method != http.MethodGet {
			t.Fatalf("expected only GET request, got %s %s", req.Method, req.URL.Path)
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Body: io.NopCloser(strings.NewReader(`{
				"apiVersion":"postgresql.cnpg.io/v1",
				"kind":"Cluster",
				"metadata":{"name":"demo-postgres","namespace":"tenant-demo"},
				"spec":{"instances":1}
			}`)),
			Header: make(http.Header),
		}, nil
	})

	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
		namespace:   "tenant-demo",
	}
	obj := map[string]any{
		"apiVersion": "postgresql.cnpg.io/v1",
		"kind":       "Cluster",
		"metadata": map[string]any{
			"name": "demo-postgres",
		},
		"spec": map[string]any{
			"instances": 2,
		},
	}

	ctx := withSkipExistingCloudNativePGWrites(context.Background())
	if err := client.applyObject(ctx, obj, nil); err != nil {
		t.Fatalf("apply object: %v", err)
	}
	expected := []string{"GET /apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres"}
	if strings.Join(requests, "\n") != strings.Join(expected, "\n") {
		t.Fatalf("expected request sequence %v, got %v", expected, requests)
	}
	if summary := client.writeStats.summary(); !strings.Contains(summary, "apply_skipped_existing[postgresql.cnpg.io/v1/Cluster]=1") {
		t.Fatalf("expected existing skip in write summary, got %q", summary)
	}
}

func TestReplaceObjectSpecsByKindSkipsExistingCloudNativePGClusterWhenContextRequestsIt(t *testing.T) {
	t.Parallel()

	var requests []string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req.Method+" "+req.URL.Path)
		if req.Method != http.MethodGet {
			t.Fatalf("expected only GET request, got %s %s", req.Method, req.URL.Path)
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Body: io.NopCloser(strings.NewReader(`{
				"apiVersion":"postgresql.cnpg.io/v1",
				"kind":"Cluster",
				"metadata":{"name":"demo-postgres","namespace":"tenant-demo"},
				"spec":{"instances":1}
			}`)),
			Header: make(http.Header),
		}, nil
	})

	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
		namespace:   "tenant-demo",
	}
	objects := []map[string]any{{
		"apiVersion": "postgresql.cnpg.io/v1",
		"kind":       "Cluster",
		"metadata": map[string]any{
			"name": "demo-postgres",
		},
		"spec": map[string]any{
			"instances": 2,
		},
	}}

	ctx := withSkipExistingCloudNativePGWrites(context.Background())
	if err := client.replaceObjectSpecsByKind(ctx, objects, "postgresql.cnpg.io/v1", "Cluster"); err != nil {
		t.Fatalf("replace object specs by kind: %v", err)
	}
	expected := []string{"GET /apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres"}
	if strings.Join(requests, "\n") != strings.Join(expected, "\n") {
		t.Fatalf("expected request sequence %v, got %v", expected, requests)
	}
	if summary := client.writeStats.summary(); !strings.Contains(summary, "replace_spec_skipped_existing[postgresql.cnpg.io/v1/Cluster]=1") {
		t.Fatalf("expected existing replace skip in write summary, got %q", summary)
	}
}

func TestReconcileCloudNativePGManagedRolesPatchesExistingClusterWhenSpecWritesAreSkipped(t *testing.T) {
	t.Parallel()

	var requests []string
	var patch map[string]any
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req.Method+" "+req.URL.Path)
		if req.URL.Path != "/apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres" {
			t.Fatalf("unexpected request path %s", req.URL.Path)
		}
		switch req.Method {
		case http.MethodGet:
			return &http.Response{
				StatusCode: http.StatusOK,
				Body: io.NopCloser(strings.NewReader(`{
					"apiVersion":"postgresql.cnpg.io/v1",
					"kind":"Cluster",
					"metadata":{"name":"demo-postgres","namespace":"tenant-demo"},
					"spec":{
						"instances":1,
						"managed":{
							"roles":[
								{"name":"reporting","ensure":"present","login":true,"passwordSecret":{"name":"reporting-secret"}},
								{"name":"demo_user","ensure":"present","login":true,"passwordSecret":{"name":"old-secret"}}
							]
						}
					}
				}`)),
				Header: make(http.Header),
			}, nil
		case http.MethodPatch:
			if got := req.Header.Get("Content-Type"); got != "application/merge-patch+json" {
				t.Fatalf("expected merge patch content type, got %q", got)
			}
			if err := json.NewDecoder(req.Body).Decode(&patch); err != nil {
				t.Fatalf("decode patch body: %v", err)
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{}`)),
				Header:     make(http.Header),
			}, nil
		default:
			t.Fatalf("unexpected request method %s", req.Method)
		}
		return nil, nil
	})

	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
		namespace:   "tenant-demo",
	}
	objects := []map[string]any{{
		"apiVersion": "postgresql.cnpg.io/v1",
		"kind":       "Cluster",
		"metadata": map[string]any{
			"name": "demo-postgres",
		},
		"spec": map[string]any{
			"instances": 2,
			"managed": map[string]any{
				"roles": []map[string]any{{
					"name":            "demo_user",
					"ensure":          "present",
					"login":           true,
					"superuser":       false,
					"createdb":        false,
					"createrole":      false,
					"inherit":         true,
					"replication":     false,
					"bypassrls":       false,
					"connectionLimit": -1,
					"passwordSecret": map[string]any{
						"name": "demo-secret",
					},
				}},
			},
		},
	}}

	ctx := withSkipExistingCloudNativePGWrites(context.Background())
	if err := reconcileCloudNativePGManagedRoles(ctx, client, "tenant-demo", objects); err != nil {
		t.Fatalf("reconcile managed roles: %v", err)
	}
	expected := []string{
		"GET /apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres",
		"PATCH /apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres",
	}
	if strings.Join(requests, "\n") != strings.Join(expected, "\n") {
		t.Fatalf("expected request sequence %v, got %v", expected, requests)
	}

	spec := patch["spec"].(map[string]any)
	managed := spec["managed"].(map[string]any)
	roles := managed["roles"].([]any)
	if len(roles) != 2 {
		t.Fatalf("expected two managed roles in patch, got %#v", roles)
	}
	first := roles[0].(map[string]any)
	if got := first["name"]; got != "reporting" {
		t.Fatalf("expected unrelated role to be preserved first, got %#v", got)
	}
	second := roles[1].(map[string]any)
	if got := second["name"]; got != "demo_user" {
		t.Fatalf("expected app role demo_user, got %#v", got)
	}
	passwordSecret := second["passwordSecret"].(map[string]any)
	if got := passwordSecret["name"]; got != "demo-secret" {
		t.Fatalf("expected app role password secret demo-secret, got %#v", got)
	}
	if got := second["connectionLimit"]; got != float64(-1) {
		t.Fatalf("expected app role connection limit -1, got %#v", got)
	}
}

func TestReplaceObjectSpecsByKindDoesNotSkipRemovedOptionalCloudNativePGFields(t *testing.T) {
	t.Parallel()

	var patch []map[string]any
	var requests []string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req.Method+" "+req.URL.Path)
		switch req.Method {
		case http.MethodGet:
			return &http.Response{
				StatusCode: http.StatusOK,
				Body: io.NopCloser(strings.NewReader(`{
					"apiVersion":"postgresql.cnpg.io/v1",
					"kind":"Cluster",
					"metadata":{"name":"demo-postgres","namespace":"tenant-demo"},
					"spec":{"instances":1,"minSyncReplicas":0,"maxSyncReplicas":0,"imageName":"postgres:18","storage":{"size":"1Gi","storageClass":"fast","resizeInUseVolumes":true}}
				}`)),
				Header: make(http.Header),
			}, nil
		case http.MethodPatch:
			if err := json.NewDecoder(req.Body).Decode(&patch); err != nil {
				t.Fatalf("decode spec patch: %v", err)
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{}`)),
				Header:     make(http.Header),
			}, nil
		default:
			t.Fatalf("unexpected request method %s", req.Method)
			return nil, nil
		}
	})

	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
		namespace:   "tenant-demo",
	}
	objects := []map[string]any{{
		"apiVersion": "postgresql.cnpg.io/v1",
		"kind":       "Cluster",
		"metadata": map[string]any{
			"name": "demo-postgres",
		},
		"spec": map[string]any{
			"instances":       1,
			"minSyncReplicas": 0,
			"maxSyncReplicas": 0,
			"storage": map[string]any{
				"size": "1Gi",
			},
		},
	}}

	if err := client.replaceObjectSpecsByKind(context.Background(), objects, "postgresql.cnpg.io/v1", "Cluster"); err != nil {
		t.Fatalf("replace object specs by kind: %v", err)
	}
	expectedRequests := []string{
		"GET /apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres",
		"PATCH /apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres",
	}
	if strings.Join(requests, "\n") != strings.Join(expectedRequests, "\n") {
		t.Fatalf("expected request sequence %v, got %v", expectedRequests, requests)
	}
	if len(patch) != 1 {
		t.Fatalf("expected one patch operation, got %#v", patch)
	}
	if spec, _ := patch[0]["value"].(map[string]any); spec["imageName"] != "postgres:18" {
		t.Fatalf("unrelated spec update reset the defaulted database image: %#v", spec)
	}
	if summary := client.writeStats.summary(); !strings.Contains(summary, "replace_spec_attempted[postgresql.cnpg.io/v1/Cluster]=1") {
		t.Fatalf("expected replace attempt in write summary, got %q", summary)
	}
}

func TestApplyObjectRetriesTransientKubernetesApplyFailure(t *testing.T) {
	t.Parallel()

	var requests []string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req.Method+" "+req.URL.Path)
		switch len(requests) {
		case 1:
			return &http.Response{
				StatusCode: http.StatusInternalServerError,
				Body:       io.NopCloser(strings.NewReader(`{"message":"Internal error occurred: failed calling webhook \"mcluster.cnpg.io\": EOF"}`)),
				Header:     make(http.Header),
			}, nil
		case 2:
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"kind":"Cluster"}`)),
				Header:     make(http.Header),
			}, nil
		default:
			t.Fatalf("unexpected extra request %s %s (sequence=%v)", req.Method, req.URL.Path, requests)
			return nil, nil
		}
	})

	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
		namespace:   "tenant-demo",
	}
	obj := map[string]any{
		"apiVersion": "postgresql.cnpg.io/v1",
		"kind":       "Cluster",
		"metadata": map[string]any{
			"name": "demo-postgres",
		},
	}

	if err := client.applyObject(context.Background(), obj, nil); err != nil {
		t.Fatalf("apply object: %v", err)
	}

	expected := []string{
		"PATCH /apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres",
		"PATCH /apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres",
	}
	if len(requests) != len(expected) {
		t.Fatalf("expected request sequence %v, got %v", expected, requests)
	}
	for i, want := range expected {
		if requests[i] != want {
			t.Fatalf("expected request %d to be %q, got %q", i, want, requests[i])
		}
	}
}

func TestApplyObjectRecreatesDeploymentAfterImmutableSelectorError(t *testing.T) {
	t.Parallel()

	var requests []string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req.Method+" "+req.URL.Path)
		switch {
		case req.Method == http.MethodPatch && req.URL.Path == "/apis/apps/v1/namespaces/tenant-demo/deployments/sample-api-demo" && len(requests) == 1:
			return &http.Response{
				StatusCode: http.StatusUnprocessableEntity,
				Body:       io.NopCloser(strings.NewReader(`{"message":"Deployment.apps \"sample-api-demo\" is invalid: spec.selector: Invalid value: map[string]string{\"app.kubernetes.io/name\":\"sample-api-demo\"}: field is immutable"}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodDelete && req.URL.Path == "/apis/apps/v1/namespaces/tenant-demo/deployments/sample-api-demo":
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodGet && req.URL.Path == "/apis/apps/v1/namespaces/tenant-demo/deployments/sample-api-demo":
			return &http.Response{
				StatusCode: http.StatusNotFound,
				Body:       io.NopCloser(strings.NewReader(`{"message":"not found"}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodPatch && req.URL.Path == "/apis/apps/v1/namespaces/tenant-demo/deployments/sample-api-demo" && len(requests) == 4:
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"kind":"Deployment"}`)),
				Header:     make(http.Header),
			}, nil
		default:
			t.Fatalf("unexpected request %s %s (sequence=%v)", req.Method, req.URL.Path, requests)
			return nil, nil
		}
	})

	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
		namespace:   "tenant-demo",
	}

	obj := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": map[string]any{
			"name": "sample-api-demo",
		},
	}

	if err := client.applyObject(context.Background(), obj, nil); err != nil {
		t.Fatalf("apply object: %v", err)
	}

	expected := []string{
		"PATCH /apis/apps/v1/namespaces/tenant-demo/deployments/sample-api-demo",
		"DELETE /apis/apps/v1/namespaces/tenant-demo/deployments/sample-api-demo",
		"GET /apis/apps/v1/namespaces/tenant-demo/deployments/sample-api-demo",
		"PATCH /apis/apps/v1/namespaces/tenant-demo/deployments/sample-api-demo",
	}
	if len(requests) != len(expected) {
		t.Fatalf("expected request sequence %v, got %v", expected, requests)
	}
	for i, want := range expected {
		if requests[i] != want {
			t.Fatalf("expected request %d to be %q, got %q", i, want, requests[i])
		}
	}
}

func TestApplyObjectRefusesDeploymentRecreateWhenZeroDowntimeIsRequired(t *testing.T) {
	t.Parallel()

	var requests []string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req.Method+" "+req.URL.Path)
		if req.Method != http.MethodPatch || req.URL.Path != "/apis/apps/v1/namespaces/tenant-demo/deployments/sample-api-demo" {
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.Path)
		}
		return &http.Response{
			StatusCode: http.StatusUnprocessableEntity,
			Body:       io.NopCloser(strings.NewReader(`{"message":"Deployment.apps \"sample-api-demo\" is invalid: spec.selector: field is immutable"}`)),
			Header:     make(http.Header),
		}, nil
	})

	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
		namespace:   "tenant-demo",
	}
	obj := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": map[string]any{
			"name": "sample-api-demo",
			"annotations": map[string]string{
				runtime.FugueAnnotationZeroDowntimeRequired: "true",
			},
		},
	}

	err := client.applyObject(context.Background(), obj, nil)
	if err == nil || !strings.Contains(err.Error(), "refusing deployment delete/recreate") {
		t.Fatalf("expected zero-downtime recreate refusal, got %v", err)
	}
	if len(requests) != 1 {
		t.Fatalf("expected no destructive follow-up requests, got %v", requests)
	}
}

func TestApplyObjectRefusesDestructiveVolumeRepairWhenZeroDowntimeIsRequired(t *testing.T) {
	t.Parallel()

	var requests []string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req.Method+" "+req.URL.Path)
		if req.Method != http.MethodPatch || req.URL.Path != "/apis/apps/v1/namespaces/tenant-demo/deployments/sample-api-demo" {
			t.Fatalf("unexpected request %s %s", req.Method, req.URL.Path)
		}
		return &http.Response{
			StatusCode: http.StatusUnprocessableEntity,
			Body:       io.NopCloser(strings.NewReader(`{"message":"Deployment.apps \"sample-api-demo\" is invalid: spec.template.spec.containers[0].volumeMounts[0].name: Not found: \"app-files\""}`)),
			Header:     make(http.Header),
		}, nil
	})

	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
		namespace:   "tenant-demo",
	}
	obj := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": map[string]any{
			"name": "sample-api-demo",
			"annotations": map[string]string{
				runtime.FugueAnnotationZeroDowntimeRequired: "true",
			},
		},
	}

	err := client.applyObject(context.Background(), obj, nil)
	if err == nil || !strings.Contains(err.Error(), "refusing destructive deployment volume repair") {
		t.Fatalf("expected zero-downtime volume repair refusal, got %v", err)
	}
	if len(requests) != 1 {
		t.Fatalf("expected no destructive follow-up requests, got %v", requests)
	}
}

func TestApplyObjectRemovesStaleAppFileVolumeReferencesBeforeRetry(t *testing.T) {
	t.Parallel()

	var requests []string
	var cleanupPatch []map[string]string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req.Method+" "+req.URL.Path)
		switch {
		case req.Method == http.MethodPatch && req.URL.Path == "/apis/apps/v1/namespaces/tenant-demo/deployments/demo" && len(requests) == 1:
			return &http.Response{
				StatusCode: http.StatusUnprocessableEntity,
				Body:       io.NopCloser(strings.NewReader(`{"message":"Deployment.apps \"demo\" is invalid: spec.template.spec.containers[0].volumeMounts[0].name: Not found: \"app-files\""}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodGet && req.URL.Path == "/apis/apps/v1/namespaces/tenant-demo/deployments/demo":
			return &http.Response{
				StatusCode: http.StatusOK,
				Body: io.NopCloser(strings.NewReader(`{
					"apiVersion":"apps/v1",
					"kind":"Deployment",
					"metadata":{"name":"demo","namespace":"tenant-demo"},
					"spec":{"template":{"spec":{
						"containers":[
							{"name":"demo","volumeMounts":[
								{"name":"app-files","mountPath":"/app/config.yaml"},
								{"name":"cache","mountPath":"/cache"},
								{"name":"app-files","mountPath":"/app/secret.yaml"}
							]},
							{"name":"sidecar","volumeMounts":[
								{"name":"app-files","mountPath":"/sidecar/config.yaml"}
							]}
						],
						"initContainers":[
							{"name":"init","volumeMounts":[
								{"name":"app-files","mountPath":"/init/config.yaml"}
							]}
						],
						"volumes":[
							{"name":"app-files","secret":{"secretName":"demo-files"}},
							{"name":"cache","emptyDir":{}}
						]
					}}}
				}`)),
				Header: make(http.Header),
			}, nil
		case req.Method == http.MethodPatch && req.URL.Path == "/apis/apps/v1/namespaces/tenant-demo/deployments/demo" && len(requests) == 3:
			if got := req.Header.Get("Content-Type"); got != "application/json-patch+json" {
				t.Fatalf("expected json patch content type, got %q", got)
			}
			if err := json.NewDecoder(req.Body).Decode(&cleanupPatch); err != nil {
				t.Fatalf("decode cleanup patch: %v", err)
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{}`)),
				Header:     make(http.Header),
			}, nil
		case req.Method == http.MethodPatch && req.URL.Path == "/apis/apps/v1/namespaces/tenant-demo/deployments/demo" && len(requests) == 4:
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"kind":"Deployment"}`)),
				Header:     make(http.Header),
			}, nil
		default:
			t.Fatalf("unexpected request %s %s (sequence=%v)", req.Method, req.URL.Path, requests)
			return nil, nil
		}
	})

	client := &kubeClient{
		client:      &http.Client{Transport: transport},
		baseURL:     "http://kube.test",
		bearerToken: "token",
		namespace:   "tenant-demo",
	}

	obj := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": map[string]any{
			"name": "demo",
		},
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					"containers": []map[string]any{
						{
							"name":         "demo",
							"volumeMounts": []map[string]any{},
						},
					},
					"volumes": []map[string]any{},
				},
			},
		},
	}

	if err := client.applyObject(context.Background(), obj, nil); err != nil {
		t.Fatalf("apply object: %v", err)
	}

	expectedRequests := []string{
		"PATCH /apis/apps/v1/namespaces/tenant-demo/deployments/demo",
		"GET /apis/apps/v1/namespaces/tenant-demo/deployments/demo",
		"PATCH /apis/apps/v1/namespaces/tenant-demo/deployments/demo",
		"PATCH /apis/apps/v1/namespaces/tenant-demo/deployments/demo",
	}
	if len(requests) != len(expectedRequests) {
		t.Fatalf("expected request sequence %v, got %v", expectedRequests, requests)
	}
	for i, want := range expectedRequests {
		if requests[i] != want {
			t.Fatalf("expected request %d to be %q, got %q", i, want, requests[i])
		}
	}

	expectedPatch := []map[string]string{
		{"op": "remove", "path": "/spec/template/spec/containers/0/volumeMounts/2"},
		{"op": "remove", "path": "/spec/template/spec/containers/0/volumeMounts/0"},
		{"op": "remove", "path": "/spec/template/spec/containers/1/volumeMounts/0"},
		{"op": "remove", "path": "/spec/template/spec/initContainers/0/volumeMounts/0"},
		{"op": "remove", "path": "/spec/template/spec/volumes/0"},
	}
	if len(cleanupPatch) != len(expectedPatch) {
		t.Fatalf("expected cleanup patch %#v, got %#v", expectedPatch, cleanupPatch)
	}
	for index, want := range expectedPatch {
		if cleanupPatch[index]["op"] != want["op"] || cleanupPatch[index]["path"] != want["path"] {
			t.Fatalf("expected cleanup patch %d to be %#v, got %#v", index, want, cleanupPatch[index])
		}
	}
}

func TestDeploymentPlatformEnvDriftRemoveOpsPrunesOnlyManagedPlatformEnv(t *testing.T) {
	t.Parallel()

	desired := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					"containers": []map[string]any{
						{
							"name": "app",
							"env": []map[string]any{
								{"name": "FUGUE_APP_ID", "value": "app_current"},
								{"name": "ARGUS_KEEP", "value": "keep"},
								{"name": "USER_HOTFIX", "value": "desired"},
							},
						},
						{
							"name": "sidecar",
						},
					},
				},
			},
		},
	}
	live := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					"containers": []map[string]any{
						{
							"name": "app",
							"env": []map[string]any{
								{"name": "FUGUE_APP_ID", "value": "app_current"},
								{"name": "ARGUS_FUGUE_RUNTIME_IMAGE", "value": "old"},
								{"name": "USER_HOTFIX", "value": "live"},
								{"name": "ARGUS_KEEP", "value": "keep"},
							},
						},
						{
							"name": "sidecar",
							"env": []map[string]any{
								{"name": "FUGUE_SIDE", "value": "old"},
								{"name": "USER_SIDE", "value": "keep"},
							},
						},
						{
							"name": "externally-added",
							"env": []map[string]any{
								{"name": "FUGUE_EXTERNAL", "value": "keep"},
							},
						},
					},
				},
			},
		},
	}

	ops := deploymentPlatformEnvDriftRemoveOps(desired, live)
	expected := []map[string]string{
		{"op": "remove", "path": "/spec/template/spec/containers/0/env/1"},
		{"op": "remove", "path": "/spec/template/spec/containers/1/env/0"},
	}
	if len(ops) != len(expected) {
		t.Fatalf("expected env drift patch %#v, got %#v", expected, ops)
	}
	for index, want := range expected {
		if ops[index]["op"] != want["op"] || ops[index]["path"] != want["path"] {
			t.Fatalf("expected env drift patch %d to be %#v, got %#v", index, want, ops[index])
		}
	}
}

func TestCustomResourceListingsIgnoreMissingAPI(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		apiPath string
		call    func(context.Context, *kubeClient) ([]string, error)
	}{
		{
			name:    "cnpg clusters",
			apiPath: "/apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters",
			call: func(ctx context.Context, client *kubeClient) ([]string, error) {
				return client.listCloudNativePGClusterNamesByLabel(ctx, "tenant-demo", "fugue.pro/owner-app-id=app_demo")
			},
		},
		{
			name:    "volsync destinations",
			apiPath: "/apis/volsync.backube/v1alpha1/namespaces/tenant-demo/replicationdestinations",
			call: func(ctx context.Context, client *kubeClient) ([]string, error) {
				return client.listVolSyncReplicationDestinationNamesByLabel(ctx, "tenant-demo", "fugue.pro/owner-app-id=app_demo")
			},
		},
		{
			name:    "volsync sources",
			apiPath: "/apis/volsync.backube/v1alpha1/namespaces/tenant-demo/replicationsources",
			call: func(ctx context.Context, client *kubeClient) ([]string, error) {
				return client.listVolSyncReplicationSourceNamesByLabel(ctx, "tenant-demo", "fugue.pro/owner-app-id=app_demo")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := &kubeClient{
				client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					if req.Method != http.MethodGet || req.URL.Path != tt.apiPath {
						t.Fatalf("unexpected request %s %s", req.Method, req.URL.String())
					}
					if got := req.URL.Query().Get("labelSelector"); got != "fugue.pro/owner-app-id=app_demo" {
						t.Fatalf("unexpected label selector %q", got)
					}
					return &http.Response{
						StatusCode: http.StatusNotFound,
						Body:       io.NopCloser(strings.NewReader(`{"kind":"Status","status":"Failure","message":"the server could not find the requested resource","reason":"NotFound","code":404}`)),
						Header:     make(http.Header),
					}, nil
				})},
				baseURL:     "http://kube.test",
				bearerToken: "token",
				namespace:   "tenant-demo",
			}

			names, err := tt.call(context.Background(), client)
			if err != nil {
				t.Fatalf("list resources: %v", err)
			}
			if len(names) != 0 {
				t.Fatalf("expected no resources, got %v", names)
			}
		})
	}
}

func TestKubeClientGetsPodLogsAndSortedObjectEvents(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/namespaces/tenant-a/pods/pod-a/log":
			if r.URL.Query().Get("container") != "api" || r.URL.Query().Get("previous") != "true" || r.URL.Query().Get("tailLines") != "200" {
				t.Fatalf("unexpected log query: %s", r.URL.RawQuery)
			}
			_, _ = w.Write([]byte("previous log tail"))
		case "/api/v1/namespaces/tenant-a/events":
			if !strings.Contains(r.URL.Query().Get("fieldSelector"), "involvedObject.name=pod-a") || !strings.Contains(r.URL.Query().Get("fieldSelector"), "involvedObject.kind=Pod") {
				t.Fatalf("unexpected event field selector: %s", r.URL.RawQuery)
			}
			_ = json.NewEncoder(w).Encode(kubeEventList{Items: []kubeEvent{
				{Reason: "BackOff", Message: "later", LastTimestamp: "2026-07-03T02:00:00Z"},
				{Reason: "FailedScheduling", Message: "earlier", LastTimestamp: "2026-07-03T01:00:00Z"},
			}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client := &kubeClient{client: server.Client(), baseURL: server.URL, bearerToken: "token", namespace: "tenant-a"}
	logs, found, err := client.getPodLogs(context.Background(), "tenant-a", "pod-a", "api", true, 200)
	if err != nil || !found {
		t.Fatalf("get pod logs found=%v err=%v", found, err)
	}
	if logs != "previous log tail" {
		t.Fatalf("unexpected log payload %q", logs)
	}
	events, err := client.listEventsForObject(context.Background(), "tenant-a", "Pod", "pod-a")
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	if len(events) != 2 || events[0].Reason != "FailedScheduling" || events[1].Reason != "BackOff" {
		t.Fatalf("expected events sorted oldest first, got %+v", events)
	}
}

func TestKubePodUnmarshalSinglePassPopulatesObservedAndResizeState(t *testing.T) {
	t.Parallel()

	raw := `{
		"metadata": {
			"namespace": "tenant-a",
			"name": "app-db-0",
			"uid": " pod-uid-123 ",
			"resourceVersion": "456",
			"generation": 7,
			"creationTimestamp": "2026-07-23T09:40:57Z",
			"deletionTimestamp": "2026-07-23T10:00:00Z",
			"labels": {"app": "db"},
			"annotations": {"note": "test"},
			"ownerReferences": [
				{"apiVersion": "apps/v1", "kind": "ReplicaSet", "name": "rs-1", "uid": "rs-uid", "controller": true},
				{"apiVersion": "v1", "kind": "ConfigMap", "name": "cfg-1", "uid": "cfg-uid"}
			]
		},
		"spec": {
			"nodeName": "node-1",
			"hostNetwork": true,
			"terminationGracePeriodSeconds": 30,
			"resources": {"requests": {"cpu": "250m"}, "limits": {"memory": "512Mi"}},
			"initContainers": [{
				"name": "init-db",
				"image": "busybox:1.36",
				"restartPolicy": "Always",
				"resources": {"requests": {"cpu": "50m"}},
				"resizePolicy": [{"resourceName": "cpu", "restartPolicy": "NotRequired"}]
			}],
			"containers": [{
				"name": "postgres",
				"image": "postgres:16",
				"resources": {"requests": {"cpu": "500m", "memory": "1Gi"}, "limits": {"cpu": "1", "memory": "2Gi"}},
				"resizePolicy": [{"resourceName": "memory", "restartPolicy": "RestartContainer"}]
			}]
		},
		"status": {
			"observedGeneration": 7,
			"phase": "Running",
			"reason": "Started",
			"message": "ok",
			"startTime": "2026-07-23T09:41:00Z",
			"conditions": [{"type": "Ready", "status": "True", "lastTransitionTime": "2026-07-23T09:41:10Z"}],
			"containerStatuses": [{
				"containerID": "containerd://abc",
				"imageID": "sha256:def",
				"name": "postgres",
				"ready": true,
				"restartCount": 2,
				"resources": {"requests": {"cpu": "500m"}, "limits": {"memory": "2Gi"}},
				"allocatedResources": {"cpu": "500m", "memory": "1Gi"},
				"state": {"running": {"startedAt": "2026-07-23T09:41:05Z"}},
				"lastState": {"terminated": {"reason": "OOMKilled", "finishedAt": "2026-07-23T09:40:00.123456Z"}}
			}]
		}
	}`

	var pod kubePod
	if err := json.Unmarshal([]byte(raw), &pod); err != nil {
		t.Fatalf("unmarshal pod: %v", err)
	}

	if pod.ObservedUID != "pod-uid-123" {
		t.Fatalf("expected trimmed ObservedUID, got %q", pod.ObservedUID)
	}
	if pod.ObservedStartTime.IsZero() || !pod.ObservedStartTime.Equal(time.Date(2026, time.July, 23, 9, 41, 0, 0, time.UTC)) {
		t.Fatalf("unexpected ObservedStartTime: %v", pod.ObservedStartTime)
	}
	if len(pod.ObservedOwnerReferences) != 2 || !pod.ObservedOwnerReferences[0].Controller || pod.ObservedOwnerReferences[1].Controller {
		t.Fatalf("unexpected ObservedOwnerReferences: %+v", pod.ObservedOwnerReferences)
	}

	rs := pod.ObservedResizeState
	if rs == nil {
		t.Fatal("expected ObservedResizeState to be populated")
	}
	if rs.Metadata.Namespace != "tenant-a" || rs.Metadata.ResourceVersion != "456" || rs.Metadata.Generation != 7 {
		t.Fatalf("unexpected resize metadata: %+v", rs.Metadata)
	}
	if len(rs.Metadata.OwnerReferences) != 2 {
		t.Fatalf("expected 2 resize owner references, got %+v", rs.Metadata.OwnerReferences)
	}
	if rs.Metadata.OwnerReferences[0].Controller == nil || !*rs.Metadata.OwnerReferences[0].Controller {
		t.Fatalf("expected first ownerRef controller=true, got %+v", rs.Metadata.OwnerReferences[0].Controller)
	}
	if rs.Metadata.OwnerReferences[1].Controller != nil {
		t.Fatalf("expected omitted ownerRef controller to stay nil, got %+v", rs.Metadata.OwnerReferences[1].Controller)
	}
	if rs.Spec.Resources == nil || rs.Spec.Resources.Requests["cpu"] != "250m" {
		t.Fatalf("expected pod-level resources in resizeState, got %+v", rs.Spec.Resources)
	}
	if len(rs.Spec.InitContainers) != 1 || len(rs.Spec.InitContainers[0].ResizePolicy) != 1 || rs.Spec.InitContainers[0].ResizePolicy[0].ResourceName != "cpu" {
		t.Fatalf("unexpected resize initContainers: %+v", rs.Spec.InitContainers)
	}
	if len(rs.Spec.Containers) != 1 || len(rs.Spec.Containers[0].ResizePolicy) != 1 || rs.Spec.Containers[0].ResizePolicy[0].RestartPolicy != "RestartContainer" {
		t.Fatalf("unexpected resize containers: %+v", rs.Spec.Containers)
	}
	if rs.Status.ObservedGeneration != 7 || len(rs.Status.ContainerStatuses) != 1 {
		t.Fatalf("unexpected resize status: %+v", rs.Status)
	}
	cs := rs.Status.ContainerStatuses[0]
	if cs.Resources == nil || cs.Resources.Requests["cpu"] != "500m" || cs.AllocatedResources["memory"] != "1Gi" {
		t.Fatalf("unexpected resize container status resources: %+v", cs)
	}
	if cs.State.Running == nil || cs.State.Running.StartedAt != "2026-07-23T09:41:05Z" {
		t.Fatalf("unexpected resize running state: %+v", cs.State)
	}
	wantFinished := time.Date(2026, time.July, 23, 9, 40, 0, 123456000, time.UTC)
	if cs.LastState.Terminated == nil || cs.LastState.Terminated.Reason != "OOMKilled" || !cs.LastState.Terminated.FinishedAt.Equal(wantFinished) {
		t.Fatalf("unexpected resize terminated lastState: %+v", cs.LastState)
	}
}
