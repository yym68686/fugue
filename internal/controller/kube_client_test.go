package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func TestKubernetesHTTPStatusIsTypedAndSurvivesWrapping(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"message":"permission denied"}`))
	}))
	defer server.Close()

	client := &kubeClient{client: server.Client(), baseURL: server.URL}
	var response map[string]any
	status, err := client.doJSON(context.Background(), http.MethodGet, "/api/v1/pods", nil, &response)
	if status != http.StatusForbidden {
		t.Fatalf("expected HTTP 403, got %d", status)
	}
	if err == nil {
		t.Fatal("expected forbidden response error")
	}
	wrapped := fmt.Errorf("spec.selector immutable: read pod snapshot: %w", err)
	if selectorRejected(deploymentCauses(wrapped, "/api/v1/pods", "demo")) {
		t.Fatal("a forbidden request cannot authorize Deployment recreation")
	}
	if !isKubernetesForbidden(wrapped) {
		t.Fatalf("wrapped 403 was not recognized: %v", wrapped)
	}
	if isKubernetesResourceNotFound(wrapped) || shouldRetryKubernetesApplyError(wrapped) {
		t.Fatalf("403 was classified as a different HTTP outcome: %v", wrapped)
	}
	if got := wrapped.Error(); !strings.Contains(got, "status=403") || !strings.Contains(got, "permission denied") {
		t.Fatalf("human-readable response detail was lost: %s", got)
	}
}

func TestKubernetesRetryUsesHTTPStatusInsteadOfErrorText(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name      string
		status    int
		wantRetry bool
	}{
		{name: "server busy", status: http.StatusServiceUnavailable, wantRetry: true},
		{name: "missing object", status: http.StatusNotFound},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(test.status)
				_, _ = w.Write([]byte(`{"message":"status=503"}`))
			}))
			defer server.Close()

			client := &kubeClient{client: server.Client(), baseURL: server.URL}
			var response map[string]any
			_, err := client.doJSON(context.Background(), http.MethodGet, "/api/v1/pods", nil, &response)
			if got := shouldRetryKubernetesApplyError(err); got != test.wantRetry {
				t.Fatalf("retry decision = %t, want %t, error %v", got, test.wantRetry, err)
			}
		})
	}

	if isKubernetesForbidden(fmt.Errorf("an unrelated error mentions status=403")) {
		t.Fatal("error text alone must not establish an HTTP status")
	}
}

func TestFormatKubeTimestampUsesMicrosecondPrecision(t *testing.T) {
	value := time.Date(2026, time.March, 24, 12, 34, 56, 123456789, time.UTC)
	formatted := formatKubeTimestamp(value)
	expected := "2026-03-24T12:34:56.123456Z"
	testkit.Requiref(t, formatted == expected, "expected %q, got %q", expected, formatted)
	parsed := testkit.Must(time.Parse("2006-01-02T15:04:05.000000Z07:00", formatted))(t)
	testkit.Requiref(t, parsed.UTC().Equal(time.Date(2026, time.March, 24, 12, 34, 56, 123456000, time.UTC)), "unexpected parsed time: %s", parsed.UTC().Format(time.RFC3339Nano))
}

func TestKubePodUnmarshalCapturesEvictionIdentityWithoutChangingFixtureShape(t *testing.T) {
	var pod kubePod
	testkit.NoErr(t, json.Unmarshal([]byte(`{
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
	}`), &pod), "unmarshal pod")
	testkit.Requiref(t, !(pod.Metadata.Name != "app-demo-rs-abc" || pod.ObservedUID != "pod-uid" || pod.ObservedStartTime.IsZero()), "expected pod identity and start time, got %+v", pod)
	testkit.Requiref(t, !(len(pod.ObservedOwnerReferences) != 1 || pod.ObservedOwnerReferences[0].Kind != "ReplicaSet" || !pod.ObservedOwnerReferences[0].Controller), "expected ReplicaSet owner identity, got %+v", pod.ObservedOwnerReferences)
	testkit.Requiref(t, !(len(pod.Status.Conditions) != 1 || pod.Status.Conditions[0].LastTransitionTime.IsZero()), "expected disruption transition timestamp, got %+v", pod.Status.Conditions)
}

func TestGetPodIPReadsStatusPodIP(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Requiref(t, r.Method == http.MethodGet, "unexpected request method %s", r.Method)
		testkit.Requiref(t, r.URL.Path == "/api/v1/namespaces/tenant-a/pods/target", "unexpected request path %s", r.URL.Path)
		_, _ = w.Write([]byte(`{"status":{"podIP":"10.42.6.74"}}`))
	}))
	defer server.Close()
	client := &kubeClient{client: server.Client(), baseURL: server.URL, bearerToken: "token", namespace: "tenant-a"}
	ip, found := testkit.Must2(client.getPodIP(context.Background(), "tenant-a", "target"))(t)
	testkit.Require(t, found, "expected pod to be found")
	testkit.Requiref(t, ip == "10.42.6.74", "expected target pod IP, got %q", ip)
}

func TestPatchManagedAppStatusIncludesZeroReplicaCounts(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Requiref(t, r.Method == http.MethodPatch, "unexpected request method %s", r.Method)
		testkit.Requiref(t, r.URL.Path == "/apis/fugue.pro/v1alpha1/namespaces/tenant-a/managedapps/app-demo/status", "unexpected request path %s", r.URL.Path)
		testkit.Equal(t, r.Header.Get("Content-Type"), "application/merge-patch+json", "unexpected content type")
		var body map[string]any
		mustNoErr(t, json.NewDecoder(r.Body).Decode(&body))
		status, ok := body["status"].(map[string]any)
		testkit.Requiref(t, ok, "expected status object, got %#v", body["status"])
		for _, field := range []string{"readyReplicas", "desiredReplicas"} {
			value, found := status[field]
			testkit.Requiref(t, found, "expected zero-valued %s to be present in merge patch: %#v", field, status)
			testkit.Requiref(t, value == float64(0), "expected %s=0, got %#v", field, value)
		}
		for _, field := range []string{"currentReleaseKey", "currentReleaseStartedAt", "currentReleaseReadyAt", "pendingReleaseKey", "pendingReleaseStartedAt"} {
			value, found := status[field]
			testkit.Requiref(t, found, "expected empty %s to be present in merge patch: %#v", field, status)
			testkit.Requiref(t, value == "", "expected %s to be empty, got %#v", field, value)
		}
		for _, field := range []string{"backingServices", "conditions"} {
			value, found := status[field]
			testkit.Requiref(t, found, "expected nil %s to be present in merge patch: %#v", field, status)
			testkit.Requiref(t, value == nil, "expected %s to be null, got %#v", field, value)
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	defer server.Close()
	client := &kubeClient{client: server.Client(), baseURL: server.URL, bearerToken: "token", namespace: "tenant-a"}
	mustNoErr(t, client.patchManagedAppStatus(context.Background(), "tenant-a", "app-demo", runtime.ManagedAppStatus{}))
}

func TestManagedAppNoopApplyAndSpecReplaceAreSkipped(t *testing.T) {
	t.Parallel()
	object := map[string]any{"apiVersion": runtime.ManagedAppAPIVersion, "kind": runtime.ManagedAppKind, "metadata": map[string]any{"name": "app-demo", "namespace": "tenant-demo"}, "spec": map[string]any{"appID": "app_demo", "tenantID": "tenant_demo", "name": "demo", "appSpec": map[string]any{"image": "registry.example/demo:current", "replicas": float64(1)}}}
	var getCount int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Requiref(t, r.Method == http.MethodGet, "no-op managed app write must be skipped, got %s %s", r.Method, r.URL.Path)
		getCount++
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(object)
	}))
	defer server.Close()
	client := &kubeClient{client: server.Client(), baseURL: server.URL, namespace: "tenant-demo"}
	mustNoErr(t, client.applyObjects(context.Background(), []map[string]any{object}))
	mustNoErr(t, client.replaceObjectSpec(context.Background(), object))
	testkit.Requiref(t, getCount == 2, "expected two read-before-write checks, got %d", getCount)
}

func TestCloudNativePGWriteHoldDoesNotSkipManagedAppSpecChange(t *testing.T) {
	t.Parallel()
	desired := map[string]any{"apiVersion": runtime.ManagedAppAPIVersion, "kind": runtime.ManagedAppKind, "metadata": map[string]any{"name": "app-demo", "namespace": "tenant-demo"}, "spec": map[string]any{"appID": "app_demo", "tenantID": "tenant_demo", "name": "demo", "appSpec": map[string]any{"replicas": float64(0)}}}
	current := map[string]any{"apiVersion": runtime.ManagedAppAPIVersion, "kind": runtime.ManagedAppKind, "metadata": map[string]any{"name": "app-demo", "namespace": "tenant-demo"}, "spec": map[string]any{"appID": "app_demo", "tenantID": "tenant_demo", "name": "demo", "appSpec": map[string]any{"replicas": float64(1)}}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _ = json.NewEncoder(w).Encode(current) }))
	defer server.Close()
	client := &kubeClient{client: server.Client(), baseURL: server.URL, namespace: "tenant-demo"}
	_, skip := testkit.Must2(client.shouldSkipApply(withSkipExistingCloudNativePGWrites(context.Background()), managedAppAPIPath("tenant-demo", "app-demo"), desired))(t)
	testkit.Require(t, !skip, "CloudNativePG write hold must not suppress a ManagedApp spec change")
}

func TestApplyObjectsAppliesSamePhaseConcurrently(t *testing.T) {
	t.Parallel()
	entered := make(chan string, 2)
	release := make(chan struct{})
	var releaseOnce sync.Once
	closeRelease := func() {
		releaseOnce.Do(func() { close(release) })
	}
	defer closeRelease()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Requiref(t, r.Method == http.MethodPatch, "unexpected request method %s", r.Method)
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
	client := &kubeClient{client: server.Client(), baseURL: server.URL, bearerToken: "token", namespace: "tenant-demo", applyConcurrency: 2}
	objects := []map[string]any{{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": "tenant-demo"}}, {"apiVersion": "v1", "kind": "Secret", "metadata": map[string]any{"name": "one", "namespace": "tenant-demo"}}, {"apiVersion": "v1", "kind": "Secret", "metadata": map[string]any{"name": "two", "namespace": "tenant-demo"}}}
	done := make(chan error, 1)
	go func() { done <- client.applyObjects(context.Background(), objects) }()
	for range 2 {
		select {
		case <-entered:
		case <-time.After(time.Second):
			closeRelease()
			t.Fatal("expected both same-phase secret applies to start before either was released")
		}
	}
	closeRelease()
	mustNoErr(t, <-done)
}

func TestApplyObjectClearsRollingUpdateWhenApplyingRecreate(t *testing.T) {
	t.Parallel()
	var payload map[string]any
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		testkit.Requiref(t, !(req.Method != http.MethodPatch || req.URL.Path != "/apis/apps/v1/namespaces/tenant-demo/deployments/app-demo"), "unexpected request %s %s", req.Method, req.URL.Path)
		testkit.Equal(t, req.Header.Get("Content-Type"), "application/apply-patch+yaml", "expected apply patch content type, got")
		mustNoErr(t, json.NewDecoder(req.Body).Decode(&payload))
		return okJSONResponse(`{}`), nil
	})
	client := &kubeClient{client: &http.Client{Transport: transport}, baseURL: "http://kube.test", bearerToken: "token", namespace: "tenant-demo"}
	object := map[string]any{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": map[string]any{"name": "app-demo", "namespace": "tenant-demo"}, "spec": map[string]any{"replicas": 1, "strategy": map[string]any{"type": "Recreate"}}}
	mustNoErr(t, client.applyObject(context.Background(), object, nil))
	strategy, ok := payload["spec"].(map[string]any)["strategy"].(map[string]any)
	testkit.Requiref(t, ok, "expected strategy in apply payload: %#v", payload)
	if value, exists := strategy["rollingUpdate"]; !exists || value != nil {
		t.Fatalf("Recreate apply must explicitly clear rollingUpdate, got %#v", strategy)
	}
}

func TestApplyObjectsAppliesRoleBeforeRoleBinding(t *testing.T) {
	t.Parallel()
	roleApplied := false
	var requests []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Requiref(t, r.Method == http.MethodPatch, "unexpected request method %s", r.Method)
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
	client := &kubeClient{client: server.Client(), baseURL: server.URL, bearerToken: "token", namespace: "tenant-demo", applyConcurrency: 2}
	objects := []map[string]any{
		{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding", "metadata": map[string]any{"name": "app-demo-drain-events", "namespace": "tenant-demo"}, "roleRef": map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": "app-demo-drain-events"}, "subjects": []map[string]any{{"kind": "ServiceAccount", "name": "default", "namespace": "tenant-demo"}}},
		{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role", "metadata": map[string]any{"name": "app-demo-drain-events", "namespace": "tenant-demo"}, "rules": []map[string]any{{"apiGroups": []string{""}, "resources": []string{"events"}, "verbs": []string{"create", "patch", "update"}}}},
	}
	mustNoErr(t, client.applyObjects(context.Background(), objects))
	expected := []string{"/apis/rbac.authorization.k8s.io/v1/namespaces/tenant-demo/roles/app-demo-drain-events", "/apis/rbac.authorization.k8s.io/v1/namespaces/tenant-demo/rolebindings/app-demo-drain-events"}
	testkit.Requiref(t, strings.Join(requests, "\n") == strings.Join(expected, "\n"), "expected request sequence %v, got %v", expected, requests)
}

func TestReplaceObjectSpecsByKindUsesExactJSONPatch(t *testing.T) {
	t.Parallel()
	var patch []map[string]any
	var requests []string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req.Method+" "+req.URL.Path)
		testkit.Requiref(t, req.URL.Path == "/apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres", "unexpected request path %s", req.URL.Path)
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
			testkit.Equal(t, req.Header.Get("Content-Type"), "application/json-patch+json", "expected json patch content type, got")
			mustNoErr(t, json.NewDecoder(req.Body).Decode(&patch))
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{}`)), Header: make(http.Header)}, nil
		default:
			t.Fatalf("unexpected request method %s", req.Method)
			return nil, nil
		}
	})
	client := &kubeClient{client: &http.Client{Transport: transport}, baseURL: "http://kube.test", bearerToken: "token", namespace: "tenant-demo"}
	objects := []map[string]any{{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": "tenant-demo"}}, {"apiVersion": "postgresql.cnpg.io/v1", "kind": "Cluster", "metadata": map[string]any{"name": "demo-postgres"}, "spec": map[string]any{"instances": 1, "minSyncReplicas": 0, "maxSyncReplicas": 0}}}
	mustNoErr(t, client.replaceObjectSpecsByKind(context.Background(), objects, "postgresql.cnpg.io/v1", "Cluster"))
	expectedRequests := []string{"GET /apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres", "PATCH /apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres"}
	testkit.Requiref(t, strings.Join(requests, "\n") == strings.Join(expectedRequests, "\n"), "expected request sequence %v, got %v", expectedRequests, requests)
	testkit.Requiref(t, len(patch) == 1, "expected one patch operation, got %#v", patch)
	testkit.Requiref(t, !(patch[0]["op"] != "replace" || patch[0]["path"] != "/spec"), "expected replace /spec patch, got %#v", patch)
	value, ok := patch[0]["value"].(map[string]any)
	testkit.Requiref(t, ok, "expected spec map value, got %#v", patch[0]["value"])
	testkit.Equal[any](t, value["instances"], float64(1))
}

func TestApplyObjectSkipsNoopCloudNativePGCluster(t *testing.T) {
	t.Parallel()
	var requests []string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req.Method+" "+req.URL.Path)
		testkit.Requiref(t, req.Method == http.MethodGet, "expected only GET request, got %s %s", req.Method, req.URL.Path)
		testkit.Requiref(t, req.URL.Path == "/apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres", "unexpected request path %s", req.URL.Path)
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
	client := &kubeClient{client: &http.Client{Transport: transport}, baseURL: "http://kube.test", bearerToken: "token", namespace: "tenant-demo"}
	obj := map[string]any{
		"apiVersion": "postgresql.cnpg.io/v1",
		"kind":       "Cluster",
		"metadata":   map[string]any{"name": "demo-postgres", "namespace": "tenant-demo", "labels": map[string]string{"app.kubernetes.io/managed-by": "fugue"}},
		"spec": map[string]any{
			"instances":       1,
			"minSyncReplicas": 0,
			"maxSyncReplicas": 0,
			"bootstrap":       map[string]any{"initdb": map[string]any{"database": "demo", "owner": "demo_user", "secret": map[string]any{"name": "demo-secret"}}},
			"storage":         map[string]any{"size": "1Gi"},
			"resources":       map[string]any{"requests": map[string]string{"cpu": "500m", "memory": "1024Mi"}, "limits": map[string]string{"cpu": "500m", "memory": "1024Mi"}},
			"affinity":        map[string]any{"nodeAffinity": map[string]any{"requiredDuringSchedulingIgnoredDuringExecution": map[string]any{"nodeSelectorTerms": []map[string]any{{"matchExpressions": []map[string]any{{"key": "fugue.io/runtime-id", "operator": "In", "values": []string{"runtime-demo"}}}}}}}},
		},
	}
	mustNoErr(t, client.applyObject(context.Background(), obj, nil))
	expected := []string{"GET /apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres"}
	testkit.Requiref(t, strings.Join(requests, "\n") == strings.Join(expected, "\n"), "expected request sequence %v, got %v", expected, requests)
	if summary := client.writeStats.summary(); !strings.Contains(summary, "apply_skipped_noop[postgresql.cnpg.io/v1/Cluster]=1") {
		t.Fatalf("expected no-op skip in write summary, got %q", summary)
	}
}

func TestReplaceObjectSpecsByKindSkipsNoopCloudNativePGCluster(t *testing.T) {
	t.Parallel()
	var requests []string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req.Method+" "+req.URL.Path)
		testkit.Requiref(t, req.Method == http.MethodGet, "expected only GET request, got %s %s", req.Method, req.URL.Path)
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
	client := &kubeClient{client: &http.Client{Transport: transport}, baseURL: "http://kube.test", bearerToken: "token", namespace: "tenant-demo"}
	objects := []map[string]any{{
		"apiVersion": "postgresql.cnpg.io/v1",
		"kind":       "Cluster",
		"metadata":   map[string]any{"name": "demo-postgres"},
		"spec": map[string]any{
			"instances":       1,
			"minSyncReplicas": 0,
			"maxSyncReplicas": 0,
			"bootstrap":       map[string]any{"initdb": map[string]any{"database": "demo", "owner": "demo_user", "secret": map[string]any{"name": "demo-secret"}}},
			"storage":         map[string]any{"size": "1Gi"},
			"resources":       map[string]any{"requests": map[string]string{"cpu": "500m", "memory": "1024Mi"}, "limits": map[string]string{"cpu": "500m", "memory": "1024Mi"}},
			"affinity":        map[string]any{"nodeAffinity": map[string]any{"requiredDuringSchedulingIgnoredDuringExecution": map[string]any{"nodeSelectorTerms": []map[string]any{{"matchExpressions": []map[string]any{{"key": "fugue.io/runtime-id", "operator": "In", "values": []string{"runtime-demo"}}}}}}}},
		},
	}}
	mustNoErr(t, client.replaceObjectSpecsByKind(context.Background(), objects, "postgresql.cnpg.io/v1", "Cluster"))
	expected := []string{"GET /apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres"}
	testkit.Requiref(t, strings.Join(requests, "\n") == strings.Join(expected, "\n"), "expected request sequence %v, got %v", expected, requests)
	if summary := client.writeStats.summary(); !strings.Contains(summary, "replace_spec_skipped_noop[postgresql.cnpg.io/v1/Cluster]=1") {
		t.Fatalf("expected no-op replace skip in write summary, got %q", summary)
	}
}

func TestApplyObjectSkipsExistingCloudNativePGClusterWhenContextRequestsIt(t *testing.T) {
	t.Parallel()
	var requests []string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req.Method+" "+req.URL.Path)
		testkit.Requiref(t, req.Method == http.MethodGet, "expected only GET request, got %s %s", req.Method, req.URL.Path)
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
	client := &kubeClient{client: &http.Client{Transport: transport}, baseURL: "http://kube.test", bearerToken: "token", namespace: "tenant-demo"}
	obj := map[string]any{"apiVersion": "postgresql.cnpg.io/v1", "kind": "Cluster", "metadata": map[string]any{"name": "demo-postgres"}, "spec": map[string]any{"instances": 2}}
	ctx := withSkipExistingCloudNativePGWrites(context.Background())
	mustNoErr(t, client.applyObject(ctx, obj, nil))
	expected := []string{"GET /apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres"}
	testkit.Requiref(t, strings.Join(requests, "\n") == strings.Join(expected, "\n"), "expected request sequence %v, got %v", expected, requests)
	if summary := client.writeStats.summary(); !strings.Contains(summary, "apply_skipped_existing[postgresql.cnpg.io/v1/Cluster]=1") {
		t.Fatalf("expected existing skip in write summary, got %q", summary)
	}
}

func TestReplaceObjectSpecsByKindSkipsExistingCloudNativePGClusterWhenContextRequestsIt(t *testing.T) {
	t.Parallel()
	var requests []string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req.Method+" "+req.URL.Path)
		testkit.Requiref(t, req.Method == http.MethodGet, "expected only GET request, got %s %s", req.Method, req.URL.Path)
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
	client := &kubeClient{client: &http.Client{Transport: transport}, baseURL: "http://kube.test", bearerToken: "token", namespace: "tenant-demo"}
	objects := []map[string]any{{"apiVersion": "postgresql.cnpg.io/v1", "kind": "Cluster", "metadata": map[string]any{"name": "demo-postgres"}, "spec": map[string]any{"instances": 2}}}
	ctx := withSkipExistingCloudNativePGWrites(context.Background())
	mustNoErr(t, client.replaceObjectSpecsByKind(ctx, objects, "postgresql.cnpg.io/v1", "Cluster"))
	expected := []string{"GET /apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres"}
	testkit.Requiref(t, strings.Join(requests, "\n") == strings.Join(expected, "\n"), "expected request sequence %v, got %v", expected, requests)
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
		testkit.Requiref(t, req.URL.Path == "/apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres", "unexpected request path %s", req.URL.Path)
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
			testkit.Equal(t, req.Header.Get("Content-Type"), "application/merge-patch+json", "expected merge patch content type, got")
			mustNoErr(t, json.NewDecoder(req.Body).Decode(&patch))
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{}`)), Header: make(http.Header)}, nil
		default:
			t.Fatalf("unexpected request method %s", req.Method)
		}
		return nil, nil
	})
	client := &kubeClient{client: &http.Client{Transport: transport}, baseURL: "http://kube.test", bearerToken: "token", namespace: "tenant-demo"}
	objects := []map[string]any{{"apiVersion": "postgresql.cnpg.io/v1", "kind": "Cluster", "metadata": map[string]any{"name": "demo-postgres"}, "spec": map[string]any{"instances": 2, "managed": map[string]any{"roles": []map[string]any{{"name": "demo_user", "ensure": "present", "login": true, "superuser": false, "createdb": false, "createrole": false, "inherit": true, "replication": false, "bypassrls": false, "connectionLimit": -1, "passwordSecret": map[string]any{"name": "demo-secret"}}}}}}}
	ctx := withSkipExistingCloudNativePGWrites(context.Background())
	mustNoErr(t, reconcileCloudNativePGManagedRoles(ctx, client, "tenant-demo", objects))
	expected := []string{"GET /apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres", "PATCH /apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres"}
	testkit.Requiref(t, strings.Join(requests, "\n") == strings.Join(expected, "\n"), "expected request sequence %v, got %v", expected, requests)
	spec := patch["spec"].(map[string]any)
	managed := spec["managed"].(map[string]any)
	roles := managed["roles"].([]any)
	testkit.Requiref(t, len(roles) == 2, "expected two managed roles in patch, got %#v", roles)
	first := roles[0].(map[string]any)
	testkit.Equal(t, first["name"], "reporting")
	second := roles[1].(map[string]any)
	testkit.Equal(t, second["name"], "demo_user")
	passwordSecret := second["passwordSecret"].(map[string]any)
	testkit.Equal(t, passwordSecret["name"], "demo-secret")
	testkit.Equal[any](t, second["connectionLimit"], float64(-1))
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
			mustNoErr(t, json.NewDecoder(req.Body).Decode(&patch))
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{}`)), Header: make(http.Header)}, nil
		default:
			t.Fatalf("unexpected request method %s", req.Method)
			return nil, nil
		}
	})
	client := &kubeClient{client: &http.Client{Transport: transport}, baseURL: "http://kube.test", bearerToken: "token", namespace: "tenant-demo"}
	objects := []map[string]any{{"apiVersion": "postgresql.cnpg.io/v1", "kind": "Cluster", "metadata": map[string]any{"name": "demo-postgres"}, "spec": map[string]any{"instances": 1, "minSyncReplicas": 0, "maxSyncReplicas": 0, "storage": map[string]any{"size": "1Gi"}}}}
	mustNoErr(t, client.replaceObjectSpecsByKind(context.Background(), objects, "postgresql.cnpg.io/v1", "Cluster"))
	expectedRequests := []string{"GET /apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres", "PATCH /apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres"}
	testkit.Requiref(t, strings.Join(requests, "\n") == strings.Join(expectedRequests, "\n"), "expected request sequence %v, got %v", expectedRequests, requests)
	testkit.Requiref(t, len(patch) == 1, "expected one patch operation, got %#v", patch)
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
			return &http.Response{StatusCode: http.StatusInternalServerError, Body: io.NopCloser(strings.NewReader(`{"message":"Internal error occurred: failed calling webhook \"mcluster.cnpg.io\": EOF"}`)), Header: make(http.Header)}, nil
		case 2:
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"kind":"Cluster"}`)), Header: make(http.Header)}, nil
		default:
			t.Fatalf("unexpected extra request %s %s (sequence=%v)", req.Method, req.URL.Path, requests)
			return nil, nil
		}
	})
	client := &kubeClient{client: &http.Client{Transport: transport}, baseURL: "http://kube.test", bearerToken: "token", namespace: "tenant-demo"}
	obj := map[string]any{"apiVersion": "postgresql.cnpg.io/v1", "kind": "Cluster", "metadata": map[string]any{"name": "demo-postgres"}}
	mustNoErr(t, client.applyObject(context.Background(), obj, nil))
	expected := []string{"PATCH /apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres", "PATCH /apis/postgresql.cnpg.io/v1/namespaces/tenant-demo/clusters/demo-postgres"}
	testkit.Requiref(t, len(requests) == len(expected), "expected request sequence %v, got %v", expected, requests)
	for i, want := range expected {
		testkit.Requiref(t, requests[i] == want, "expected request %d to be %q, got %q", i, want, requests[i])
	}
}

func invalidDeployment(name, field, reason string) *http.Response {
	body := fmt.Sprintf(`{"apiVersion":"v1","kind":"Status","code":422,"reason":"Invalid","status":"Failure","message":"校验未通过","details":{"name":%q,"kind":"Deployment","group":"apps","causes":[{"reason":%q,"field":%q}]}}`, name, reason, field)
	return &http.Response{StatusCode: 422, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}
}

func repairFixture(name, version string) map[string]any {
	labels := map[string]string{runtime.FugueLabelTenantID: "tenant", runtime.FugueLabelManagedBy: runtime.FugueLabelManagedByValue, runtime.FugueLabelAppID: "app", "version": version}
	return map[string]any{"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": map[string]any{"name": name, "namespace": "tenant-demo", "labels": labels},
		"spec": map[string]any{"selector": map[string]any{"matchLabels": labels},
			"template": map[string]any{"metadata": map[string]any{"labels": labels}}}}
}

func TestApplyObjectRecreatesDeploymentAfterImmutableSelectorError(t *testing.T) {
	for _, replacement := range []bool{false, true} {
		live := repairFixture("demo", "old")
		meta := objectMapField(live, "metadata")
		meta["uid"], meta["resourceVersion"] = "original", "42"
		raw, _ := json.Marshal(live)
		app := deploymentAPIPath("tenant-demo", "demo")
		count := 0
		transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			count++
			if req.URL.Path != app && req.Method != http.MethodPost {
				t.Fatal("wrong Deployment", req.URL.Path)
			}
			status, body := 200, "{}"
			switch count {
			case 1:
				if req.Method != "PATCH" {
					t.Fatal(req.Method)
				}
				return invalidDeployment("demo", "spec.selector", "FieldValueInvalid"), nil
			case 2:
				if req.Method != "GET" {
					t.Fatal(req.Method)
				}
				body = string(raw)
			case 3:
				if req.Method != "DELETE" {
					t.Fatal(req.Method)
				}
				var opts struct {
					Preconditions struct{ UID, ResourceVersion string }
				}
				mustNoErr(t, json.NewDecoder(req.Body).Decode(&opts))
				if opts.Preconditions.UID != "original" || opts.Preconditions.ResourceVersion != "42" {
					t.Fatal("unfenced delete")
				}
			case 4:
				if req.Method != "GET" {
					t.Fatal(req.Method)
				}
				if replacement {
					body = `{"metadata":{"uid":"other"}}`
				} else {
					status = 404
				}
			case 5:
				if req.Method != "POST" || req.URL.Path != deploymentCollectionAPIPath("tenant-demo") {
					t.Fatalf("blind overwrite %v", req.URL)
				}
			default:
				t.Fatalf("unbounded recovery %v", req.URL)
			}
			return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}, nil
		})
		client := &kubeClient{client: &http.Client{Transport: transport}, baseURL: "http://kube.test", namespace: "tenant-demo"}
		err := client.applyObject(t.Context(), repairFixture("demo", "new"), nil)
		if replacement {
			if err == nil || count != 4 {
				t.Fatalf("replaced object was not protected: %d %v", count, err)
			}
		} else if err != nil || count != 5 {
			t.Fatalf("failed to recreate: %d %v", count, err)
		}
	}
}

func TestApplyObjectRefusesDeploymentRecreateWhenZeroDowntimeIsRequired(t *testing.T) {
	t.Parallel()
	var requests []string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req.Method+" "+req.URL.Path)
		if req.Method == "GET" {
			live := repairFixture("sample-api-demo", "old")
			meta := objectMapField(live, "metadata")
			meta["uid"], meta["resourceVersion"] = "uid", "1"
			raw, _ := json.Marshal(live)
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(string(raw))), Header: make(http.Header)}, nil
		}
		testkit.Requiref(t, !(req.Method != http.MethodPatch || req.URL.Path != "/apis/apps/v1/namespaces/tenant-demo/deployments/sample-api-demo"), "unexpected request %s %s", req.Method, req.URL.Path)
		return invalidDeployment("sample-api-demo", "spec.selector", "FieldValueInvalid"), nil
	})
	client := &kubeClient{client: &http.Client{Transport: transport}, baseURL: "http://kube.test", bearerToken: "token", namespace: "tenant-demo"}
	obj := repairFixture("sample-api-demo", "new")
	objectMapField(obj, "metadata")["annotations"] = map[string]string{runtime.FugueAnnotationZeroDowntimeRequired: "true"}
	err := client.applyObject(context.Background(), obj, nil)
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "refusing deployment delete/recreate")), "expected zero-downtime recreate refusal, got %v", err)
	testkit.Requiref(t, len(requests) == 2, "expected no destructive follow-up requests, got %v", requests)
}

func TestApplyObjectRefusesDestructiveVolumeRepairWhenZeroDowntimeIsRequired(t *testing.T) {
	t.Parallel()
	var requests []string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req.Method+" "+req.URL.Path)
		testkit.Requiref(t, !(req.Method != http.MethodPatch || req.URL.Path != "/apis/apps/v1/namespaces/tenant-demo/deployments/sample-api-demo"), "unexpected request %s %s", req.Method, req.URL.Path)
		return invalidDeployment("sample-api-demo", "spec.template.spec.containers[0].volumeMounts[0].name", "FieldValueNotFound"), nil
	})
	client := &kubeClient{client: &http.Client{Transport: transport}, baseURL: "http://kube.test", bearerToken: "token", namespace: "tenant-demo"}
	obj := map[string]any{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": map[string]any{"name": "sample-api-demo", "annotations": map[string]string{runtime.FugueAnnotationZeroDowntimeRequired: "true"}}}
	err := client.applyObject(context.Background(), obj, nil)
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "refusing destructive deployment volume repair")), "expected zero-downtime volume repair refusal, got %v", err)
	testkit.Requiref(t, len(requests) == 1, "expected no destructive follow-up requests, got %v", requests)
}

func TestApplyObjectRemovesStaleAppFileVolumeReferencesBeforeRetry(t *testing.T) {
	t.Parallel()
	var requests []string
	var cleanupPatch []map[string]string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req.Method+" "+req.URL.Path)
		switch {
		case req.Method == http.MethodPatch && req.URL.Path == "/apis/apps/v1/namespaces/tenant-demo/deployments/demo" && len(requests) == 1:
			return invalidDeployment("demo", "spec.template.spec.containers[0].volumeMounts[0].name", "FieldValueNotFound"), nil
		case req.Method == http.MethodGet && req.URL.Path == "/apis/apps/v1/namespaces/tenant-demo/deployments/demo":
			return &http.Response{
				StatusCode: http.StatusOK,
				Body: io.NopCloser(strings.NewReader(`{
					"apiVersion":"apps/v1",
					"kind":"Deployment",
					"metadata":{"name":"demo","namespace":"tenant-demo","uid":"u","resourceVersion":"2","labels":{"app.kubernetes.io/managed-by":"fugue","fugue.pro/tenant-id":"tenant","fugue.pro/app-id":"app"}},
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
			testkit.Equal(t, req.Header.Get("Content-Type"), "application/json-patch+json", "expected json patch content type, got")
			mustNoErr(t, json.NewDecoder(req.Body).Decode(&cleanupPatch))
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"metadata":{"uid":"u","resourceVersion":"3"}}`)), Header: make(http.Header)}, nil
		case req.Method == http.MethodPatch && req.URL.Path == "/apis/apps/v1/namespaces/tenant-demo/deployments/demo" && len(requests) == 4:
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"kind":"Deployment"}`)), Header: make(http.Header)}, nil
		default:
			t.Fatalf("unexpected request %s %s (sequence=%v)", req.Method, req.URL.Path, requests)
			return nil, nil
		}
	})
	client := &kubeClient{client: &http.Client{Transport: transport}, baseURL: "http://kube.test", bearerToken: "token", namespace: "tenant-demo"}
	obj := map[string]any{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": repairFixture("demo", "current")["metadata"], "spec": map[string]any{"template": map[string]any{"spec": map[string]any{"containers": []map[string]any{{"name": "demo", "volumeMounts": []map[string]any{}}}, "volumes": []map[string]any{}}}}}
	mustNoErr(t, client.applyObject(context.Background(), obj, nil))
	expectedRequests := []string{"PATCH /apis/apps/v1/namespaces/tenant-demo/deployments/demo", "GET /apis/apps/v1/namespaces/tenant-demo/deployments/demo", "PATCH /apis/apps/v1/namespaces/tenant-demo/deployments/demo", "PATCH /apis/apps/v1/namespaces/tenant-demo/deployments/demo"}
	testkit.Requiref(t, len(requests) == len(expectedRequests), "expected request sequence %v, got %v", expectedRequests, requests)
	for i, want := range expectedRequests {
		testkit.Requiref(t, requests[i] == want, "expected request %d to be %q, got %q", i, want, requests[i])
	}
	expectedPatch := []map[string]string{{"op": "test", "path": "/metadata/uid", "value": "u"}, {"op": "test", "path": "/metadata/resourceVersion", "value": "2"}, {"op": "remove", "path": "/spec/template/spec/containers/0/volumeMounts/2"}, {"op": "remove", "path": "/spec/template/spec/containers/0/volumeMounts/0"}, {"op": "remove", "path": "/spec/template/spec/containers/1/volumeMounts/0"}, {"op": "remove", "path": "/spec/template/spec/initContainers/0/volumeMounts/0"}, {"op": "remove", "path": "/spec/template/spec/volumes/0"}}
	testkit.Requiref(t, len(cleanupPatch) == len(expectedPatch), "expected cleanup patch %#v, got %#v", expectedPatch, cleanupPatch)
	for index, want := range expectedPatch {
		testkit.Requiref(t, !(cleanupPatch[index]["op"] != want["op"] || cleanupPatch[index]["path"] != want["path"] || cleanupPatch[index]["value"] != want["value"]), "expected cleanup patch %d to be %#v, got %#v", index, want, cleanupPatch[index])
	}
}

func TestDeploymentPlatformEnvDriftRemoveOpsPrunesOnlyManagedPlatformEnv(t *testing.T) {
	t.Parallel()
	desired := map[string]any{"apiVersion": "apps/v1", "kind": "Deployment", "spec": map[string]any{"template": map[string]any{"spec": map[string]any{"containers": []map[string]any{{"name": "app", "env": []map[string]any{{"name": "FUGUE_APP_ID", "value": "app_current"}, {"name": "ARGUS_KEEP", "value": "keep"}, {"name": "USER_HOTFIX", "value": "desired"}}}, {"name": "sidecar"}}}}}}
	live := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"spec":       map[string]any{"template": map[string]any{"spec": map[string]any{"containers": []map[string]any{{"name": "app", "env": []map[string]any{{"name": "FUGUE_APP_ID", "value": "app_current"}, {"name": "ARGUS_FUGUE_RUNTIME_IMAGE", "value": "old"}, {"name": "USER_HOTFIX", "value": "live"}, {"name": "ARGUS_KEEP", "value": "keep"}}}, {"name": "sidecar", "env": []map[string]any{{"name": "FUGUE_SIDE", "value": "old"}, {"name": "USER_SIDE", "value": "keep"}}}, {"name": "externally-added", "env": []map[string]any{{"name": "FUGUE_EXTERNAL", "value": "keep"}}}}}}},
	}
	ops := deploymentPlatformEnvDriftRemoveOps(desired, live)
	expected := []map[string]string{{"op": "remove", "path": "/spec/template/spec/containers/0/env/1"}, {"op": "remove", "path": "/spec/template/spec/containers/1/env/0"}}
	testkit.Requiref(t, len(ops) == len(expected), "expected env drift patch %#v, got %#v", expected, ops)
	for index, want := range expected {
		testkit.Requiref(t, !(ops[index]["op"] != want["op"] || ops[index]["path"] != want["path"]), "expected env drift patch %d to be %#v, got %#v", index, want, ops[index])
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
					testkit.Requiref(t, !(req.Method != http.MethodGet || req.URL.Path != tt.apiPath), "unexpected request %s %s", req.Method, req.URL.String())
					testkit.Equal(t, req.URL.Query().Get("labelSelector"), "fugue.pro/owner-app-id=app_demo", "unexpected label selector")
					return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(strings.NewReader(`{"kind":"Status","status":"Failure","message":"the server could not find the requested resource","reason":"NotFound","code":404}`)), Header: make(http.Header)}, nil
				})},
				baseURL:     "http://kube.test",
				bearerToken: "token",
				namespace:   "tenant-demo",
			}
			names := testkit.Must(tt.call(context.Background(), client))(t)
			testkit.Requiref(t, len(names) == 0, "expected no resources, got %v", names)
		})
	}
}

func TestKubeClientGetsPodLogsAndSortedObjectEvents(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/namespaces/tenant-a/pods/pod-a/log":
			testkit.Requiref(t, !(r.URL.Query().Get("container") != "api" || r.URL.Query().Get("previous") != "true" || r.URL.Query().Get("tailLines") != "200"), "unexpected log query: %s", r.URL.RawQuery)
			_, _ = w.Write([]byte("previous log tail"))
		case "/api/v1/namespaces/tenant-a/events":
			testkit.Requiref(t, !(!strings.Contains(r.URL.Query().Get("fieldSelector"), "involvedObject.name=pod-a") || !strings.Contains(r.URL.Query().Get("fieldSelector"), "involvedObject.kind=Pod")), "unexpected event field selector: %s", r.URL.RawQuery)
			_ = json.NewEncoder(w).Encode(kubeEventList{Items: []kubeEvent{{Reason: "BackOff", Message: "later", LastTimestamp: "2026-07-03T02:00:00Z"}, {Reason: "FailedScheduling", Message: "earlier", LastTimestamp: "2026-07-03T01:00:00Z"}}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client := &kubeClient{client: server.Client(), baseURL: server.URL, bearerToken: "token", namespace: "tenant-a"}
	logs, found, err := client.getPodLogs(context.Background(), "tenant-a", "pod-a", "api", true, 200)
	testkit.Requiref(t, !(err != nil || !found), "get pod logs found=%v err=%v", found, err)
	testkit.Requiref(t, logs == "previous log tail", "unexpected log payload %q", logs)
	events := testkit.Must(client.listEventsForObject(context.Background(), "tenant-a", "Pod", "pod-a"))(t)
	testkit.Requiref(t, !(len(events) != 2 || events[0].Reason != "FailedScheduling" || events[1].Reason != "BackOff"), "expected events sorted oldest first, got %+v", events)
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
	mustNoErr(t, json.Unmarshal([]byte(raw), &pod))
	testkit.Requiref(t, pod.ObservedUID == "pod-uid-123", "expected trimmed ObservedUID, got %q", pod.ObservedUID)
	testkit.Requiref(t, !(pod.ObservedStartTime.IsZero() || !pod.ObservedStartTime.Equal(time.Date(2026, time.July, 23, 9, 41, 0, 0, time.UTC))), "unexpected ObservedStartTime: %v", pod.ObservedStartTime)
	testkit.Requiref(t, !(len(pod.ObservedOwnerReferences) != 2 || !pod.ObservedOwnerReferences[0].Controller || pod.ObservedOwnerReferences[1].Controller), "unexpected ObservedOwnerReferences: %+v", pod.ObservedOwnerReferences)
	rs := pod.ObservedResizeState
	testkit.Require(t, rs != nil, "expected ObservedResizeState to be populated")
	testkit.Requiref(t, !(rs.Metadata.Namespace != "tenant-a" || rs.Metadata.ResourceVersion != "456" || rs.Metadata.Generation != 7), "unexpected resize metadata: %+v", rs.Metadata)
	testkit.Requiref(t, len(rs.Metadata.OwnerReferences) == 2, "expected 2 resize owner references, got %+v", rs.Metadata.OwnerReferences)
	testkit.Requiref(t, !(rs.Metadata.OwnerReferences[0].Controller == nil || !*rs.Metadata.OwnerReferences[0].Controller), "expected first ownerRef controller=true, got %+v", rs.Metadata.OwnerReferences[0].Controller)
	testkit.Requiref(t, rs.Metadata.OwnerReferences[1].Controller == nil, "expected omitted ownerRef controller to stay nil, got %+v", rs.Metadata.OwnerReferences[1].Controller)
	testkit.Requiref(t, !(rs.Spec.Resources == nil || rs.Spec.Resources.Requests["cpu"] != "250m"), "expected pod-level resources in resizeState, got %+v", rs.Spec.Resources)
	testkit.Requiref(t, !(len(rs.Spec.InitContainers) != 1 || len(rs.Spec.InitContainers[0].ResizePolicy) != 1 || rs.Spec.InitContainers[0].ResizePolicy[0].ResourceName != "cpu"), "unexpected resize initContainers: %+v", rs.Spec.InitContainers)
	testkit.Requiref(t, !(len(rs.Spec.Containers) != 1 || len(rs.Spec.Containers[0].ResizePolicy) != 1 || rs.Spec.Containers[0].ResizePolicy[0].RestartPolicy != "RestartContainer"), "unexpected resize containers: %+v", rs.Spec.Containers)
	testkit.Requiref(t, !(rs.Status.ObservedGeneration != 7 || len(rs.Status.ContainerStatuses) != 1), "unexpected resize status: %+v", rs.Status)
	cs := rs.Status.ContainerStatuses[0]
	testkit.Requiref(t, !(cs.Resources == nil || cs.Resources.Requests["cpu"] != "500m" || cs.AllocatedResources["memory"] != "1Gi"), "unexpected resize container status resources: %+v", cs)
	testkit.Requiref(t, !(cs.State.Running == nil || cs.State.Running.StartedAt != "2026-07-23T09:41:05Z"), "unexpected resize running state: %+v", cs.State)
	wantFinished := time.Date(2026, time.July, 23, 9, 40, 0, 123456000, time.UTC)
	testkit.Requiref(t, !(cs.LastState.Terminated == nil || cs.LastState.Terminated.Reason != "OOMKilled" || !cs.LastState.Terminated.FinishedAt.Equal(wantFinished)), "unexpected resize terminated lastState: %+v", cs.LastState)
}

func TestRejectedDeploymentNeedsExactLiveFacts(t *testing.T) {
	for _, scenario := range []string{"legacy", "wrong status", "wrong field", "wrong object", "different owner", "same selector", "missing uid", "foreign fence", "other mount", "missing mount", "live protected", "invalid selector", "wrong template"} {
		t.Run(scenario, func(t *testing.T) {
			desired := repairFixture("demo", "next")
			live := repairFixture("demo", "old")
			meta := objectMapField(live, "metadata")
			meta["uid"], meta["resourceVersion"] = "exact", "42"
			response := invalidDeployment("demo", "spec.selector", "FieldValueInvalid")
			switch scenario {
			case "legacy":
				response.Body = io.NopCloser(strings.NewReader(`{"message":"spec.selector is immutable"}`))
			case "wrong status":
				response.StatusCode = 403
			case "wrong field":
				response = invalidDeployment("demo", "spec.template", "FieldValueInvalid")
			case "wrong object":
				response = invalidDeployment("other", "spec.selector", "FieldValueInvalid")
			case "different owner":
				meta["labels"].(map[string]string)[runtime.FugueLabelAppID] = "other"
			case "same selector":
				desired = repairFixture("demo", "old")
			case "missing uid":
				delete(meta, "uid")
			case "foreign fence":
				meta["labels"].(map[string]string)[runtime.FugueLabelFenceEpoch] = "3"
			case "other mount", "missing mount":
				response = invalidDeployment("demo", "spec.template.spec.containers[0].volumeMounts[0].name", "FieldValueNotFound")
				if scenario == "other mount" {
					objectMapField(objectMapField(live, "spec"), "template")["spec"] = map[string]any{"containers": []any{map[string]any{"volumeMounts": []any{map[string]any{"name": "data"}, map[string]any{"name": runtime.AppFilesVolumeName}}}}}
				}
			case "live protected":
				meta["annotations"] = map[string]string{runtime.FugueAnnotationZeroDowntimeRequired: "true"}
			case "invalid selector":
				objectMapField(desired, "spec")["selector"] = map[string]any{}
			case "wrong template":
				objectMapValue(nestedObjectValue(desired, "spec", "template", "metadata"))["labels"] = map[string]string{}
			}
			raw, _ := json.Marshal(live)
			count := 0
			transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
				count++
				if count == 1 && req.Method == "PATCH" {
					return response, nil
				}
				if count != 2 || req.Method != "GET" {
					t.Fatalf("unproven recovery %s %s", req.Method, req.URL.Path)
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(string(raw))), Header: make(http.Header)}, nil
			})
			client := &kubeClient{client: &http.Client{Transport: transport}, baseURL: "http://kube.test", namespace: "tenant-demo"}
			if err := client.applyObject(t.Context(), desired, nil); err == nil {
				t.Fatal("lost rejection")
			}
		})
	}
}
