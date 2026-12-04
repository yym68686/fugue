package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"fugue/internal/runtime"
)

func TestManagedAppChildAuditSkipsUnchangedWritesAtFleetScale(t *testing.T) {
	const appCount = 276
	var gets, patches atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			patches.Add(1)
			http.Error(w, "unexpected write", http.StatusBadRequest)
			return
		}
		gets.Add(1)
		deployment := strings.Contains(r.URL.Path, "/deployments/")
		_, live := managedAppChildFixture(deployment)
		_ = json.NewEncoder(w).Encode(live)
	}))
	defer server.Close()
	c := &kubeClient{baseURL: server.URL, client: server.Client()}
	stats := &kubeWriteStats{}
	for i := range appCount {
		ctx := withManagedAppWriteObservation(context.Background(), stats)
		deploy, _ := managedAppChildFixture(true)
		service, _ := managedAppChildFixture(false)
		for _, object := range []map[string]any{deploy, service} {
			objectMapField(object, "metadata")["name"] = fmt.Sprintf("app-%d", i)
			if err := c.applyObject(ctx, object, nil); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.replaceObjectSpec(ctx, deploy); err != nil {
			t.Fatal(err)
		}
	}
	if patches.Load() != 0 || gets.Load() != 2*appCount {
		t.Fatalf("GET=%d PATCH=%d", gets.Load(), patches.Load())
	}
	for _, proof := range []string{"apply_skipped_noop[apps/v1/Deployment]=276", "apply_skipped_noop[v1/Service]=276", "replace_spec_skipped_noop[apps/v1/Deployment]=276"} {
		if !strings.Contains(stats.summary(), proof) {
			t.Fatalf("missing %s from %s", proof, stats.summary())
		}
	}
}

func TestManagedAppChildAuditRepairsDriftAndDoesNotSuppressOwnership(t *testing.T) {
	for _, tc := range []struct {
		name       string
		deployment bool
		change     func(map[string]any)
	}{
		{"container drift", true, func(o map[string]any) {
			mapSlice(nestedObjectValue(o, "spec", "template", "spec", "containers"))[0]["image"] = "registry.example/test:drifted"
		}},
		{"removed env still present", true, func(o map[string]any) {
			mapSlice(nestedObjectValue(o, "spec", "template", "spec", "containers"))[0]["env"] = []any{map[string]any{"name": "OLD", "value": "1"}}
		}},
		{"selector drift", false, func(o map[string]any) {
			objectMapField(objectMapField(o, "spec"), "selector")["other"] = "unexpected"
		}},
		{"missing ownership", false, func(o map[string]any) {
			delete(objectMapField(o, "metadata"), "managedFields")
		}},
		{"removed owned annotation", false, func(o map[string]any) {
			meta := objectMapField(o, "metadata")
			meta["annotations"] = map[string]any{"fugue.pro/retired": "old"}
			fields := mapSlice(meta["managedFields"])[0]
			objectMapField(fields, "fieldsV1")["f:metadata"] = map[string]any{"f:annotations": map[string]any{"f:fugue.pro/retired": map[string]any{}}}
		}},
		{"headless service", false, func(o map[string]any) {
			objectMapField(o, "spec")["clusterIP"] = "None"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wanted, live := managedAppChildFixture(tc.deployment)
			tc.change(live)
			var patched atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.Method {
				case http.MethodGet:
					_ = json.NewEncoder(w).Encode(live)
				case http.MethodPatch:
					patched.Add(1)
					_, _ = w.Write([]byte("{}"))
				default:
					t.Errorf("unexpected method %s", r.Method)
				}
			}))
			defer server.Close()
			c := &kubeClient{baseURL: server.URL, client: server.Client()}
			ctx := withManagedAppWriteObservation(context.Background(), &kubeWriteStats{})
			if err := c.applyObject(ctx, wanted, nil); err != nil {
				t.Fatal(err)
			}
			if patched.Load() != 1 {
				t.Fatalf("drift did not produce an apply: PATCH=%d", patched.Load())
			}
			if tc.deployment {
				// Our simulated admission retained the drift after SSA. The
				// existing full-spec repair must continue to run.
				if err := c.replaceObjectSpec(ctx, wanted); err != nil {
					t.Fatal(err)
				}
				if patched.Load() != 2 {
					t.Fatalf("drift persisted after apply: PATCH=%d", patched.Load())
				}
			}
		})
	}
}

func managedAppChildFixture(deployment bool) (wanted, live map[string]any) {
	selector := map[string]any{"app": "sample"}
	object := map[string]any{
		"apiVersion": "v1", "kind": "Service",
		"metadata": map[string]any{"name": "sample", "namespace": "sandbox", "labels": map[string]any{runtime.FugueLabelManagedBy: runtime.FugueLabelManagedByValue}},
		"spec": map[string]any{
			"selector": selector,
			"ports":    []any{map[string]any{"name": "sample", "port": 8000, "targetPort": 8000, "protocol": "TCP"}},
		},
	}
	if deployment {
		object["apiVersion"], object["kind"] = "apps/v1", "Deployment"
		object["spec"] = map[string]any{
			"replicas": 1,
			"selector": map[string]any{"matchLabels": selector},
			"template": map[string]any{
				"metadata": map[string]any{"labels": selector},
				"spec": map[string]any{
					"containers": []any{map[string]any{
						"name": "sample", "image": "registry.example/test:v1", "volumeMounts": []any{},
						"readinessProbe": map[string]any{"tcpSocket": map[string]any{"port": 8000}, "timeoutSeconds": 1},
						"resources":      map[string]any{"requests": map[string]any{"cpu": "0.1", "memory": "1048576"}},
					}},
				},
			},
		}
	}
	live = normalizeKubeMap(object)
	meta := objectMapField(live, "metadata")
	meta["uid"], meta["resourceVersion"] = "sample-uid", "123"
	meta["managedFields"] = []any{map[string]any{
		"manager": runtime.FugueLabelManagedByValue, "operation": "Apply",
		"fieldsV1": map[string]any{"f:spec": map[string]any{}},
	}}
	spec := objectMapField(live, "spec")
	if !deployment {
		spec["clusterIP"], spec["clusterIPs"], spec["ipFamilies"], spec["ipFamilyPolicy"] = "10.0.0.1", []any{"10.0.0.1"}, []any{"IPv4"}, "SingleStack"
		spec["type"], spec["sessionAffinity"], spec["internalTrafficPolicy"] = "ClusterIP", "None", "Cluster"
		return object, live
	}
	spec["revisionHistoryLimit"], spec["progressDeadlineSeconds"] = 10.0, 600.0
	spec["strategy"] = map[string]any{"type": "RollingUpdate", "rollingUpdate": map[string]any{"maxSurge": "25%", "maxUnavailable": "25%"}}
	template := objectMapField(spec, "template")
	objectMapField(template, "metadata")["creationTimestamp"] = nil
	pod := objectMapField(template, "spec")
	pod["dnsPolicy"], pod["restartPolicy"], pod["schedulerName"] = "ClusterFirst", "Always", "default-scheduler"
	pod["terminationGracePeriodSeconds"], pod["securityContext"] = 30.0, map[string]any{}
	container := mapSlice(pod["containers"])[0]
	delete(container, "volumeMounts")
	container["imagePullPolicy"], container["terminationMessagePath"], container["terminationMessagePolicy"] = "IfNotPresent", "/dev/termination-log", "File"
	requests := objectMapField(objectMapField(container, "resources"), "requests")
	requests["cpu"], requests["memory"] = "100m", "1Mi"
	probe := objectMapField(container, "readinessProbe")
	probe["periodSeconds"], probe["successThreshold"], probe["failureThreshold"] = 10.0, 1.0, 3.0
	return object, live
}
