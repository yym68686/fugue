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

func TestManagedAppDeploymentReadinessProbeInitialDelayZeroIsNoop(t *testing.T) {
	wanted, live := managedAppChildFixture(true)
	// Desired rendered by BuildAppDeployment includes initialDelaySeconds: 0 and lifecycle preStop scheme: HTTP.
	wContainer := mapSlice(nestedObjectValue(wanted, "spec", "template", "spec", "containers"))[0]
	wContainer["readinessProbe"] = map[string]any{
		"tcpSocket":           map[string]any{"port": 3000},
		"initialDelaySeconds": 0,
		"periodSeconds":       1,
		"timeoutSeconds":      1,
		"failureThreshold":    30,
	}
	wContainer["lifecycle"] = map[string]any{
		"preStop": map[string]any{
			"httpGet": map[string]any{"path": "/drain/prestop", "port": 19090, "scheme": "HTTP"},
		},
	}
	// Kubernetes API server omits initialDelaySeconds: 0 and defaults successThreshold: 1.
	lContainer := mapSlice(nestedObjectValue(live, "spec", "template", "spec", "containers"))[0]
	lContainer["readinessProbe"] = map[string]any{
		"tcpSocket":        map[string]any{"port": float64(3000)},
		"periodSeconds":    float64(1),
		"timeoutSeconds":   float64(1),
		"successThreshold": float64(1),
		"failureThreshold": float64(30),
	}
	lContainer["lifecycle"] = map[string]any{
		"preStop": map[string]any{
			"httpGet": map[string]any{"path": "/drain/prestop", "port": float64(19090), "scheme": "HTTP"},
		},
	}
	if !managedAppChildApplyAlreadyDone(live, wanted) {
		t.Fatal("expected deployment with readinessProbe initialDelaySeconds=0 to match live API-defaulted object")
	}
}

func TestManagedAppExtendedChildKindsNoopAndDrift(t *testing.T) {
	labels := map[string]any{runtime.FugueLabelManagedBy: runtime.FugueLabelManagedByValue}
	liveMeta := func(name, ns string, ownedField string) map[string]any {
		m := map[string]any{
			"name":            name,
			"uid":             "uid-" + name,
			"resourceVersion": "10",
			"labels":          labels,
			"managedFields": []any{map[string]any{
				"manager":   runtime.FugueLabelManagedByValue,
				"operation": "Apply",
				"fieldsV1":  map[string]any{ownedField: map[string]any{}},
			}},
		}
		if ns != "" {
			m["namespace"] = ns
		}
		return m
	}

	cases := []struct {
		name    string
		desired map[string]any
		live    map[string]any
		drift   func(map[string]any)
	}{
		{
			name: "Namespace",
			desired: map[string]any{
				"apiVersion": "v1", "kind": "Namespace",
				"metadata": map[string]any{"name": "fg-tenant-x"},
			},
			live: map[string]any{
				"apiVersion": "v1", "kind": "Namespace",
				"metadata": map[string]any{
					"name":            "fg-tenant-x",
					"uid":             "uid-ns",
					"resourceVersion": "5",
					"managedFields": []any{map[string]any{
						"manager":   runtime.FugueLabelManagedByValue,
						"operation": "Apply",
						"fieldsV1":  map[string]any{"f:metadata": map[string]any{}},
					}},
				},
			},
			drift: func(l map[string]any) {
				objectMapField(l, "metadata")["deletionTimestamp"] = "2026-12-07T00:00:00Z"
			},
		},
		{
			name: "Role",
			desired: map[string]any{
				"apiVersion": runtime.KubernetesRBACAPIVersion, "kind": "Role",
				"metadata": map[string]any{"name": "r1", "namespace": "sandbox", "labels": labels},
				"rules":    []any{map[string]any{"apiGroups": []any{""}, "resources": []any{"events"}, "verbs": []any{"create"}}},
			},
			live: map[string]any{
				"apiVersion": runtime.KubernetesRBACAPIVersion, "kind": "Role",
				"metadata": liveMeta("r1", "sandbox", "f:rules"),
				"rules":    []any{map[string]any{"apiGroups": []any{""}, "resources": []any{"events"}, "verbs": []any{"create"}}},
			},
			drift: func(l map[string]any) {
				l["rules"] = []any{map[string]any{"apiGroups": []any{""}, "resources": []any{"pods"}, "verbs": []any{"get"}}}
			},
		},
		{
			name: "RoleBinding",
			desired: map[string]any{
				"apiVersion": runtime.KubernetesRBACAPIVersion, "kind": "RoleBinding",
				"metadata": map[string]any{"name": "rb1", "namespace": "sandbox", "labels": labels},
				"roleRef":  map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": "r1"},
				"subjects": []any{map[string]any{"kind": "ServiceAccount", "name": "default", "namespace": "sandbox"}},
			},
			live: map[string]any{
				"apiVersion": runtime.KubernetesRBACAPIVersion, "kind": "RoleBinding",
				"metadata": map[string]any{
					"name": "rb1", "namespace": "sandbox", "uid": "uid-rb1", "resourceVersion": "10", "labels": labels,
					"managedFields": []any{map[string]any{
						"manager":   runtime.FugueLabelManagedByValue,
						"operation": "Apply",
						"fieldsV1":  map[string]any{"f:roleRef": map[string]any{}, "f:subjects": map[string]any{}},
					}},
				},
				"roleRef":  map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": "r1"},
				"subjects": []any{map[string]any{"kind": "ServiceAccount", "name": "default", "namespace": "sandbox"}},
			},
			drift: func(l map[string]any) {
				l["subjects"] = []any{map[string]any{"kind": "ServiceAccount", "name": "other", "namespace": "sandbox"}}
			},
		},
		{
			name: "NetworkPolicy",
			desired: map[string]any{
				"apiVersion": runtime.KubernetesNetworkPolicyAPIVersion, "kind": "NetworkPolicy",
				"metadata": map[string]any{"name": "np1", "namespace": "sandbox", "labels": labels},
				"spec": map[string]any{
					"podSelector": map[string]any{"matchLabels": map[string]any{"app": "web"}},
					"ingress":     []any{map[string]any{"ports": []any{map[string]any{"port": 8080}}}},
				},
			},
			live: map[string]any{
				"apiVersion": runtime.KubernetesNetworkPolicyAPIVersion, "kind": "NetworkPolicy",
				"metadata": liveMeta("np1", "sandbox", "f:spec"),
				"spec": map[string]any{
					"podSelector": map[string]any{"matchLabels": map[string]any{"app": "web"}},
					"ingress":     []any{map[string]any{"ports": []any{map[string]any{"port": float64(8080), "protocol": "TCP"}}}},
				},
			},
			drift: func(l map[string]any) {
				objectMapField(l, "spec")["ingress"] = []any{}
			},
		},
		{
			name: "PersistentVolumeClaim",
			desired: map[string]any{
				"apiVersion": "v1", "kind": "PersistentVolumeClaim",
				"metadata": map[string]any{"name": "pvc1", "namespace": "sandbox", "labels": labels},
				"spec": map[string]any{
					"accessModes":      []any{"ReadWriteOnce"},
					"storageClassName": "longhorn",
					"resources":        map[string]any{"requests": map[string]any{"storage": "1Gi"}},
				},
			},
			live: map[string]any{
				"apiVersion": "v1", "kind": "PersistentVolumeClaim",
				"metadata": liveMeta("pvc1", "sandbox", "f:spec"),
				"spec": map[string]any{
					"accessModes":      []any{"ReadWriteOnce"},
					"storageClassName": "longhorn",
					"volumeName":       "pvc-bound-123",
					"volumeMode":       "Filesystem",
					"resources":        map[string]any{"requests": map[string]any{"storage": "1Gi"}},
				},
			},
			drift: func(l map[string]any) {
				objectMapField(objectMapField(objectMapField(l, "spec"), "resources"), "requests")["storage"] = "2Gi"
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := withManagedAppWriteObservation(context.Background(), &kubeWriteStats{})
			if !canObserveManagedAppChild(ctx, tc.desired) {
				t.Fatalf("expected %s to be observable", tc.name)
			}
			if !managedAppChildApplyAlreadyDone(tc.live, tc.desired) {
				t.Fatalf("expected unchanged %s to skip apply", tc.name)
			}
			tc.drift(tc.live)
			if managedAppChildApplyAlreadyDone(tc.live, tc.desired) {
				t.Fatalf("expected drifted %s not to skip apply", tc.name)
			}
		})
	}
}
