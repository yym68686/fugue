package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/model"
)

func TestClusterInventoryDetachesNestedKubernetesAndAPIViews(t *testing.T) {
	input := []clusterNodeSnapshot{{
		labels: map[string]string{"role": "runtime"},
		taints: []kubeNodeTaint{{Key: "reserved"}},
	}}
	if err := json.Unmarshal([]byte(`{
		"name":"sample", "roles":["runtime"],
		"conditions":{"Ready":{"status":"True","last_transition_at":"2026-01-01T00:00:00Z"}},
		"cpu":{"used_millicores":120}, "policy":{"allow_builds":true},
		"workloads":[{"pods":[{"name":"sample-pod"}]}]
	}`), &input[0].node); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(`[{"metadata":{"labels":{"app":"example"}},
		"spec":{"containers":[{"resources":{"requests":{"cpu":"25m"}}}]}}]`), &input[0].pods); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(`{"pods":[{"volume":[
		{"pvcRef":{"name":"claim"},"usedBytes":1024}
	]}]}`), &input[0].summary); err != nil {
		t.Fatal(err)
	}
	mutate := func(v clusterNodeSnapshot) {
		v.node.Roles[0] = "other"
		*v.node.Conditions["Ready"].LastTransitionAt = time.Time{}
		v.node.Conditions["Ready"] = model.ClusterNodeCondition{}
		*v.node.CPU.UsedMilliCores = 999
		v.node.Policy.AllowBuilds = false
		v.node.Workloads[0].Pods[0].Name = "other"
		v.labels["role"] = "other"
		v.taints[0].Key = "other"
		v.pods[0].Metadata.Labels["app"] = "other"
		v.pods[0].Spec.Containers[0].Resources.Requests["cpu"] = "99m"
		volume := &v.summary.Pods[0].Volumes[0]
		volume.PVCRef.Name = "other"
		*volume.UsedBytes = 999
	}
	inventory := newClusterInventory(time.Hour, nil)
	inventory.Set(input)
	mutate(input[0])
	copy, ok := inventory.Get()
	if !ok || len(copy) != 1 {
		t.Fatal("initial snapshot unavailable")
	}
	mutate(copy[0])
	actual, ok := inventory.Get()
	if !ok || len(actual) != 1 {
		t.Fatal("snapshot disappeared")
	}
	record := actual[0]
	if record.node.Roles[0] != "runtime" || record.node.Conditions["Ready"].LastTransitionAt.IsZero() ||
		*record.node.CPU.UsedMilliCores != 120 || !record.node.Policy.AllowBuilds ||
		record.node.Workloads[0].Pods[0].Name != "sample-pod" || record.labels["role"] != "runtime" ||
		record.taints[0].Key != "reserved" || record.pods[0].Metadata.Labels["app"] != "example" ||
		record.pods[0].Spec.Containers[0].Resources.Requests["cpu"] != "25m" ||
		record.summary.Pods[0].Volumes[0].PVCRef.Name != "claim" || *record.summary.Pods[0].Volumes[0].UsedBytes != 1024 {
		t.Fatalf("mutation reached the owned node inventory: %+v", record)
	}
}

func TestNodeInventoryUsesOnePodSnapshotAndRetainsRestrictedFallback(t *testing.T) {
	for _, forbidden := range []bool{false, true} {
		var all, selected atomic.Int64
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/v1/nodes":
				fmt.Fprint(w, `{"items":[{"metadata":{"name":"worker"}}]}`)
			case "/api/v1/pods":
				if r.URL.Query().Get("labelSelector") == "" {
					all.Add(1)
					if forbidden {
						http.Error(w, "forbidden", 403)
						return
					}
				} else {
					selected.Add(1)
				}
				fmt.Fprint(w, `{"items":[{"metadata":{"name":"app","namespace":"sample","labels":{"app.kubernetes.io/managed-by":"fugue","app.kubernetes.io/name":""}},"spec":{"nodeName":"worker"},"status":{"phase":"Running"}}]}`)
			default:
				fmt.Fprint(w, `{}`)
			}
		}))
		client := &clusterNodeClient{client: server.Client(), baseURL: server.URL}
		rows, err := client.listClusterNodeInventory(context.Background())
		server.Close()
		if err != nil || len(rows) != 1 || len(rows[0].pods) != 1 || all.Load() != 1 {
			t.Fatalf("snapshot lost managed pod: %v %v all=%d", rows, err, all.Load())
		}
		want := int64(0)
		if forbidden {
			want = 2
		}
		if selected.Load() != want {
			t.Fatalf("redundant or missing filtered reads: %d want %d", selected.Load(), want)
		}
	}
}
