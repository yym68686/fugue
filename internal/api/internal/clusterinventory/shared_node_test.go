package clusterinventory

import (
	"testing"
	"time"

	"fugue/internal/model"
)

func TestTenantSharedNodeMergesWorkloadsWithoutChangingSnapshots(t *testing.T) {
	earliest := time.Date(2026, 1, 2, 2, 0, 0, 0, time.UTC)
	later := earliest.Add(time.Hour)
	pods := make([]model.ClusterNodeWorkloadPod, 2, 3)
	pods[0].Name, pods[1].Name = "pod-c", "pod-b"
	workload := model.ClusterNodeWorkload{Kind: "app", ID: "test-app", Name: "test-app", PodCount: 2, Pods: pods}
	snapshots := []SharedNode{
		{Status: "not-ready", Region: "West", CountryCode: "us", CreatedAt: &later, Workloads: []model.ClusterNodeWorkload{workload}},
		{Status: "ready", Region: "East", CountryCode: "ca", CreatedAt: &earliest, Workloads: []model.ClusterNodeWorkload{{
			Kind: "app", ID: "test-app", Name: "test-app", PodCount: 1, Pods: []model.ClusterNodeWorkloadPod{{Name: "pod-a"}},
		}}},
	}
	view, ok := TenantSharedNode(snapshots, model.Runtime{}, "default")
	if !ok || view.Name != SharedNodeName || view.RuntimeID != SharedRuntimeID || view.Status != "ready" ||
		view.Region != SharedNodeRegion || view.CreatedAt == nil || !view.CreatedAt.Equal(earliest) {
		t.Fatalf("unexpected shared node %#v", view)
	}
	if len(view.Workloads) != 1 || view.Workloads[0].PodCount != 3 || len(view.Workloads[0].Pods) != 3 || view.Workloads[0].Pods[0].Name != "pod-a" {
		t.Fatalf("unexpected merged workloads %#v", view.Workloads)
	}
	if pods[0].Name != "pod-c" || pods[1].Name != "pod-b" || pods[:3][2].Name != "" {
		t.Fatalf("projection changed the source Pod summaries %#v", pods[:3])
	}
}
