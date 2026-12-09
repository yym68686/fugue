package clusterinventory

import (
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestTenantSharedNodeMergesWorkloadsWithoutChangingSnapshots(t *testing.T) {
	earliest := time.Date(2026, 1, 2, 2, 0, 0, 0, time.UTC)
	later := earliest.Add(time.Hour)
	pods := make([]model.ClusterNodeWorkloadPod, 2, 3)
	pods[0].Name, pods[1].Name = "pod-c", "pod-b"
	workload := model.ClusterNodeWorkload{Kind: "app", ID: "test-app", Name: "test-app", PodCount: 2, Pods: pods}
	reqFirst, reqSecond, memFirst := int64(200), int64(100), int64(400)
	workload.RequestedCPUMilliCores, workload.UsedMemoryBytes = &reqFirst, &memFirst
	snapshots := []SharedNode{
		{Status: "not-ready", Region: "West", CountryCode: "us", CreatedAt: &later, Workloads: []model.ClusterNodeWorkload{workload}},
		{Status: "ready", Region: "East", CountryCode: "ca", CreatedAt: &earliest, Workloads: []model.ClusterNodeWorkload{{
			Kind: "app", ID: "test-app", Name: "test-app", PodCount: 1, Pods: []model.ClusterNodeWorkloadPod{{Name: "pod-a"}},
			RequestedCPUMilliCores: &reqSecond,
		}}},
	}
	view, ok := TenantSharedNode(snapshots, model.Runtime{}, "default")
	testkit.Requiref(t, !(!ok || view.Name != SharedNodeName || view.RuntimeID != SharedRuntimeID || view.Status != "ready" ||
		view.Region != SharedNodeRegion || view.CreatedAt == nil || !view.CreatedAt.Equal(earliest)), "unexpected shared node %#v", view)
	testkit.Requiref(t, !(len(view.Workloads) != 1 || view.Workloads[0].PodCount != 3 || len(view.Workloads[0].Pods) != 3 || view.Workloads[0].Pods[0].Name != "pod-a"), "unexpected merged workloads %#v", view.Workloads)
	testkit.Requiref(t, !(pods[0].Name != "pod-c" || pods[1].Name != "pod-b" || pods[:3][2].Name != ""), "projection changed the source Pod summaries %#v", pods[:3])
	merged := view.Workloads[0]
	testkit.Requiref(t, !(merged.RequestedCPUMilliCores == nil || *merged.RequestedCPUMilliCores != 300 ||
		merged.UsedMemoryBytes != nil || *workload.RequestedCPUMilliCores != 200), "unexpected merged resource metrics %#v", merged)
}
