package api

import (
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestClusterWorkloadResourcesAreNodeLocalAndPreserveMissingMetrics(t *testing.T) {
	resolver := clusterWorkloadResolver{appsByID: map[string]model.App{"app-a": {ID: "app-a", Name: "app-a"}}}
	makePod := func(name, uid string) clusterNodePod {
		pod := clusterNodePod{}
		pod.Metadata.Name, pod.Metadata.Namespace, pod.Metadata.UID = name, "test", uid
		pod.Metadata.Labels = map[string]string{"fugue.pro/app-id": "app-a"}
		pod.Spec.Containers = []clusterNodeContainer{{Resources: clusterNodeResourceRequirements{Requests: map[string]string{"cpu": "75m", "memory": "128Mi"}}}}
		return pod
	}
	sample := func(pod clusterNodePod, cpu, memory uint64) kubeNodeSummaryPod {
		return kubeNodeSummaryPod{
			PodRef: kubeNodeSummaryPodRef{Name: pod.Metadata.Name, Namespace: pod.Metadata.Namespace, UID: pod.Metadata.UID},
			CPU:    kubeNodeSummaryCPU{UsageNanoCores: &cpu},
			Memory: kubeNodeSummaryMem{WorkingSetBytes: &memory},
		}
	}
	podA, podB, remote := makePod("pod-a", "uid-a"), makePod("pod-b", "uid-b"), makePod("pod-remote", "uid-remote")
	statsA, statsB := sample(podA, 600_000, 1<<20), sample(podB, 600_000, 2<<20)
	statsB.Memory.UsageBytes, statsB.Memory.WorkingSetBytes = statsB.Memory.WorkingSetBytes, nil
	check := func(samples []kubeNodeSummaryPod, cpu, memory *int64) {
		t.Helper()
		rows := resolver.resolve(clusterNodeSnapshot{pods: []clusterNodePod{podA, podB}, summary: &kubeNodeSummary{Pods: samples}})
		testkit.Requiref(t, !(len(rows) != 1 || rows[0].PodCount != 2), "expected the two local Pods, got %#v", rows)
		w := rows[0]
		requireWorkloadMetric(t, w.RequestedCPUMilliCores, int64Ptr(150))
		requireWorkloadMetric(t, w.RequestedMemoryBytes, int64Ptr(256<<20))
		requireWorkloadMetric(t, w.UsedCPUMilliCores, cpu)
		requireWorkloadMetric(t, w.UsedMemoryBytes, memory)
	}
	check([]kubeNodeSummaryPod{statsA, statsB, sample(remote, 5_000_000_000, 1<<30)}, int64Ptr(1), int64Ptr(3<<20))
	statsB.CPU.UsageNanoCores = nil
	check([]kubeNodeSummaryPod{statsA, statsB}, nil, int64Ptr(3<<20))
	statsB.PodRef.UID = "predecessor"
	check([]kubeNodeSummaryPod{statsA, statsB}, nil, nil)
	check(nil, nil, nil)
	check([]kubeNodeSummaryPod{sample(podA, 0, 0), sample(podB, 0, 0)}, int64Ptr(0), int64Ptr(0))
}

func requireWorkloadMetric(t *testing.T, got, want *int64) {
	t.Helper()
	if (got == nil) != (want == nil) || (want != nil && *got != *want) {
		t.Fatalf("got %v, want %v", metricValue(got), metricValue(want))
	}
}

func metricValue(value *int64) any {
	if value == nil {
		return nil
	}
	return *value
}
