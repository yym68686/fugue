package api

import "fugue/internal/model"

type clusterWorkloadResources struct {
	cpuRequested, memoryRequested int64
	cpuNanoUsed                   uint64
	memoryUsed                    int64
	cpuMissing, memoryMissing     bool
}

func (r *clusterWorkloadResources) addPod(pod clusterNodePod, sample kubeNodeSummaryPod) {
	requests := clusterNodeSinglePodRequests(pod)
	r.cpuRequested += requests.cpuMilliCores
	r.memoryRequested += requests.memoryBytes

	// A recreated StatefulSet Pod can have the same name but different usage.
	// Do not attribute its predecessor's sample to the current Pod.
	if pod.Metadata.UID != sample.PodRef.UID {
		r.cpuMissing, r.memoryMissing = true, true
		return
	}
	if cpu := sample.CPU.UsageNanoCores; cpu != nil {
		r.cpuNanoUsed += *cpu
	} else {
		r.cpuMissing = true
	}
	if memory := kubeSummaryMemoryUsage(sample.Memory); memory != nil {
		r.memoryUsed += *memory
	} else {
		r.memoryMissing = true
	}
}

func (r clusterWorkloadResources) apply(workload *model.ClusterNodeWorkload) {
	workload.RequestedCPUMilliCores = &r.cpuRequested
	workload.RequestedMemoryBytes = &r.memoryRequested
	if !r.cpuMissing {
		// Round after aggregation so small Pods do not distort the total.
		workload.UsedCPUMilliCores = kubeSummaryCPUMilliUsage(kubeNodeSummaryCPU{UsageNanoCores: &r.cpuNanoUsed})
	}
	if !r.memoryMissing {
		workload.UsedMemoryBytes = &r.memoryUsed
	}
}
