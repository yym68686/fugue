package api

import (
	"maps"
	"slices"
	"time"

	"fugue/internal/api/internal/clusterinventory"
	"fugue/internal/model"
)

func newClusterInventory(ttl time.Duration, now func() time.Time) clusterinventory.Inventory[[]clusterNodeSnapshot] {
	return clusterinventory.New(ttl, now, detachClusterInventory)
}

// detachClusterInventory is the Kubernetes adapter for the inventory's owned
// snapshots. It retains raw observation fields without handing out references
// to the cached Kubernetes response or the API's projected node.
func detachClusterInventory(in []clusterNodeSnapshot) []clusterNodeSnapshot {
	out := slices.Clone(in)
	for i := range out {
		snapshot := &out[i]
		snapshot.node = detachClusterNodeView(snapshot.node)
		snapshot.labels = maps.Clone(snapshot.labels)
		snapshot.taints = slices.Clone(snapshot.taints)
		snapshot.pods = slices.Clone(snapshot.pods)
		for j := range snapshot.pods {
			pod := &snapshot.pods[j]
			pod.Metadata.Labels = maps.Clone(pod.Metadata.Labels)
			pod.Spec.InitContainers = detachClusterContainers(pod.Spec.InitContainers)
			pod.Spec.Containers = detachClusterContainers(pod.Spec.Containers)
			pod.Spec.Resources = pod.Spec.Resources.DeepCopy()
			pod.Spec.Overhead = pod.Spec.Overhead.DeepCopy()
		}
		snapshot.summary = detachKubeSummary(snapshot.summary)
	}
	return out
}

func detachClusterNodeView(node model.ClusterNode) model.ClusterNode {
	node.ObservedAt, node.CreatedAt = clusterValueCopy(node.ObservedAt), clusterValueCopy(node.CreatedAt)
	node.Roles = slices.Clone(node.Roles)
	node.Conditions = maps.Clone(node.Conditions)
	for name, condition := range node.Conditions {
		condition.LastTransitionAt = clusterValueCopy(condition.LastTransitionAt)
		node.Conditions[name] = condition
	}
	if cpu := clusterValueCopy(node.CPU); cpu != nil {
		cpu.CapacityMilliCores = clusterValueCopy(cpu.CapacityMilliCores)
		cpu.AllocatableMilliCores = clusterValueCopy(cpu.AllocatableMilliCores)
		cpu.UsedMilliCores = clusterValueCopy(cpu.UsedMilliCores)
		cpu.UsagePercent = clusterValueCopy(cpu.UsagePercent)
		cpu.RequestedMilliCores = clusterValueCopy(cpu.RequestedMilliCores)
		cpu.RequestPercent = clusterValueCopy(cpu.RequestPercent)
		cpu.SchedulableFreeMilliCores = clusterValueCopy(cpu.SchedulableFreeMilliCores)
		node.CPU = cpu
	}
	if mem := clusterValueCopy(node.Memory); mem != nil {
		mem.CapacityBytes = clusterValueCopy(mem.CapacityBytes)
		mem.AllocatableBytes = clusterValueCopy(mem.AllocatableBytes)
		mem.UsedBytes = clusterValueCopy(mem.UsedBytes)
		mem.UsagePercent = clusterValueCopy(mem.UsagePercent)
		mem.RequestedBytes = clusterValueCopy(mem.RequestedBytes)
		mem.RequestPercent = clusterValueCopy(mem.RequestPercent)
		mem.SchedulableFreeBytes = clusterValueCopy(mem.SchedulableFreeBytes)
		node.Memory = mem
	}
	node.EphemeralStorage = detachClusterStorageStats(node.EphemeralStorage)
	node.ImageFilesystem = detachClusterStorageStats(node.ImageFilesystem)
	node.Machine, node.Policy = clusterValueCopy(node.Machine), clusterValueCopy(node.Policy)
	node.Workloads = slices.Clone(node.Workloads)
	for i := range node.Workloads {
		workload := &node.Workloads[i]
		workload.Pods = slices.Clone(workload.Pods)
		workload.RequestedCPUMilliCores = clusterValueCopy(workload.RequestedCPUMilliCores)
		workload.UsedCPUMilliCores = clusterValueCopy(workload.UsedCPUMilliCores)
		workload.RequestedMemoryBytes = clusterValueCopy(workload.RequestedMemoryBytes)
		workload.UsedMemoryBytes = clusterValueCopy(workload.UsedMemoryBytes)
	}
	return node
}

func detachClusterStorageStats(in *model.ClusterNodeStorageStats) *model.ClusterNodeStorageStats {
	out := clusterValueCopy(in)
	if out != nil {
		out.CapacityBytes = clusterValueCopy(out.CapacityBytes)
		out.AllocatableBytes = clusterValueCopy(out.AllocatableBytes)
		out.UsedBytes = clusterValueCopy(out.UsedBytes)
		out.UsagePercent = clusterValueCopy(out.UsagePercent)
		out.RequestedBytes = clusterValueCopy(out.RequestedBytes)
		out.RequestPercent = clusterValueCopy(out.RequestPercent)
		out.SchedulableFreeBytes = clusterValueCopy(out.SchedulableFreeBytes)
	}
	return out
}

func detachClusterContainers(in []clusterNodeContainer) []clusterNodeContainer {
	out := slices.Clone(in)
	for i := range out {
		out[i].Resources.Requests = maps.Clone(out[i].Resources.Requests)
	}
	return out
}

func detachKubeSummary(in *kubeNodeSummary) *kubeNodeSummary {
	out := clusterValueCopy(in)
	if out == nil {
		return nil
	}
	out.Node.CPU, out.Node.Memory = detachKubeCPU(out.Node.CPU), detachKubeMemory(out.Node.Memory)
	out.Node.FS, out.Node.Runtime.ImageFS = detachKubeFS(out.Node.FS), detachKubeFS(out.Node.Runtime.ImageFS)
	out.Pods = slices.Clone(out.Pods)
	for i := range out.Pods {
		pod := &out.Pods[i]
		pod.CPU, pod.Memory = detachKubeCPU(pod.CPU), detachKubeMemory(pod.Memory)
		pod.EphemeralStorage = detachKubeFS(pod.EphemeralStorage)
		pod.Containers = slices.Clone(pod.Containers)
		for j := range pod.Containers {
			c := &pod.Containers[j]
			c.CPU, c.Memory = detachKubeCPU(c.CPU), detachKubeMemory(c.Memory)
		}
		pod.Volumes = slices.Clone(pod.Volumes)
		for j := range pod.Volumes {
			v := &pod.Volumes[j]
			v.PVCRef = clusterValueCopy(v.PVCRef)
			v.AvailableBytes = clusterValueCopy(v.AvailableBytes)
			v.CapacityBytes = clusterValueCopy(v.CapacityBytes)
			v.UsedBytes = clusterValueCopy(v.UsedBytes)
		}
	}
	return out
}

func detachKubeCPU(v kubeNodeSummaryCPU) kubeNodeSummaryCPU {
	v.UsageNanoCores = clusterValueCopy(v.UsageNanoCores)
	return v
}

func detachKubeMemory(v kubeNodeSummaryMem) kubeNodeSummaryMem {
	v.AvailableBytes = clusterValueCopy(v.AvailableBytes)
	v.UsageBytes = clusterValueCopy(v.UsageBytes)
	v.WorkingSetBytes = clusterValueCopy(v.WorkingSetBytes)
	return v
}

func detachKubeFS(v kubeNodeSummaryFS) kubeNodeSummaryFS {
	v.AvailableBytes = clusterValueCopy(v.AvailableBytes)
	v.CapacityBytes = clusterValueCopy(v.CapacityBytes)
	v.UsedBytes = clusterValueCopy(v.UsedBytes)
	return v
}

func clusterValueCopy[T any](in *T) *T {
	if in == nil {
		return nil
	}
	out := *in
	return &out
}
