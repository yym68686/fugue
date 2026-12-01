package sourceimport

import (
	"math"
	"strings"
	"time"
)

type builderPodObservation struct {
	attempt   string
	createdAt time.Time
	requested builderResourceDemand
	used      builderResourceDemand
}

func (node *builderNodeSnapshot) observePodRequests(namespace string, pods []builderKubePod, summary *builderKubeNodeSummary) {
	statsByUID := make(map[string]builderKubeSummaryPod)
	if summary != nil {
		for _, stats := range summary.Pods {
			if stats.PodRef.Namespace == namespace && stats.PodRef.UID != "" {
				statsByUID[stats.PodRef.UID] = stats
			}
		}
	}
	for _, pod := range pods {
		if node.Name == "" || pod.Spec.NodeName != node.Name || strings.EqualFold(pod.Status.Phase, "Succeeded") || strings.EqualFold(pod.Status.Phase, "Failed") {
			continue
		}
		requested := builderPodRequestedResources(pod)
		node.Requested = builderAddDemand(node.Requested, requested)
		if pod.Metadata.Namespace != namespace || pod.Metadata.DeletionTimestamp != nil {
			continue
		}
		for _, owner := range pod.Metadata.OwnerReferences {
			if owner.APIVersion != "batch/v1" || owner.Kind != "Job" || !owner.Controller || owner.Name == "" || owner.UID == "" {
				continue
			}
			if node.BuilderPods == nil {
				node.BuilderPods = make(map[string][]builderPodObservation)
			}
			node.BuilderPods[owner.Name] = append(node.BuilderPods[owner.Name], builderPodObservation{
				attempt:   pod.Metadata.Annotations[builderAnnotationAttempt],
				createdAt: pod.Metadata.CreationTimestamp,
				requested: requested,
				used:      builderPodMeasuredResources(statsByUID[pod.Metadata.UID]),
			})
			break
		}
	}
}

func builderPodMeasuredResources(stats builderKubeSummaryPod) builderResourceDemand {
	var used builderResourceDemand
	if stats.CPU.UsageNanoCores != nil {
		used.CPUMilli = int64(math.Round(float64(*stats.CPU.UsageNanoCores) / 1_000_000))
	}
	if stats.Memory.WorkingSetBytes != nil {
		used.MemoryBytes = int64(*stats.Memory.WorkingSetBytes)
	}
	if stats.EphemeralStorage.UsedBytes != nil {
		used.EphemeralBytes = int64(*stats.EphemeralStorage.UsedBytes)
	}
	return used
}

func (node builderNodeSnapshot) unaccountedReservations(reservations []builderReservation) (physical, schedulable builderResourceDemand, filesystem int64) {
	var totalDemand, observedUsage builderResourceDemand
	for _, reservation := range reservations {
		var requested, used builderResourceDemand
		for _, pod := range node.BuilderPods[reservation.Name] {
			if !pod.matchesReservation(reservation) {
				continue
			}
			requested = builderAddDemand(requested, pod.requested)
			used = builderAddDemand(used, pod.used)
		}
		totalDemand = builderAddDemand(totalDemand, reservation.Demand)
		observedUsage = builderAddDemand(observedUsage, builderMinDemand(reservation.Demand, used))
		schedulable = builderAddDemand(schedulable, builderMaxDemand(builderResourceDemand{}, builderSubtractDemand(reservation.Demand, requested)))
		filesystem += reservation.Demand.EphemeralBytes
	}
	physical = builderSubtractDemand(totalDemand, builderMinDemand(observedUsage, node.Used))
	return physical, schedulable, filesystem
}

func builderMinDemand(left, right builderResourceDemand) builderResourceDemand {
	return builderResourceDemand{
		CPUMilli:       min(left.CPUMilli, right.CPUMilli),
		MemoryBytes:    min(left.MemoryBytes, right.MemoryBytes),
		EphemeralBytes: min(left.EphemeralBytes, right.EphemeralBytes),
	}
}

func (pod builderPodObservation) matchesReservation(reservation builderReservation) bool {
	if pod.attempt != "" || reservation.Attempt != "" {
		return pod.attempt != "" && pod.attempt == reservation.Attempt
	}
	// In-flight jobs from older controllers have no attempt annotation. Their
	// Job owner, namespace, node, and creation after acquisition identify them.
	return !reservation.AcquiredAt.IsZero() && !pod.createdAt.IsZero() && !pod.createdAt.Before(reservation.AcquiredAt)
}
