package sourceimport

import (
	"fugue/internal/testkit"
	"testing"
	"time"
)

func TestBuilderReservationAccountingUsesOnlyMatchingPodRequestsAndUsage(t *testing.T) {
	t.Parallel()
	acquired := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	deletionTime := acquired.Add(time.Minute)
	const gib = int64(1 << 30)
	reservation := builderReservation{
		Name: "build-one", NodeName: "worker", Attempt: "current-attempt", AcquiredAt: acquired,
		Demand: builderResourceDemand{CPUMilli: 500, MemoryBytes: 8 * gib, EphemeralBytes: 3 * gib},
	}
	for _, tc := range []struct {
		name, node, namespace, phase, attempt, reservationAttempt, statsUID string
		createdAt                                                           time.Time
		deletingAt                                                          *time.Time
		counted, matched, measured                                          bool
	}{
		{name: "assigned pod before stats", counted: true, matched: true, node: "worker"},
		{name: "partial request and measured use", counted: true, matched: true, measured: true, statsUID: "pod-uid", node: "worker"},
		{name: "same names with old metrics UID", counted: true, matched: true, statsUID: "old-pod-uid", node: "worker"},
		{name: "unassigned pod", phase: "Pending"},
		{name: "wrong node", node: "other-worker"},
		{name: "wrong namespace", node: "worker", namespace: "tenant", counted: true},
		{name: "failed pod", node: "worker", phase: "Failed"},
		{name: "finished pod", node: "worker", phase: "Succeeded"},
		{name: "terminating pod", node: "worker", deletingAt: &deletionTime, counted: true},
		{name: "old attempt with same job name", node: "worker", attempt: "old-attempt", counted: true},
		{name: "legacy build with confirmed creation order", node: "worker", reservationAttempt: "legacy", createdAt: acquired.Add(time.Second), counted: true, matched: true},
		{name: "legacy pod from before acquisition", node: "worker", reservationAttempt: "legacy", createdAt: acquired.Add(-time.Second), counted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lease := reservation
			attempt := tc.attempt
			if tc.reservationAttempt == "legacy" {
				lease.Attempt = ""
			} else if attempt == "" {
				attempt = lease.Attempt
			}
			phase := tc.phase
			if phase == "" {
				phase = "Running"
			}
			pod := builderTestPod(tc.node, phase, "250m", "8Gi", "1Gi")
			pod.Metadata.Namespace = tc.namespace
			if pod.Metadata.Namespace == "" {
				pod.Metadata.Namespace = "build-system"
			}
			pod.Metadata.UID = "pod-uid"
			pod.Metadata.CreationTimestamp = tc.createdAt
			pod.Metadata.DeletionTimestamp = tc.deletingAt
			pod.Metadata.Annotations = map[string]string{builderAnnotationAttempt: attempt}
			pod.Metadata.OwnerReferences = []builderKubePodOwner{{APIVersion: "batch/v1", Kind: "Job", Name: "build-one", UID: "job-uid", Controller: true}}
			cpu, mem, storage := uint64(200_000_000), uint64(4*gib), uint64(3*gib)
			summary := &builderKubeNodeSummary{Pods: []builderKubeSummaryPod{{
				PodRef:           builderKubeSummaryPodRef{Namespace: "build-system", UID: tc.statsUID},
				CPU:              builderKubeSummaryCPU{UsageNanoCores: &cpu},
				Memory:           builderKubeSummaryMem{WorkingSetBytes: &mem},
				EphemeralStorage: builderKubeSummaryFS{UsedBytes: &storage},
			}}}
			node := builderNodeSnapshot{Name: "worker", Used: builderResourceDemand{CPUMilli: 100, MemoryBytes: 5 * gib, EphemeralBytes: 2 * gib}}
			node.observePodRequests("build-system", []builderKubePod{pod}, summary)
			if got := node.Requested.MemoryBytes == 8*gib; got != tc.counted {
				t.Fatalf("Pod request counted=%t, want %t", got, tc.counted)
			}
			physical, requested, filesystem := node.unaccountedReservations([]builderReservation{lease})
			wantPhysical, wantRequested := lease.Demand, lease.Demand
			if tc.matched {
				wantRequested = builderResourceDemand{CPUMilli: 250, EphemeralBytes: 2 * gib}
			}
			if tc.measured {
				wantPhysical = builderResourceDemand{CPUMilli: 400, MemoryBytes: 4 * gib, EphemeralBytes: gib}
			}
			testkit.Requiref(t, !(physical != wantPhysical || requested != wantRequested || filesystem != 3*gib), "physical=%+v, requested=%+v, filesystem=%d; want %+v, %+v, %d", physical, requested, filesystem, wantPhysical, wantRequested, 3*gib)
		})
	}
}
