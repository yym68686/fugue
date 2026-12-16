package sourceimport

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha1"

	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"fugue/internal/kubeauth"
	"fugue/internal/model"
	"fugue/internal/runtime"

	"k8s.io/apimachinery/pkg/api/resource"
)

const (
	builderHostnameLabelKey          = "kubernetes.io/hostname"
	builderNodeLockLeaseDuration     = 20 * time.Second
	builderReservationLabelSelector  = "app.kubernetes.io/managed-by=fugue,app.kubernetes.io/component=builder-reservation"
	builderNodeLockLabelSelector     = "app.kubernetes.io/managed-by=fugue,app.kubernetes.io/component=builder-node-lock"
	builderReservationComponentValue = "builder-reservation"
	builderNodeLockComponentValue    = "builder-node-lock"
	builderAnnotationNodeName        = "fugue.pro/builder-node-name"
	builderAnnotationCPUMilli        = "fugue.pro/builder-cpu-milli"
	builderAnnotationMemoryBytes     = "fugue.pro/builder-memory-bytes"
	builderAnnotationEphemeralBytes  = "fugue.pro/builder-ephemeral-bytes"
	builderAnnotationAttempt         = "fugue.pro/builder-attempt"
	builderLightEphemeralBufferBytes = int64(2 * 1024 * 1024 * 1024)
	builderHeavyEphemeralBufferBytes = int64(4 * 1024 * 1024 * 1024)
	builderLightMemoryBufferBytes    = int64(512 * 1024 * 1024)
	builderHeavyMemoryBufferBytes    = int64(512 * 1024 * 1024)
	builderLightCPUBufferMilli       = int64(250)
	builderHeavyCPUBufferMilli       = int64(500)
	builderLightBufferPercent        = 0.10
	builderHeavyBufferPercent        = 0.15
)

var errNoBuilderPlacement = errors.New("no eligible builder nodes")

type builderJobPlacement struct {
	CandidateHostnames     []string
	PreferredHostname      string
	AllocatedDemand        builderResourceDemand
	memoryAllocationSource string
	reservationAttempt     string
	verifyReservation      func(context.Context) error
}

type builderResourceDemand struct {
	CPUMilli       int64
	MemoryBytes    int64
	EphemeralBytes int64
}

type builderCandidate struct {
	Node      builderNodeSnapshot
	Available builderResourceDemand
	Remaining builderResourceDemand
}

type builderNodeSnapshot struct {
	Name                     string
	Hostname                 string
	Labels                   map[string]string
	Taints                   []builderKubeNodeTaint
	Ready                    bool
	DiskPressure             bool
	SummaryLoaded            bool
	Allocatable              builderResourceDemand
	Used                     builderResourceDemand
	Requested                builderResourceDemand
	FilesystemAvailableBytes int64
	BuilderPods              map[string][]builderPodObservation
}

type builderNodeObservation struct {
	ObservedAt time.Time
	Snapshots  []builderNodeSnapshot
	Errors     map[string]string
}

// A capacity rejection is transient within the selection window. It is not a
// policy refusal, even when a prior OOM raised the minimum admission demand.
type builderPlacementError struct {
	cause            error
	capacityPending  bool
	Inspection       model.BuilderPlacementInspection
	Policy           BuilderPodPolicy
	PreviousOOMBytes int64
	MissingEvidence  []string
}

func (e *builderPlacementError) Error() string { return e.cause.Error() }
func (e *builderPlacementError) Unwrap() error { return e.cause }

func (s *builderScheduler) placementError(cause error, observation builderNodeObservation, reservations []builderReservation) *builderPlacementError {
	return &builderPlacementError{cause: cause, Inspection: s.placementInspection(observation, reservations, nil, ""), Policy: s.policy, PreviousOOMBytes: s.previousOOMBytes}
}

type builderReservation struct {
	Name       string
	NodeName   string
	Attempt    string
	Demand     builderResourceDemand
	AcquiredAt time.Time
	RenewedAt  time.Time
	ExpiresAt  time.Time
}

type builderNodeLock struct {
	Name           string
	NodeName       string
	HolderIdentity string
	RenewedAt      time.Time
	ExpiresAt      time.Time
}

type builderScheduler struct {
	client                   *builderKubeClient
	namespace                string
	policy                   BuilderPodPolicy
	profile                  builderWorkloadProfile
	demand                   builderResourceDemand
	requiredNodeLabels       map[string]string
	candidateCount           int
	selectionTimeout         time.Duration
	retryInterval            time.Duration
	reservationLeaseDuration time.Duration
	reservationHolder        string
	previousOOMBytes         int64
}

type builderKubeClient struct {
	client      *http.Client
	baseURL     string
	bearerToken string
	namespace   string
}

type builderKubeNodeList struct {
	Items []builderKubeNode `json:"items"`
}

type builderKubePodList struct {
	Items []builderKubePod `json:"items"`
}

type builderKubePod struct {
	Metadata struct {
		Namespace         string                `json:"namespace,omitempty"`
		UID               string                `json:"uid,omitempty"`
		CreationTimestamp time.Time             `json:"creationTimestamp,omitempty"`
		DeletionTimestamp *time.Time            `json:"deletionTimestamp,omitempty"`
		Annotations       map[string]string     `json:"annotations,omitempty"`
		OwnerReferences   []builderKubePodOwner `json:"ownerReferences,omitempty"`
	} `json:"metadata"`
	Spec struct {
		NodeName       string                     `json:"nodeName,omitempty"`
		Containers     []builderKubeContainer     `json:"containers,omitempty"`
		InitContainers []builderKubeInitContainer `json:"initContainers,omitempty"`
		Overhead       map[string]string          `json:"overhead,omitempty"`
	} `json:"spec"`
	Status struct {
		Phase string `json:"phase,omitempty"`
	} `json:"status"`
}

type builderKubePodOwner struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Name       string `json:"name"`
	UID        string `json:"uid"`
	Controller bool   `json:"controller"`
}

type builderKubeContainer struct {
	Resources struct {
		Requests map[string]string `json:"requests,omitempty"`
	} `json:"resources,omitempty"`
}

type builderKubeInitContainer struct {
	Resources struct {
		Requests map[string]string `json:"requests,omitempty"`
	} `json:"resources,omitempty"`
	RestartPolicy string `json:"restartPolicy,omitempty"`
}

type builderKubeNode struct {
	Metadata struct {
		Name   string            `json:"name"`
		Labels map[string]string `json:"labels"`
	} `json:"metadata"`
	Spec struct {
		Taints []builderKubeNodeTaint `json:"taints"`
	} `json:"spec"`
	Status struct {
		Conditions  []builderKubeNodeCondition `json:"conditions"`
		Allocatable map[string]string          `json:"allocatable"`
	} `json:"status"`
}

type builderKubeNodeTaint struct {
	Key    string `json:"key"`
	Value  string `json:"value,omitempty"`
	Effect string `json:"effect,omitempty"`
}

type builderKubeNodeCondition struct {
	Type   string `json:"type"`
	Status string `json:"status"`
}

type builderKubeNodeSummary struct {
	Node builderKubeSummaryNode  `json:"node"`
	Pods []builderKubeSummaryPod `json:"pods,omitempty"`
}

type builderKubeSummaryNode struct {
	CPU    builderKubeSummaryCPU `json:"cpu,omitempty"`
	Memory builderKubeSummaryMem `json:"memory,omitempty"`
	FS     builderKubeSummaryFS  `json:"fs,omitempty"`
}

type builderKubeSummaryCPU struct {
	UsageNanoCores *uint64 `json:"usageNanoCores,omitempty"`
}

type builderKubeSummaryMem struct {
	AvailableBytes  *uint64 `json:"availableBytes,omitempty"`
	UsageBytes      *uint64 `json:"usageBytes,omitempty"`
	WorkingSetBytes *uint64 `json:"workingSetBytes,omitempty"`
}

type builderKubeSummaryFS struct {
	AvailableBytes *uint64 `json:"availableBytes,omitempty"`
	CapacityBytes  *uint64 `json:"capacityBytes,omitempty"`
	UsedBytes      *uint64 `json:"usedBytes,omitempty"`
}

type builderKubeSummaryPod struct {
	PodRef           builderKubeSummaryPodRef `json:"podRef"`
	CPU              builderKubeSummaryCPU    `json:"cpu,omitempty"`
	Memory           builderKubeSummaryMem    `json:"memory,omitempty"`
	EphemeralStorage builderKubeSummaryFS     `json:"ephemeral-storage,omitempty"`
}

type builderKubeSummaryPodRef struct {
	Name      string `json:"name,omitempty"`
	Namespace string `json:"namespace,omitempty"`
	UID       string `json:"uid,omitempty"`
}

type builderKubeLeaseList struct {
	Items []builderKubeLease `json:"items"`
}

type builderKubeLease struct {
	APIVersion string `json:"apiVersion,omitempty"`
	Kind       string `json:"kind,omitempty"`
	Metadata   struct {
		Name            string            `json:"name,omitempty"`
		Namespace       string            `json:"namespace,omitempty"`
		ResourceVersion string            `json:"resourceVersion,omitempty"`
		UID             string            `json:"uid,omitempty"`
		Labels          map[string]string `json:"labels,omitempty"`
		Annotations     map[string]string `json:"annotations,omitempty"`
	} `json:"metadata"`
	Spec builderKubeLeaseSpec `json:"spec"`
}

type builderKubeLeaseSpec struct {
	HolderIdentity       string `json:"holderIdentity,omitempty"`
	LeaseDurationSeconds int    `json:"leaseDurationSeconds,omitempty"`
	AcquireTime          string `json:"acquireTime,omitempty"`
	RenewTime            string `json:"renewTime,omitempty"`
}

type builderKubeStatusError struct {
	Method     string
	APIPath    string
	StatusCode int
	Body       string
}

func (e *builderKubeStatusError) Error() string {
	return fmt.Sprintf(
		"kubernetes request %s %s failed: status=%d body=%s",
		e.Method,
		e.APIPath,
		e.StatusCode,
		strings.TrimSpace(e.Body),
	)
}

func acquireBuilderPlacement(ctx context.Context, namespace, jobName string, policy BuilderPodPolicy, profile builderWorkloadProfile, requiredNodeLabels map[string]string) (builderJobPlacement, func(), error) {
	limit, err := loadBuilderOOMLimit(ctx, profile)
	if err != nil {
		return builderJobPlacement{}, nil, err
	}
	policy, err = builderPolicyAfterOOM(policy, profile, limit)
	if err != nil {
		return builderJobPlacement{}, nil, err
	}
	scheduler, err := newBuilderScheduler(namespace, policy, profile, requiredNodeLabels)
	if err != nil {
		return builderJobPlacement{}, nil, err
	}
	if err := scheduler.reconcileReservations(ctx, time.Now()); err != nil {
		log.Printf("builder reservation recovery deferred err=%v", err)
	}
	placement, reservationName, err := scheduler.reservePlacement(ctx, jobName)
	if err != nil {
		return builderJobPlacement{}, nil, err
	}
	stopRenewal := scheduler.startReservationRenewal(reservationName)
	placement.reservationAttempt = scheduler.reservationHolderFor(reservationName)
	placement.verifyReservation = func(ctx context.Context) error {
		return scheduler.renewReservation(ctx, reservationName)
	}
	var releaseOnce sync.Once
	return placement, func() {
		releaseOnce.Do(func() {
			stopRenewal()
			releaseCtx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
			defer cancel()
			if err := scheduler.releaseReservationWithRetry(releaseCtx, reservationName, time.Second); err != nil {
				log.Printf("builder reservation release deferred reservation=%s err=%v", reservationName, err)
			}
		})
	}, nil
}

func (s *builderScheduler) startReservationRenewal(reservationName string) func() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	interval := s.reservationLeaseDuration / 3
	if interval <= 0 || interval > 30*time.Second {
		interval = 30 * time.Second
	}
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				renewCtx, renewCancel := context.WithTimeout(ctx, 10*time.Second)
				err := s.renewReservation(renewCtx, reservationName)
				renewCancel()
				if err != nil && ctx.Err() == nil {
					log.Printf("builder reservation renewal failed reservation=%s err=%v", reservationName, err)
				}
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

func (s *builderScheduler) renewReservation(ctx context.Context, reservationName string) error {
	lease, found, err := s.client.getLease(ctx, reservationName)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("builder reservation %s disappeared", reservationName)
	}
	if lease.Spec.HolderIdentity != s.reservationHolderFor(reservationName) {
		return fmt.Errorf("builder reservation %s changed owner", reservationName)
	}
	lease.Spec.RenewTime = formatKubeTimestamp(time.Now())
	return s.client.updateLease(ctx, lease)
}

func newBuilderScheduler(namespace string, policy BuilderPodPolicy, profile builderWorkloadProfile, requiredNodeLabels map[string]string) (*builderScheduler, error) {
	client, err := newBuilderKubeClient(namespace)
	if err != nil {
		return nil, err
	}
	policy = normalizeBuilderPodPolicy(policy)
	demand, err := builderDemandForProfile(policy, profile)
	if err != nil {
		return nil, err
	}
	return &builderScheduler{
		client:                   client,
		namespace:                strings.TrimSpace(namespace),
		policy:                   policy,
		profile:                  profile,
		demand:                   demand,
		requiredNodeLabels:       cloneBuilderStringMap(requiredNodeLabels),
		candidateCount:           policy.CandidateCount,
		selectionTimeout:         time.Duration(policy.SelectionTimeoutSeconds) * time.Second,
		retryInterval:            time.Duration(policy.RetryIntervalSeconds) * time.Second,
		reservationLeaseDuration: time.Duration(policy.ReservationLeaseDurationSecs) * time.Second,
		reservationHolder:        "builder-" + rand.Text(),
	}, nil
}

func (s *builderScheduler) reservePlacement(ctx context.Context, jobName string) (builderJobPlacement, string, error) {
	selectionCtx, cancel := context.WithTimeout(ctx, s.selectionTimeout)
	defer cancel()
	lastRecovery := time.Now()
	var lastErr error
	for {
		placement, reservationName, err := s.tryReservePlacement(selectionCtx, jobName)
		if err == nil {
			return placement, reservationName, nil
		}
		if selectionCtx.Err() == nil || lastErr == nil {
			lastErr = err
		}
		var admission *BuilderMemoryAdmissionError
		if errors.As(err, &admission) {
			return builderJobPlacement{}, "", err
		}
		if selectionCtx.Err() != nil {
			if ctx.Err() != nil {
				lastErr = errors.Join(lastErr, ctx.Err())
			}
			return builderJobPlacement{}, "", lastErr
		}
		if time.Since(lastRecovery) >= 30*time.Second {
			if err := s.reconcileReservations(selectionCtx, time.Now()); err != nil {
				log.Printf("builder reservation recovery deferred err=%v", err)
			}
			lastRecovery = time.Now()
		}
		timer := time.NewTimer(s.retryInterval)
		select {
		case <-selectionCtx.Done():
			timer.Stop()
			if ctx.Err() != nil {
				lastErr = errors.Join(lastErr, ctx.Err())
			}
			return builderJobPlacement{}, "", lastErr
		case <-timer.C:
		}
	}
}

func (s *builderScheduler) tryReservePlacement(ctx context.Context, jobName string) (builderJobPlacement, string, error) {
	previousOOM, err := loadBuilderOOMLimit(ctx, s.profile)
	if err != nil {
		return builderJobPlacement{}, "", err
	}
	policy, err := builderPolicyAfterOOM(s.policy, s.profile, previousOOM)
	if err != nil {
		return builderJobPlacement{}, "", err
	}
	s.policy = policy
	s.previousOOMBytes = previousOOM
	s.demand, err = builderDemandForProfile(policy, s.profile)
	if err != nil {
		return builderJobPlacement{}, "", err
	}
	observation, err := s.loadNodeObservation(ctx)
	if err != nil {
		return builderJobPlacement{}, "", s.placementError(err, observation, nil)
	}
	snapshots := builderInspectionSchedulingSnapshots(s, observation.Snapshots, observation.Errors)
	complete := 0
	for _, snapshot := range snapshots {
		if s.nodeNeedsSummary(snapshot) && snapshot.SummaryLoaded {
			complete++
		}
	}
	if complete == 0 && len(observation.Errors) > 0 {
		return builderJobPlacement{}, "", s.placementError(fmt.Errorf("load builder node stats summaries: no complete eligible node observations"), observation, nil)
	}
	now := time.Now()
	reservations, err := s.listActiveReservations(ctx, now)
	if err != nil {
		failure := s.placementError(err, observation, nil)
		failure.MissingEvidence = []string{"builder_reservations"}
		return builderJobPlacement{}, "", failure
	}
	eligible := sortedBuilderCandidates(s.policy, s.profile, s.demand, snapshots, reservations, s.requiredNodeLabels)
	candidates := builderFittingCandidates(eligible, s.demand)
	candidates = builderPlacementCandidates(candidates, s.profile, s.candidateCount)
	if len(candidates) == 0 {
		if len(eligible) == 0 {
			return builderJobPlacement{}, "", s.placementError(fmt.Errorf("%w for profile %s", errNoBuilderPlacement, s.profile), observation, reservations)
		}
		failure := s.placementError(fmt.Errorf("%w: insufficient resources for profile %s (minimum cpu=%dm memory=%d bytes ephemeral=%d bytes)", errNoBuilderPlacement, s.profile, s.demand.CPUMilli, s.demand.MemoryBytes, s.demand.EphemeralBytes), observation, reservations)
		// A busy node can recover. An impossible request, missing observations
		// or a placement restriction must not turn into an endless queue.
		for _, candidate := range eligible {
			total := candidate.Node.Allocatable
			if candidate.Node.SummaryLoaded && builderDemandFits(builderSubtractDemand(total, builderSafetyBuffer(total, s.profile)), s.demand) {
				failure.capacityPending = true
				break
			}
		}
		return builderJobPlacement{}, "", failure
	}

	acquiredAnyLock := false
	for _, candidate := range candidates {
		acquired, err := s.tryAcquireNodeLock(ctx, candidate.Node.Name, jobName)
		if err != nil {
			failure := s.placementError(err, observation, reservations)
			failure.MissingEvidence = []string{"builder_node_locks"}
			return builderJobPlacement{}, "", failure
		}
		if !acquired {
			continue
		}
		acquiredAnyLock = true

		lockReleased := false
		releaseLock := func() {
			if lockReleased {
				return
			}
			lockReleased = true
			releaseCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = s.releaseNodeLock(releaseCtx, candidate.Node.Name)
		}

		refreshedObservation, err := s.loadNodeObservation(ctx)
		if err != nil {
			releaseLock()
			return builderJobPlacement{}, "", s.placementError(err, refreshedObservation, nil)
		}
		refreshedReservations, err := s.listActiveReservations(ctx, time.Now())
		if err != nil {
			releaseLock()
			failure := s.placementError(err, refreshedObservation, nil)
			failure.MissingEvidence = []string{"builder_reservations"}
			return builderJobPlacement{}, "", failure
		}
		observation, reservations = refreshedObservation, refreshedReservations
		refreshedSnapshots := builderInspectionSchedulingSnapshots(s, observation.Snapshots, observation.Errors)
		refreshedCandidates := selectBuilderCandidates(s.policy, s.profile, s.demand, refreshedSnapshots, refreshedReservations, s.requiredNodeLabels)
		refreshedCandidates = builderFittingCandidates(refreshedCandidates, s.demand)
		refreshedCandidates = builderPlacementCandidates(refreshedCandidates, s.profile, s.candidateCount)
		if !builderCandidatesContainNode(refreshedCandidates, candidate.Node.Name) {
			releaseLock()
			continue
		}

		selectedCandidate, found := builderCandidateByNodeName(refreshedCandidates, candidate.Node.Name)
		if !found {
			releaseLock()
			continue
		}
		allocatedDemand := builderAllocatedDemand(s.policy, s.profile, selectedCandidate)
		previousOOM, guardErr := loadBuilderOOMLimit(ctx, s.profile)
		if guardErr != nil {
			releaseLock()
			return builderJobPlacement{}, "", guardErr
		}
		actualLimit := allocatedDemand.MemoryBytes
		if s.profile != builderWorkloadProfileHeavy {
			actualLimit = parseBuilderBytes(s.policy.Light.Resources.Limits["memory"])
		}
		if previousOOM > 0 && actualLimit <= previousOOM {
			releaseLock()
			// The durable floor can change while we hold the node lock. Recheck
			// admission on the next selection pass instead of starting this Pod.
			continue
		}
		if !builderDemandFits(allocatedDemand, s.demand) || !builderDemandFits(selectedCandidate.Available, allocatedDemand) {
			releaseLock()
			continue
		}
		reservationName := builderReservationLeaseName(jobName)
		if err := s.upsertReservation(ctx, reservationName, candidate.Node.Name, allocatedDemand); err != nil {
			releaseLock()
			failure := s.placementError(err, observation, reservations)
			failure.MissingEvidence = []string{"builder_reservation_write"}
			return builderJobPlacement{}, "", failure
		}
		releaseLock()

		placement := buildBuilderPlacement(refreshedCandidates, candidate.Node.Name)
		placement.AllocatedDemand = allocatedDemand
		placement.memoryAllocationSource = s.policy.memoryAllocationSource
		return placement, reservationName, nil
	}

	if !acquiredAnyLock {
		failure := s.placementError(fmt.Errorf("%w after lock contention for profile %s", errNoBuilderPlacement, s.profile), observation, reservations)
		failure.MissingEvidence = []string{"builder_node_locks"}
		return builderJobPlacement{}, "", failure
	}
	return builderJobPlacement{}, "", s.placementError(fmt.Errorf("%w after candidate lock/capacity revalidation for profile %s", errNoBuilderPlacement, s.profile), observation, reservations)
}

func (s *builderScheduler) loadNodeObservation(ctx context.Context) (builderNodeObservation, error) {
	observation := builderNodeObservation{ObservedAt: time.Now().UTC(), Errors: map[string]string{}}
	nodes, err := s.client.listNodes(ctx)
	if err != nil {
		return observation, err
	}
	for _, node := range nodes {
		snapshot := builderSnapshotFromKubeNode(node)
		index := len(observation.Snapshots)
		observation.Snapshots = append(observation.Snapshots, snapshot)
		if !s.nodeNeedsSummary(snapshot) {
			continue
		}
		pods, err := s.client.listNodePods(ctx, snapshot.Name)
		if err != nil {
			observation.Errors[snapshot.Name] = fmt.Sprintf("pod requests unavailable: %v", err)
			continue
		}
		summary, err := s.client.getNodeSummary(ctx, snapshot.Name)
		if err != nil {
			observation.Errors[snapshot.Name] = fmt.Sprintf("stats summary unavailable: %v", err)
			continue
		}
		snapshot.Used = builderUsedResources(summary, snapshot.Allocatable.MemoryBytes)
		snapshot.observePodRequests(s.client.namespace, pods, summary)
		snapshot.FilesystemAvailableBytes = builderNodeFilesystemAvailableBytes(summary)
		snapshot.SummaryLoaded = true
		observation.Snapshots[index] = snapshot
	}
	return observation, nil
}

func (s *builderScheduler) loadNodeSnapshots(ctx context.Context) ([]builderNodeSnapshot, error) {
	observation, err := s.loadNodeObservation(ctx)
	if err != nil {
		return nil, err
	}
	var snapshots []builderNodeSnapshot
	for _, snapshot := range observation.Snapshots {
		if s.nodeNeedsSummary(snapshot) && observation.Errors[snapshot.Name] == "" && snapshot.SummaryLoaded {
			snapshots = append(snapshots, snapshot)
		}
	}
	if len(snapshots) == 0 && len(observation.Errors) > 0 {
		return nil, fmt.Errorf("load builder node stats summaries: no complete eligible node observations")
	}
	return snapshots, nil
}

func builderSnapshotFromKubeNode(node builderKubeNode) builderNodeSnapshot {
	snapshot := builderNodeSnapshot{
		Name:         strings.TrimSpace(node.Metadata.Name),
		Hostname:     strings.TrimSpace(node.Metadata.Labels[builderHostnameLabelKey]),
		Labels:       node.Metadata.Labels,
		Taints:       node.Spec.Taints,
		Ready:        builderNodeConditionStatus(node.Status.Conditions, "Ready"),
		DiskPressure: builderNodeConditionStatus(node.Status.Conditions, "DiskPressure"),
		Allocatable: builderResourceDemand{
			CPUMilli:       parseBuilderCPUMilli(node.Status.Allocatable["cpu"]),
			MemoryBytes:    parseBuilderBytes(node.Status.Allocatable["memory"]),
			EphemeralBytes: parseBuilderBytes(node.Status.Allocatable["ephemeral-storage"]),
		},
	}
	return snapshot
}

func (s *builderScheduler) nodeNeedsSummary(snapshot builderNodeSnapshot) bool {
	if snapshot.Name == "" || !snapshot.Ready || snapshot.DiskPressure || snapshot.Hostname == "" {
		return false
	}
	if !builderNodeEligibleForBuilders(s.policy, snapshot) {
		return false
	}
	if !builderNodeMatchesRequiredLabels(snapshot, s.requiredNodeLabels) {
		return false
	}
	return true
}

func (s *builderScheduler) listActiveReservations(ctx context.Context, now time.Time) ([]builderReservation, error) {
	leases, err := s.client.listLeases(ctx, builderReservationLabelSelector)
	if err != nil {
		return nil, err
	}
	reservations := make([]builderReservation, 0, len(leases))
	for _, lease := range leases {
		expiresAt, ok := builderLeaseExpiry(lease, now)
		if !ok || expiresAt.Before(now) {
			continue
		}
		nodeName := strings.TrimSpace(lease.Metadata.Annotations[builderAnnotationNodeName])
		if nodeName == "" {
			continue
		}
		reservations = append(reservations, builderReservation{
			Name:     strings.TrimSpace(lease.Metadata.Name),
			NodeName: nodeName,
			Attempt:  lease.Metadata.Annotations[builderAnnotationAttempt],
			Demand: builderResourceDemand{
				CPUMilli:       parseBuilderInt64(lease.Metadata.Annotations[builderAnnotationCPUMilli]),
				MemoryBytes:    parseBuilderInt64(lease.Metadata.Annotations[builderAnnotationMemoryBytes]),
				EphemeralBytes: parseBuilderInt64(lease.Metadata.Annotations[builderAnnotationEphemeralBytes]),
			},
			AcquiredAt: parseKubeTimestamp(lease.Spec.AcquireTime),
			RenewedAt:  builderLeaseRenewedAt(lease),
			ExpiresAt:  expiresAt,
		})
	}
	return reservations, nil
}

func (s *builderScheduler) listActiveNodeLocks(ctx context.Context, now time.Time) ([]builderNodeLock, error) {
	leases, err := s.client.listLeases(ctx, builderNodeLockLabelSelector)
	if err != nil {
		return nil, err
	}
	locks := make([]builderNodeLock, 0, len(leases))
	for _, lease := range leases {
		expiresAt, ok := builderLeaseExpiry(lease, now)
		if !ok {
			continue
		}
		nodeName := strings.TrimSpace(lease.Metadata.Annotations[builderAnnotationNodeName])
		if nodeName == "" {
			continue
		}
		locks = append(locks, builderNodeLock{
			Name:           strings.TrimSpace(lease.Metadata.Name),
			NodeName:       nodeName,
			HolderIdentity: strings.TrimSpace(lease.Spec.HolderIdentity),
			RenewedAt:      builderLeaseRenewedAt(lease),
			ExpiresAt:      expiresAt,
		})
	}
	return locks, nil
}

func (s *builderScheduler) tryAcquireNodeLock(ctx context.Context, nodeName, holder string) (bool, error) {
	now := time.Now()
	lockName := builderNodeLockLeaseName(nodeName)
	lock, found, err := s.client.getLease(ctx, lockName)
	if err != nil {
		return false, err
	}
	if !found {
		record := newBuilderLease(lockName, builderNodeLockComponentValue, holder, builderNodeLockLeaseDuration, nil, now)
		record.Metadata.Annotations = map[string]string{
			builderAnnotationNodeName: nodeName,
		}
		if err := s.client.createLease(ctx, record); err != nil {
			if builderIsConflictError(err) {
				return false, nil
			}
			return false, err
		}
		return true, nil
	}
	if !builderLeaseIsExpired(lock, now) && !strings.EqualFold(strings.TrimSpace(lock.Spec.HolderIdentity), strings.TrimSpace(holder)) {
		return false, nil
	}
	lock.Spec.HolderIdentity = holder
	lock.Spec.LeaseDurationSeconds = int(builderNodeLockLeaseDuration.Seconds())
	lock.Spec.AcquireTime = formatKubeTimestamp(now)
	lock.Spec.RenewTime = formatKubeTimestamp(now)
	if lock.Metadata.Labels == nil {
		lock.Metadata.Labels = map[string]string{}
	}
	lock.Metadata.Labels["app.kubernetes.io/managed-by"] = "fugue"
	lock.Metadata.Labels["app.kubernetes.io/component"] = builderNodeLockComponentValue
	if lock.Metadata.Annotations == nil {
		lock.Metadata.Annotations = map[string]string{}
	}
	lock.Metadata.Annotations[builderAnnotationNodeName] = nodeName
	if err := s.client.updateLease(ctx, lock); err != nil {
		if builderIsConflictError(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (s *builderScheduler) releaseNodeLock(ctx context.Context, nodeName string) error {
	return s.client.deleteLease(ctx, builderNodeLockLeaseName(nodeName))
}

func (s *builderScheduler) upsertReservation(ctx context.Context, reservationName, nodeName string, demand builderResourceDemand) error {
	now := time.Now()
	annotations := map[string]string{
		builderAnnotationNodeName:       nodeName,
		builderAnnotationCPUMilli:       strconv.FormatInt(demand.CPUMilli, 10),
		builderAnnotationMemoryBytes:    strconv.FormatInt(demand.MemoryBytes, 10),
		builderAnnotationEphemeralBytes: strconv.FormatInt(demand.EphemeralBytes, 10),
		builderAnnotationAttempt:        s.reservationHolderFor(reservationName),
	}
	lease, found, err := s.client.getLease(ctx, reservationName)
	if err != nil {
		return err
	}
	if !found {
		record := newBuilderLease(reservationName, builderReservationComponentValue, s.reservationHolderFor(reservationName), s.reservationLeaseDuration, annotations, now)
		return s.client.createLease(ctx, record)
	}
	if lease.Spec.HolderIdentity != s.reservationHolderFor(reservationName) {
		return fmt.Errorf("builder reservation %s is held by another attempt", reservationName)
	}
	lease.Spec.HolderIdentity = s.reservationHolderFor(reservationName)
	lease.Spec.LeaseDurationSeconds = int(s.reservationLeaseDuration.Seconds())
	lease.Spec.AcquireTime = formatKubeTimestamp(now)
	lease.Spec.RenewTime = formatKubeTimestamp(now)
	if lease.Metadata.Labels == nil {
		lease.Metadata.Labels = map[string]string{}
	}
	lease.Metadata.Labels["app.kubernetes.io/managed-by"] = "fugue"
	lease.Metadata.Labels["app.kubernetes.io/component"] = builderReservationComponentValue
	lease.Metadata.Annotations = annotations
	return s.client.updateLease(ctx, lease)
}

func (s *builderScheduler) releaseReservation(ctx context.Context, reservationName string) error {
	lease, found, err := s.client.getLease(ctx, reservationName)
	if err != nil || !found {
		return err
	}
	if lease.Spec.HolderIdentity != s.reservationHolderFor(reservationName) {
		return nil // A delayed release must never delete a successor's reservation.
	}
	safe, err := s.client.reservationWorkloadStopped(ctx, lease)
	if err != nil {
		return err
	}
	if !safe {
		return fmt.Errorf("builder workload has not stopped")
	}
	return s.client.deleteReservation(ctx, lease)
}

func selectBuilderCandidates(policy BuilderPodPolicy, profile builderWorkloadProfile, demand builderResourceDemand, snapshots []builderNodeSnapshot, reservations []builderReservation, requiredNodeLabels map[string]string) []builderCandidate {
	policy = normalizeBuilderPodPolicy(policy)
	candidates := sortedBuilderCandidates(policy, profile, demand, snapshots, reservations, requiredNodeLabels)
	if len(candidates) > policy.CandidateCount {
		candidates = candidates[:policy.CandidateCount]
	}
	return candidates
}

func sortedBuilderCandidates(policy BuilderPodPolicy, profile builderWorkloadProfile, demand builderResourceDemand, snapshots []builderNodeSnapshot, reservations []builderReservation, requiredNodeLabels map[string]string) []builderCandidate {
	policy = normalizeBuilderPodPolicy(policy)
	reservedByNode := builderReservationsByNode(reservations)

	candidates := make([]builderCandidate, 0, len(snapshots))
	for _, snapshot := range snapshots {
		if !snapshot.Ready || snapshot.DiskPressure || snapshot.Hostname == "" {
			continue
		}
		if !builderNodeEligibleForBuilders(policy, snapshot) {
			continue
		}
		if !builderNodeMatchesRequiredLabels(snapshot, requiredNodeLabels) {
			continue
		}
		available := builderAvailableResources(
			snapshot,
			reservedByNode[snapshot.Name],
			builderSafetyBuffer(snapshot.Allocatable, profile),
		)
		remaining := builderSubtractDemand(available, demand)
		candidates = append(candidates, builderCandidate{
			Available: available,
			Node:      snapshot,
			Remaining: remaining,
		})
	}

	sort.Slice(candidates, func(i, j int) bool {
		leftFits := builderDemandFits(candidates[i].Available, demand)
		rightFits := builderDemandFits(candidates[j].Available, demand)
		if leftFits != rightFits {
			return leftFits
		}
		if profile == builderWorkloadProfileHeavy && candidates[i].Available.MemoryBytes != candidates[j].Available.MemoryBytes {
			return candidates[i].Available.MemoryBytes > candidates[j].Available.MemoryBytes
		}
		return builderCandidateLess(demand, candidates[i], candidates[j])
	})
	return candidates
}

func builderFittingCandidates(candidates []builderCandidate, demand builderResourceDemand) []builderCandidate {
	fitting := make([]builderCandidate, 0, len(candidates))
	for _, candidate := range candidates {
		if builderDemandFits(candidate.Available, demand) {
			fitting = append(fitting, candidate)
		}
	}
	return fitting
}

func builderPlacementCandidates(candidates []builderCandidate, profile builderWorkloadProfile, candidateCount int) []builderCandidate {
	limit := 2
	if candidateCount > 0 && candidateCount < limit {
		limit = candidateCount
	}
	if limit <= 0 || len(candidates) <= limit {
		return candidates
	}
	return candidates[:limit]
}

func builderCandidateLess(demand builderResourceDemand, left, right builderCandidate) bool {
	if cmp := builderCompareCandidateHeadroom(left.Available, right.Available, demand); cmp != 0 {
		return cmp > 0
	}
	if cmp := builderCompareResources(left.Available, right.Available); cmp != 0 {
		return cmp > 0
	}
	return left.Node.Name < right.Node.Name
}

func builderCompareCandidateHeadroom(left, right, demand builderResourceDemand) int {
	leftScore := builderCandidateHeadroomScore(left, demand)
	rightScore := builderCandidateHeadroomScore(right, demand)
	if leftScore.AllPositive != rightScore.AllPositive {
		if leftScore.AllPositive {
			return 1
		}
		return -1
	}
	if leftScore.AllPositive && leftScore.GeoMean != rightScore.GeoMean {
		if leftScore.GeoMean < rightScore.GeoMean {
			return -1
		}
		return 1
	}
	if leftScore.MinRatio != rightScore.MinRatio {
		if leftScore.MinRatio < rightScore.MinRatio {
			return -1
		}
		return 1
	}
	if leftScore.SumRatio != rightScore.SumRatio {
		if leftScore.SumRatio < rightScore.SumRatio {
			return -1
		}
		return 1
	}
	return 0
}

type builderHeadroomScore struct {
	MinRatio    float64
	SumRatio    float64
	GeoMean     float64
	AllPositive bool
}

func builderCandidateHeadroomScore(available, demand builderResourceDemand) builderHeadroomScore {
	ratios := []float64{
		builderResourceHeadroomRatio(available.CPUMilli, demand.CPUMilli),
		builderResourceHeadroomRatio(available.MemoryBytes, demand.MemoryBytes),
		builderResourceHeadroomRatio(available.EphemeralBytes, demand.EphemeralBytes),
	}
	minRatio := ratios[0]
	sum := 0.0
	product := 1.0
	allPositive := true
	for _, ratio := range ratios {
		if ratio < minRatio {
			minRatio = ratio
		}
		sum += ratio
		if ratio <= 0 {
			allPositive = false
			continue
		}
		product *= ratio
	}
	score := builderHeadroomScore{
		MinRatio:    minRatio,
		SumRatio:    sum,
		AllPositive: allPositive,
	}
	if allPositive {
		score.GeoMean = math.Cbrt(product)
	}
	return score
}

func builderResourceHeadroomRatio(available, demand int64) float64 {
	if demand > 0 {
		return float64(available) / float64(demand)
	}
	switch {
	case available > 0:
		return math.Inf(1)
	case available < 0:
		return math.Inf(-1)
	default:
		return 0
	}
}

func builderCompareResources(left, right builderResourceDemand) int {
	if left.MemoryBytes != right.MemoryBytes {
		return compareBuilderInt64(left.MemoryBytes, right.MemoryBytes)
	}
	if left.CPUMilli != right.CPUMilli {
		return compareBuilderInt64(left.CPUMilli, right.CPUMilli)
	}
	if left.EphemeralBytes != right.EphemeralBytes {
		return compareBuilderInt64(left.EphemeralBytes, right.EphemeralBytes)
	}
	return 0
}

func compareBuilderInt64(left, right int64) int {
	switch {
	case left < right:
		return -1
	case left > right:
		return 1
	default:
		return 0
	}
}

func buildBuilderPlacement(candidates []builderCandidate, selectedNodeName string) builderJobPlacement {
	for _, candidate := range candidates {
		if candidate.Node.Name == selectedNodeName {
			hostname := strings.TrimSpace(candidate.Node.Hostname)
			return builderJobPlacement{
				CandidateHostnames: []string{hostname},
				PreferredHostname:  hostname,
			}
		}
	}
	return builderJobPlacement{}
}

func builderNodeMatchesRequiredLabels(snapshot builderNodeSnapshot, requiredNodeLabels map[string]string) bool {
	for key, expected := range requiredNodeLabels {
		key = strings.TrimSpace(key)
		expected = strings.TrimSpace(expected)
		if key == "" || expected == "" {
			continue
		}
		if actual := strings.TrimSpace(snapshot.Labels[key]); actual != expected {
			return false
		}
	}
	return true
}

func builderCandidatesContainNode(candidates []builderCandidate, nodeName string) bool {
	for _, candidate := range candidates {
		if candidate.Node.Name == nodeName {
			return true
		}
	}
	return false
}

func builderCandidateByNodeName(candidates []builderCandidate, nodeName string) (builderCandidate, bool) {
	for _, candidate := range candidates {
		if candidate.Node.Name == nodeName {
			return candidate, true
		}
	}
	return builderCandidate{}, false
}

func builderDemandForProfile(policy BuilderPodPolicy, profile builderWorkloadProfile) (builderResourceDemand, error) {
	policy = normalizeBuilderPodPolicy(policy)
	workload := policy.Light
	if profile == builderWorkloadProfileHeavy {
		workload = policy.Heavy
		if parseBuilderBytes(policy.HeavyMemoryMinimum) > parseBuilderBytes(policy.HeavyMemoryLimitCeiling) {
			return builderResourceDemand{}, fmt.Errorf("heavy builder memory minimum exceeds policy ceiling")
		}
	}
	return builderResourceDemand{
		CPUMilli: builderSchedulingDemand(
			parseBuilderCPUMilli(workload.Resources.Requests["cpu"]),
			parseBuilderCPUMilli(workload.Resources.Limits["cpu"]),
		),
		MemoryBytes: builderMemorySchedulingDemand(
			policy, profile,
			parseBuilderBytes(workload.Resources.Requests["memory"]),
			parseBuilderBytes(workload.Resources.Limits["memory"]),
		),
		EphemeralBytes: builderSchedulingDemand(
			parseBuilderBytes(workload.Resources.Requests["ephemeral-storage"]),
			parseBuilderBytes(workload.Resources.Limits["ephemeral-storage"]),
		),
	}, nil
}

func builderMemorySchedulingDemand(policy BuilderPodPolicy, profile builderWorkloadProfile, request, limit int64) int64 {
	if profile == builderWorkloadProfileHeavy {
		minimum := parseBuilderBytes(policy.HeavyMemoryMinimum)
		if policy.memoryTargetBytes > 0 {
			minimum = maxInt64(minimum, minInt64(policy.memoryTargetBytes, parseBuilderBytes(policy.HeavyMemoryLimitCeiling)))
		}
		return parseBuilderBytes(formatBuilderMemoryBytes(minimum))
	}
	return builderSchedulingDemand(request, limit)
}

func builderAllocatedDemand(policy BuilderPodPolicy, profile builderWorkloadProfile, candidate builderCandidate) builderResourceDemand {
	demand, _ := builderDemandForProfile(policy, profile)
	if profile != builderWorkloadProfileHeavy {
		return demand
	}
	ceiling := parseBuilderBytes(normalizeBuilderPodPolicy(policy).HeavyMemoryLimitCeiling)
	if ceiling <= 0 {
		return demand
	}
	if policy.memoryTargetBytes > 0 {
		// A learned build waits for its full predicted budget; never silently
		// squeeze it into the node's remaining capacity.
		return demand
	}
	if candidate.Available.MemoryBytes < ceiling {
		demand.MemoryBytes = candidate.Available.MemoryBytes
	} else {
		demand.MemoryBytes = ceiling
	}
	// Round down so the quantity applied to the Pod never exceeds the budget.
	const mebibyte = int64(1024 * 1024)
	demand.MemoryBytes = demand.MemoryBytes / mebibyte * mebibyte
	return demand
}

func builderSchedulingDemand(request, limit int64) int64 {
	if request > 0 {
		return request
	}
	return limit
}

func builderSafetyBuffer(allocatable builderResourceDemand, profile builderWorkloadProfile) builderResourceDemand {
	percent := builderLightBufferPercent
	ephemeralMin := builderLightEphemeralBufferBytes
	memoryMin := builderLightMemoryBufferBytes
	cpuMin := builderLightCPUBufferMilli
	if profile == builderWorkloadProfileHeavy {
		percent = builderHeavyBufferPercent
		ephemeralMin = builderHeavyEphemeralBufferBytes
		memoryMin = builderHeavyMemoryBufferBytes
		cpuMin = builderHeavyCPUBufferMilli
	}
	return builderResourceDemand{
		CPUMilli:       maxInt64(cpuMin, int64(math.Round(float64(allocatable.CPUMilli)*percent))),
		MemoryBytes:    maxInt64(memoryMin, int64(math.Round(float64(allocatable.MemoryBytes)*percent))),
		EphemeralBytes: maxInt64(ephemeralMin, int64(math.Round(float64(allocatable.EphemeralBytes)*percent))),
	}
}

func builderNodeEligibleForBuilders(policy BuilderPodPolicy, snapshot builderNodeSnapshot) bool {
	if len(builderDisabledLabelReasons(policy, snapshot)) > 0 {
		return false
	}
	if !builderNodeTaintsTolerated(policy.Tolerations, snapshot.Taints) {
		return false
	}
	if builderNodeInSharedPool(snapshot) {
		return true
	}
	if builderMatchesBuildPool(policy, snapshot) {
		return true
	}
	return builderNodeIsSharedBuilderCandidate(snapshot)
}

func builderNodeInSharedPool(snapshot builderNodeSnapshot) bool {
	return strings.EqualFold(
		strings.TrimSpace(snapshot.Labels[runtime.SharedPoolLabelKey]),
		runtime.SharedPoolLabelValue,
	)
}

func builderNodeIsSharedBuilderCandidate(snapshot builderNodeSnapshot) bool {
	if strings.TrimSpace(snapshot.Labels[runtime.TenantIDLabelKey]) != "" {
		return false
	}
	switch strings.TrimSpace(snapshot.Labels[runtime.NodeModeLabelKey]) {
	case "", model.RuntimeTypeManagedShared:
		return true
	default:
		return false
	}
}

func builderNodeTaintsTolerated(tolerations []BuilderToleration, taints []builderKubeNodeTaint) bool {
	tolerations = normalizeBuilderTolerations(tolerations)
	for _, taint := range taints {
		if !builderIsHardNodeTaintEffect(taint.Effect) {
			continue
		}
		if !builderToleratesNodeTaint(tolerations, taint) {
			return false
		}
	}
	return true
}

func builderIsHardNodeTaintEffect(effect string) bool {
	return strings.EqualFold(strings.TrimSpace(effect), "NoSchedule") ||
		strings.EqualFold(strings.TrimSpace(effect), "NoExecute")
}

func builderToleratesNodeTaint(tolerations []BuilderToleration, taint builderKubeNodeTaint) bool {
	for _, toleration := range tolerations {
		if builderTolerationMatchesNodeTaint(toleration, taint) {
			return true
		}
	}
	return false
}

func builderTolerationMatchesNodeTaint(toleration BuilderToleration, taint builderKubeNodeTaint) bool {
	effect := strings.TrimSpace(toleration.Effect)
	if effect != "" && !strings.EqualFold(effect, strings.TrimSpace(taint.Effect)) {
		return false
	}

	operator := strings.TrimSpace(toleration.Operator)
	if operator == "" {
		operator = "Equal"
	}
	switch {
	case strings.EqualFold(operator, "Exists"):
		key := strings.TrimSpace(toleration.Key)
		return key == "" || strings.EqualFold(key, strings.TrimSpace(taint.Key))
	default:
		return strings.EqualFold(strings.TrimSpace(toleration.Key), strings.TrimSpace(taint.Key)) &&
			strings.EqualFold(strings.TrimSpace(toleration.Value), strings.TrimSpace(taint.Value))
	}
}

func builderMatchesBuildPool(policy BuilderPodPolicy, snapshot builderNodeSnapshot) bool {
	key := strings.TrimSpace(policy.BuildNodeLabelKey)
	if key == "" {
		return true
	}
	value, ok := snapshot.Labels[key]
	if !ok {
		return false
	}
	expected := strings.TrimSpace(policy.BuildNodeLabelValue)
	if expected == "" {
		return strings.TrimSpace(value) != ""
	}
	return strings.EqualFold(strings.TrimSpace(value), expected)
}

func builderDemandFits(available, demand builderResourceDemand) bool {
	return available.CPUMilli >= demand.CPUMilli &&
		available.MemoryBytes >= demand.MemoryBytes &&
		available.EphemeralBytes >= demand.EphemeralBytes
}

func builderAvailableResources(snapshot builderNodeSnapshot, reservations []builderReservation, buffer builderResourceDemand) builderResourceDemand {
	// Physical safety headroom and Kubernetes admission are independent ceilings.
	physicalReserve, requestReserve, filesystemReserve := snapshot.unaccountedReservations(reservations)
	physical := builderSubtractDemand(snapshot.Allocatable, snapshot.Used, buffer, physicalReserve)
	schedulable := builderSubtractDemand(snapshot.Allocatable, snapshot.Requested, requestReserve)
	available := builderMinDemand(physical, schedulable)
	if snapshot.FilesystemAvailableBytes > 0 {
		// Pod ephemeral metrics can span multiple filesystems. They cannot prove
		// which bytes are already reflected by the filesystem headroom check.
		filesystemAvailable := snapshot.FilesystemAvailableBytes - filesystemReserve - buffer.EphemeralBytes
		available.EphemeralBytes = minInt64(available.EphemeralBytes, filesystemAvailable)
	}
	return available
}

func builderPodRequestedResources(pod builderKubePod) builderResourceDemand {
	var appContainers builderResourceDemand
	for _, container := range pod.Spec.Containers {
		appContainers = builderAddDemand(appContainers, builderContainerRequestedResources(container))
	}

	var restartableInit builderResourceDemand
	var peakInit builderResourceDemand
	for _, container := range pod.Spec.InitContainers {
		requested := builderContainerRequestedResources(builderKubeContainer{Resources: container.Resources})
		if strings.EqualFold(strings.TrimSpace(container.RestartPolicy), "Always") {
			restartableInit = builderAddDemand(restartableInit, requested)
			peakInit = builderMaxDemand(peakInit, restartableInit)
			continue
		}
		peakInit = builderMaxDemand(peakInit, builderAddDemand(restartableInit, requested))
	}
	requested := builderMaxDemand(builderAddDemand(appContainers, restartableInit), peakInit)
	requested = builderAddDemand(requested, builderResourceDemand{
		CPUMilli:       parseBuilderCPUMilli(pod.Spec.Overhead["cpu"]),
		MemoryBytes:    parseBuilderBytes(pod.Spec.Overhead["memory"]),
		EphemeralBytes: parseBuilderBytes(pod.Spec.Overhead["ephemeral-storage"]),
	})
	return requested
}

func builderContainerRequestedResources(container builderKubeContainer) builderResourceDemand {
	return builderResourceDemand{
		CPUMilli:       parseBuilderCPUMilli(container.Resources.Requests["cpu"]),
		MemoryBytes:    parseBuilderBytes(container.Resources.Requests["memory"]),
		EphemeralBytes: parseBuilderBytes(container.Resources.Requests["ephemeral-storage"]),
	}
}

func builderAddDemand(left, right builderResourceDemand) builderResourceDemand {
	return builderResourceDemand{
		CPUMilli:       left.CPUMilli + right.CPUMilli,
		MemoryBytes:    left.MemoryBytes + right.MemoryBytes,
		EphemeralBytes: left.EphemeralBytes + right.EphemeralBytes,
	}
}

func builderMaxDemand(left, right builderResourceDemand) builderResourceDemand {
	return builderResourceDemand{
		CPUMilli:       maxInt64(left.CPUMilli, right.CPUMilli),
		MemoryBytes:    maxInt64(left.MemoryBytes, right.MemoryBytes),
		EphemeralBytes: maxInt64(left.EphemeralBytes, right.EphemeralBytes),
	}
}

func builderSubtractDemand(parts ...builderResourceDemand) builderResourceDemand {
	if len(parts) == 0 {
		return builderResourceDemand{}
	}
	out := parts[0]
	for _, part := range parts[1:] {
		out.CPUMilli -= part.CPUMilli
		out.MemoryBytes -= part.MemoryBytes
		out.EphemeralBytes -= part.EphemeralBytes
	}
	return out
}

func builderUsedResources(summary *builderKubeNodeSummary, memoryCapacity int64) builderResourceDemand {
	used := builderResourceDemand{}
	if summary == nil {
		return used
	}
	if summary.Node.CPU.UsageNanoCores != nil {
		used.CPUMilli = int64(math.Round(float64(*summary.Node.CPU.UsageNanoCores) / 1_000_000))
	}
	switch {
	case summary.Node.Memory.AvailableBytes != nil && memoryCapacity > 0 && *summary.Node.Memory.AvailableBytes <= uint64(memoryCapacity):
		used.MemoryBytes = memoryCapacity - int64(*summary.Node.Memory.AvailableBytes)
	case summary.Node.Memory.WorkingSetBytes != nil:
		used.MemoryBytes = int64(*summary.Node.Memory.WorkingSetBytes)
	case summary.Node.Memory.UsageBytes != nil:
		used.MemoryBytes = int64(*summary.Node.Memory.UsageBytes)
	}
	used.EphemeralBytes = builderPodEphemeralUsageBytes(summary)
	return used
}

func builderPodEphemeralUsageBytes(summary *builderKubeNodeSummary) int64 {
	if summary == nil || len(summary.Pods) == 0 {
		return 0
	}
	var total int64
	for _, pod := range summary.Pods {
		if pod.EphemeralStorage.UsedBytes == nil {
			continue
		}
		total += int64(*pod.EphemeralStorage.UsedBytes)
	}
	return total
}

func builderNodeFilesystemAvailableBytes(summary *builderKubeNodeSummary) int64 {
	if summary == nil {
		return 0
	}
	switch {
	case summary.Node.FS.AvailableBytes != nil:
		if summary.Node.FS.CapacityBytes != nil && *summary.Node.FS.AvailableBytes > *summary.Node.FS.CapacityBytes {
			return 0
		}
		return int64(*summary.Node.FS.AvailableBytes)
	case summary.Node.FS.CapacityBytes != nil && summary.Node.FS.UsedBytes != nil && *summary.Node.FS.UsedBytes <= *summary.Node.FS.CapacityBytes:
		return int64(*summary.Node.FS.CapacityBytes - *summary.Node.FS.UsedBytes)
	default:
		return 0
	}
}

func builderNodeConditionStatus(conditions []builderKubeNodeCondition, conditionType string) bool {
	for _, condition := range conditions {
		if strings.EqualFold(strings.TrimSpace(condition.Type), strings.TrimSpace(conditionType)) {
			return strings.EqualFold(strings.TrimSpace(condition.Status), "True")
		}
	}
	return false
}

func parseBuilderCPUMilli(value string) int64 {
	quantity, err := resource.ParseQuantity(strings.TrimSpace(value))
	if err != nil {
		return 0
	}
	return quantity.MilliValue()
}

func parseBuilderBytes(value string) int64 {
	quantity, err := resource.ParseQuantity(strings.TrimSpace(value))
	if err != nil {
		return 0
	}
	return quantity.Value()
}

func parseBuilderInt64(value string) int64 {
	parsed, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
	if err != nil {
		return 0
	}
	return parsed
}

func builderReservationLeaseName(jobName string) string {
	jobName = strings.TrimSpace(jobName)
	if jobName == "" {
		return "builder-reservation"
	}
	if len(jobName) <= 63 {
		return jobName
	}
	return jobName[:63]
}

func builderNodeLockLeaseName(nodeName string) string {
	sum := sha1.Sum([]byte(strings.TrimSpace(nodeName)))
	hash := hex.EncodeToString(sum[:])[:10]
	name := "builder-lock-" + hash
	if len(name) > 63 {
		name = name[:63]
	}
	return strings.TrimRight(name, "-")
}

func newBuilderLease(name, component, holder string, duration time.Duration, annotations map[string]string, now time.Time) builderKubeLease {
	var lease builderKubeLease
	lease.APIVersion = "coordination.k8s.io/v1"
	lease.Kind = "Lease"
	lease.Metadata.Name = name
	lease.Metadata.Labels = map[string]string{
		"app.kubernetes.io/managed-by": "fugue",
		"app.kubernetes.io/component":  component,
	}
	if len(annotations) > 0 {
		lease.Metadata.Annotations = annotations
	}
	lease.Spec.HolderIdentity = holder
	lease.Spec.LeaseDurationSeconds = int(duration.Seconds())
	lease.Spec.AcquireTime = formatKubeTimestamp(now)
	lease.Spec.RenewTime = formatKubeTimestamp(now)
	return lease
}

func builderLeaseIsExpired(lease builderKubeLease, now time.Time) bool {
	expiresAt, ok := builderLeaseExpiry(lease, now)
	if !ok {
		return true
	}
	return expiresAt.Before(now)
}

func builderLeaseExpiry(lease builderKubeLease, now time.Time) (time.Time, bool) {
	renewedAt := builderLeaseRenewedAt(lease)
	if renewedAt.IsZero() || lease.Spec.LeaseDurationSeconds <= 0 {
		return time.Time{}, false
	}
	return renewedAt.Add(time.Duration(lease.Spec.LeaseDurationSeconds) * time.Second), true
}

func builderLeaseRenewedAt(lease builderKubeLease) time.Time {
	renewedAt := strings.TrimSpace(lease.Spec.RenewTime)
	if renewedAt == "" {
		renewedAt = strings.TrimSpace(lease.Spec.AcquireTime)
	}
	return parseKubeTimestamp(renewedAt)
}

func parseKubeTimestamp(value string) time.Time {
	value = strings.TrimSpace(value)
	if value == "" {
		return time.Time{}
	}
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return time.Time{}
	}
	return parsed.UTC()
}

func formatKubeTimestamp(value time.Time) string {
	if value.IsZero() {
		return ""
	}
	return value.UTC().Format("2006-01-02T15:04:05.000000Z07:00")
}

func builderIsConflictError(err error) bool {
	var statusErr *builderKubeStatusError
	return errors.As(err, &statusErr) && statusErr.StatusCode == http.StatusConflict
}

func newBuilderKubeClient(namespace string) (*builderKubeClient, error) {
	cfg, client, err := kubeauth.Load(namespace, 15*time.Second, 0, 0, false)
	if err != nil {
		return nil, err
	}
	return &builderKubeClient{client: client, baseURL: cfg.BaseURL, bearerToken: cfg.Token, namespace: cfg.Namespace}, nil
}

func (c *builderKubeClient) listNodes(ctx context.Context) ([]builderKubeNode, error) {
	var nodeList builderKubeNodeList
	if err := c.doJSON(ctx, http.MethodGet, "/api/v1/nodes", nil, &nodeList); err != nil {
		return nil, err
	}
	return nodeList.Items, nil
}

func (c *builderKubeClient) listNodePods(ctx context.Context, nodeName string) ([]builderKubePod, error) {
	query := url.Values{}
	query.Set("fieldSelector", "spec.nodeName="+strings.TrimSpace(nodeName))
	var podList builderKubePodList
	apiPath := "/api/v1/pods?" + query.Encode()
	if err := c.doJSON(ctx, http.MethodGet, apiPath, nil, &podList); err != nil {
		return nil, err
	}
	return podList.Items, nil
}

func (c *builderKubeClient) getNodeSummary(ctx context.Context, nodeName string) (*builderKubeNodeSummary, error) {
	var summary builderKubeNodeSummary
	apiPath := "/api/v1/nodes/" + url.PathEscape(strings.TrimSpace(nodeName)) + "/proxy/stats/summary"
	if err := c.doJSON(ctx, http.MethodGet, apiPath, nil, &summary); err != nil {
		return nil, err
	}
	return &summary, nil
}

func (c *builderKubeClient) listLeases(ctx context.Context, labelSelector string) ([]builderKubeLease, error) {
	query := url.Values{}
	if strings.TrimSpace(labelSelector) != "" {
		query.Set("labelSelector", strings.TrimSpace(labelSelector))
	}
	apiPath := "/apis/coordination.k8s.io/v1/namespaces/" + c.namespace + "/leases"
	if encoded := query.Encode(); encoded != "" {
		apiPath += "?" + encoded
	}
	var leaseList builderKubeLeaseList
	if err := c.doJSON(ctx, http.MethodGet, apiPath, nil, &leaseList); err != nil {
		return nil, err
	}
	return leaseList.Items, nil
}

func (c *builderKubeClient) getLease(ctx context.Context, name string) (builderKubeLease, bool, error) {
	var lease builderKubeLease
	status, err := c.doJSONStatus(ctx, http.MethodGet, "/apis/coordination.k8s.io/v1/namespaces/"+c.namespace+"/leases/"+url.PathEscape(strings.TrimSpace(name)), nil, &lease)
	if status == http.StatusNotFound {
		return builderKubeLease{}, false, nil
	}
	if err != nil {
		return builderKubeLease{}, false, err
	}
	return lease, true, nil
}

func (c *builderKubeClient) createLease(ctx context.Context, lease builderKubeLease) error {
	return c.doJSON(ctx, http.MethodPost, "/apis/coordination.k8s.io/v1/namespaces/"+c.namespace+"/leases", lease, nil)
}

func (c *builderKubeClient) updateLease(ctx context.Context, lease builderKubeLease) error {
	return c.doJSON(ctx, http.MethodPut, "/apis/coordination.k8s.io/v1/namespaces/"+c.namespace+"/leases/"+url.PathEscape(strings.TrimSpace(lease.Metadata.Name)), lease, nil)
}

func (c *builderKubeClient) deleteLease(ctx context.Context, name string) error {
	status, err := c.doJSONStatus(ctx, http.MethodDelete, "/apis/coordination.k8s.io/v1/namespaces/"+c.namespace+"/leases/"+url.PathEscape(strings.TrimSpace(name)), nil, nil)
	if status == http.StatusNotFound {
		return nil
	}
	return err
}

func (c *builderKubeClient) doJSON(ctx context.Context, method, apiPath string, body any, out any) error {
	_, err := c.doJSONStatus(ctx, method, apiPath, body, out)
	return err
}

func (c *builderKubeClient) doJSONStatus(ctx context.Context, method, apiPath string, body any, out any) (int, error) {
	var payload io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return 0, fmt.Errorf("marshal kubernetes request: %w", err)
		}
		payload = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+apiPath, payload)
	if err != nil {
		return 0, fmt.Errorf("create kubernetes request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.bearerToken)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("kubernetes request %s %s: %w", method, apiPath, err)
	}
	defer resp.Body.Close()

	responseBody, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return resp.StatusCode, &builderKubeStatusError{
			Method:     method,
			APIPath:    apiPath,
			StatusCode: resp.StatusCode,
			Body:       string(responseBody),
		}
	}
	if out != nil && len(responseBody) > 0 {
		if err := json.Unmarshal(responseBody, out); err != nil {
			return resp.StatusCode, fmt.Errorf("decode kubernetes response: %w", err)
		}
	}
	return resp.StatusCode, nil
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func minInt64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}
