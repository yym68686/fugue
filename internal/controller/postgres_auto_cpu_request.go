package controller

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/store"
)

const managedPostgresAutoCPUActor = store.ManagedPostgresAutoCPURequestActorPrefix
const managedPostgresCPUUsageSampleKind = "right_sizing_backing_service_per_replica_v1"
const managedPostgresCPURequestMaxAge = 15 * time.Minute

func managedPostgresCPUEnrollmentMatches(targetCPUIdentity config.ManagedPostgresCPURequestTarget, snapshot managedPostgresResizeSnapshot) bool {
	return snapshot.Observation.Namespace == targetCPUIdentity.Namespace && snapshot.Cluster.Metadata.Name == targetCPUIdentity.Cluster &&
		snapshot.Cluster.Metadata.UID == targetCPUIdentity.ClusterUID && snapshot.Cluster.Status.SystemID == targetCPUIdentity.SystemID
}

func managedPostgresCPURequestActor(snapshot managedPostgresResizeSnapshot, source int64) string {
	return managedPostgresAutoCPUActor + "/" + managedPostgresResizeProcessIdentity(snapshot) + "/" + strconv.FormatInt(source, 10)
}

func legacyManagedPostgresCPURequestActor(snapshot managedPostgresResizeSnapshot) string {
	return store.LegacyManagedPostgresAutoCPURequestActorPrefix + "/" + snapshot.Cluster.Metadata.UID + "/" + snapshot.Cluster.Status.SystemID
}

func validateManagedPostgresAutomaticCPUTarget(op model.Operation, serviceID string, snapshot managedPostgresResizeSnapshot, target kubeResourceRequirements) error {
	cluster, pod := snapshot.Cluster, snapshot.Observation
	if cluster.Spec.Instances != 1 || cluster.Status.SystemID == "" ||
		cluster.Metadata.Labels[runtime.FugueLabelBackingServiceID] != serviceID {
		return fmt.Errorf("automatic PostgreSQL CPU request resize requires the exact single-instance database")
	}
	current := pod.DesiredResources
	if !resizeQuantitiesEqual(current.Requests["memory"], target.Requests["memory"]) ||
		!resizeQuantitiesEqual(current.Limits["memory"], target.Limits["memory"]) ||
		!optionalResizeQuantitiesEqual(current.Limits["cpu"], target.Limits["cpu"]) {
		return fmt.Errorf("automatic PostgreSQL CPU request resize cannot change memory or CPU limits; live envelope changed")
	}
	currentCPU, currentOK := parseResizeQuantity(current.Requests["cpu"])
	targetCPU, targetOK := parseResizeQuantity(target.Requests["cpu"])
	if !currentOK || !targetOK {
		return fmt.Errorf("automatic PostgreSQL CPU request resize requires positive CPU requests")
	}
	if op.RequestedByID == legacyManagedPostgresCPURequestActor(snapshot) && currentCPU.Cmp(targetCPU) >= 0 {
		return nil
	}
	parts := strings.Split(op.RequestedByID, "/")
	if len(parts) == 4 {
		source, err := strconv.ParseInt(parts[3], 10, 64)
		if err == nil && source > 0 && op.RequestedByID == managedPostgresCPURequestActor(snapshot, source) &&
			(currentCPU.MilliValue() == source || currentCPU.Cmp(targetCPU) == 0) {
			return nil
		}
	}
	return fmt.Errorf("automatic PostgreSQL CPU request database, process or source request changed since recommendation")
}

// Use the database request recommendation: seven-day P75, multiplier 1,
// round up to 5m, floor 1m. Respect the existing limit when one is set.
func managedPostgresAutoCPURequestTarget(current model.ResourceSpec, samples []model.ResourceUsageSample, now time.Time) *model.ResourceSpec {
	windowStart := now.Add(-168 * time.Hour)
	values := make([]int64, 0, len(samples))
	var latest time.Time
	for _, sample := range samples {
		if sample.CPUMilliCores == nil || *sample.CPUMilliCores < 0 || sample.ObservedAt.After(now) || sample.ObservedAt.Before(windowStart) {
			continue
		}
		values = append(values, *sample.CPUMilliCores)
		if sample.ObservedAt.After(latest) {
			latest = sample.ObservedAt
		}
	}
	if len(values) < 12 || latest.Before(now.Add(-managedPostgresCPURequestMaxAge)) {
		return nil
	}
	slices.Sort(values)
	cpu := values[int(math.Ceil(0.75*float64(len(values))))-1]
	if remainder := cpu % 5; remainder != 0 {
		cpu += 5 - remainder
	}
	cpu = maxInt64(1, cpu)
	if current.CPULimitMilliCores > 0 && cpu > current.CPULimitMilliCores {
		cpu = current.CPULimitMilliCores
	}
	delta := math.Abs(float64(cpu - current.CPUMilliCores))
	if delta < 5 || delta < float64(current.CPUMilliCores)*0.05 {
		return nil
	}
	current.CPUMilliCores = cpu
	return &current
}

func (s *Service) reconcileManagedPostgresAutoCPURequest(ctx context.Context, client *kubeClient, app model.App) (bool, error) {
	cfg := s.Config.ManagedPostgresInPlaceResize
	if !s.Config.KubectlApply || !cfg.Enabled || !cfg.AutoCPURequestResizeEnabled {
		return false, nil
	}
	now := time.Now().UTC()
	namespace := runtime.NamespaceForTenant(app.TenantID)
	var failures []error
	for _, service := range app.BackingServices {
		pg := service.Spec.Postgres
		if !managedPostgresAutoMemoryCandidate(service, app.ID) || pg.Instances > 1 {
			continue
		}
		queued, err := s.queueManagedPostgresAutoCPURequest(ctx, client, app, service, namespace, now)
		if queued {
			return true, nil
		}
		if err != nil {
			failures = append(failures, fmt.Errorf("automatic PostgreSQL CPU request service=%s: %w", service.ID, err))
		}
	}
	return false, errors.Join(failures...)
}

func (s *Service) queueManagedPostgresAutoCPURequest(ctx context.Context, client *kubeClient, app model.App, service model.BackingService, namespace string, now time.Time) (bool, error) {
	samples, err := s.Store.ListResourceUsageSamples(app.TenantID, managedPostgresCPUUsageSampleKind, service.ID, now.Add(-168*time.Hour))
	if err != nil || len(samples) < 12 {
		return false, err
	}
	cluster := service.Spec.Postgres.ServiceName
	snapshot, err := observeManagedPostgresResizeSnapshot(ctx, client, namespace, cluster)
	if err != nil {
		return false, err
	}
	pod := snapshot.Observation
	if snapshot.Cluster.Spec.Instances != 1 || snapshot.Cluster.Status.SystemID == "" ||
		snapshot.Cluster.Metadata.Labels[runtime.FugueLabelBackingServiceID] != service.ID ||
		validateManagedPostgresResizeLiveIdentity(namespace, cluster, snapshot.Cluster, pod, false) != nil ||
		!managedPostgresResizeResourcesEqual(managedPostgresCPUAndMemoryEnvelope(*pod.ActualResources), managedPostgresCPUAndMemoryEnvelope(pod.DesiredResources)) {
		return false, nil
	}
	// A database restored to bootstrap resources or edited out of band must
	// go through verified restoration before accepting a new recommendation.
	if persisted := service.Spec.Postgres.RuntimeResources; persisted != nil {
		expected, err := managedPostgresKubeResources(*persisted)
		if err != nil || !managedPostgresResizeResourcesEqual(expected, managedPostgresCPUAndMemoryEnvelope(pod.DesiredResources)) {
			return false, err
		}
	}
	current, err := managedPostgresLiveResourceSpec(pod.DesiredResources)
	if err != nil {
		return false, err
	}
	target := managedPostgresAutoCPURequestTarget(*current, samples, now)
	if target == nil {
		return false, nil
	}
	resources, err := managedPostgresKubeResources(*target)
	if err != nil {
		return false, err
	}
	if result := assessManagedPostgresResize(pod, resources, managedPostgresResizeSafetyOptions{AllowRequestDownscale: true}); result.State != managedPostgresResizeStateReady {
		return false, nil
	}
	if pod.PodResources != nil || appRequestResizeGuaranteed(pod, pod.DesiredResources) != appRequestResizeGuaranteed(pod, resources) {
		return false, nil
	}
	held, err := s.Store.BillingWorkloadHeld(ctx, app.TenantID, service.ID)
	if err != nil || held {
		return false, err
	}
	blocked, err := s.Store.ManagedPostgresAutoCPURequestBackoff(ctx, app.TenantID, service.ID, now)
	if err != nil || blocked {
		return false, err
	}
	op, result, err := s.queueAutomaticPostgresResize(ctx, client, snapshot, store.PostgresResizeProbeDirect, model.Operation{
		TenantID: app.TenantID, AppID: app.ID, ServiceID: service.ID,
		Type: model.OperationTypeDatabaseResize, RequestedByType: model.ActorTypeSystem,
		RequestedByID: managedPostgresCPURequestActor(snapshot, current.CPUMilliCores),
		DesiredSpec:   &model.AppSpec{Postgres: &model.AppPostgresSpec{RuntimeResources: target}},
	})
	if errors.Is(err, store.ErrConflict) {
		return false, nil
	}
	if err == nil && result.Created && s.Logger != nil {
		s.Logger.Printf("automatic PostgreSQL CPU request resize queued service=%s operation=%s from=%dm to=%dm", service.ID, op.ID, current.CPUMilliCores, target.CPUMilliCores)
	}
	return err == nil && result.Created, err
}
