package runtime

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestCalculateAppObservedStatusDistinguishesAbsentFromQueryFailure(t *testing.T) {
	now := time.Date(2026, 7, 29, 1, 2, 3, 0, time.UTC)
	app := model.App{
		Spec:   model.AppSpec{RuntimeID: model.DefaultManagedRuntimeID, Replicas: 1},
		Status: model.AppStatus{Phase: "deployed", CurrentReplicas: 1},
	}

	absent := CalculateAppObservedStatus(app, AppRuntimeObservation{
		Complete:   true,
		Fresh:      true,
		ObservedAt: now,
		ClusterID:  "cluster-uid",
	})
	testkit.Requiref(t, !(absent.Phase != "unavailable" || absent.ReadyReplicas == nil || *absent.ReadyReplicas != 0), "authoritative absence must be unavailable with zero ready replicas: %+v", absent)
	testkit.Requiref(t, !(absent.RuntimeObjectPresent == nil || *absent.RuntimeObjectPresent || !absent.Fresh), "authoritative absence must record a fresh false presence value: %+v", absent)

	unknown := CalculateAppObservedStatus(app, AppRuntimeObservation{
		Complete:     false,
		Fresh:        false,
		ObservedAt:   now,
		ClusterID:    "cluster-uid",
		ErrorMessage: "kubernetes timeout",
	})
	testkit.Requiref(t, !(unknown.Phase != "unknown" || unknown.ReadyReplicas != nil || unknown.RuntimeObjectPresent != nil || unknown.Fresh), "query failure must remain unknown, not absent: %+v", unknown)
	testkit.Requiref(t, unknown.Reason == AppObservationReasonKubernetesQueryFailed, "unexpected unknown reason %q", unknown.Reason)
}

func TestCalculateAppObservedStatusAuthoritativeAbsenceOverridesDisabledDesiredState(t *testing.T) {
	status := CalculateAppObservedStatus(model.App{
		Spec:   model.AppSpec{RuntimeID: model.DefaultManagedRuntimeID, Replicas: 0},
		Status: model.AppStatus{Phase: "deployed", CurrentReplicas: 1},
	}, AppRuntimeObservation{
		Complete:         true,
		Fresh:            true,
		ObservedAt:       time.Now().UTC(),
		ClusterID:        "cluster-uid",
		NamespacePresent: boolPointer(false),
	})
	testkit.Requiref(t, !(status.Phase != "unavailable" || status.ReadyReplicas == nil || *status.ReadyReplicas != 0), "authoritative absence must remain unavailable even when desired replicas is zero: %+v", status)
	for _, violation := range []string{"managed_app_missing", "namespace_missing", "stored_deployed_without_runtime_evidence"} {
		testkit.Requiref(t, slices.Contains(status.InvariantViolations, violation), "authoritative absence omitted invariant %q: %+v", violation, status.InvariantViolations)
	}
}

func TestCalculateAppObservedStatusDisabledRequiresExistingRuntimeObject(t *testing.T) {
	status := CalculateAppObservedStatus(model.App{
		Spec: model.AppSpec{RuntimeID: model.DefaultManagedRuntimeID, Replicas: 0},
	}, AppRuntimeObservation{
		ManagedApp: ManagedAppObject{},
		Found:      true,
		Complete:   true,
		Fresh:      true,
		ObservedAt: time.Now().UTC(),
		ClusterID:  "cluster-uid",
	})
	testkit.Requiref(t, !(status.Phase != "disabled" || status.ReadyReplicas == nil || *status.ReadyReplicas != 0), "an existing zero-replica runtime object should be disabled: %+v", status)
}

func TestCalculateAppObservedStatusRequiresClusterIdentityForAuthoritativeAbsence(t *testing.T) {
	status := CalculateAppObservedStatus(model.App{
		Spec: model.AppSpec{RuntimeID: model.DefaultManagedRuntimeID, Replicas: 1},
	}, AppRuntimeObservation{
		Complete:   true,
		Fresh:      true,
		ObservedAt: time.Now().UTC(),
	})
	testkit.Requiref(t, !(status.Phase != "unknown" || status.Fresh || status.ReadyReplicas != nil || status.RuntimeObjectPresent != nil), "identity-free observation must not claim runtime absence: %+v", status)
	testkit.Requiref(t, status.Reason == AppObservationReasonClusterIdentityMissing, "unexpected identity-free reason %q", status.Reason)
}

func TestObservedStatusJSONAlwaysCarriesClusterAndGenerationFields(t *testing.T) {
	t.Parallel()
	payload, err := json.Marshal(model.AppObservedStatus{
		Phase: "unknown", EvidenceSource: AppObservationSourceKubernetesAPI, Reason: AppObservationReasonKubernetesQueryFailed,
	})
	mustNoErr(t, err)
	for _, field := range []string{`"cluster_id":""`, `"generation":0`, `"observed_generation":0`} {
		testkit.Requiref(t, strings.Contains(string(payload), field), "observed contract omitted %s: %s", field, payload)
	}
}

func TestCalculateAppObservedStatusRequiresObservationTimestamp(t *testing.T) {
	status := CalculateAppObservedStatus(model.App{
		Spec: model.AppSpec{RuntimeID: model.DefaultManagedRuntimeID, Replicas: 1},
	}, AppRuntimeObservation{
		Complete: true, Fresh: true, Found: false, ClusterID: "cluster-uid",
	})
	testkit.Requiref(t, !(status.Phase != "unknown" || status.Fresh || status.RuntimeObjectPresent != nil || status.ReadyReplicas != nil), "timestamp-free evidence must remain unknown: %+v", status)
	testkit.Requiref(t, status.Reason == AppObservationReasonObservationTimestampMissing, "unexpected timestamp-free reason: %q", status.Reason)
}

func TestCalculateAppObservedStatusTreatsStaleAbsenceAsUnknown(t *testing.T) {
	status := CalculateAppObservedStatus(model.App{
		Spec:   model.AppSpec{RuntimeID: model.DefaultManagedRuntimeID, Replicas: 1},
		Status: model.AppStatus{Phase: "deployed", CurrentReplicas: 1},
	}, AppRuntimeObservation{
		Complete:     true,
		Fresh:        false,
		Found:        false,
		ObservedAt:   time.Now().UTC(),
		ClusterID:    "cluster-uid",
		ErrorMessage: "refresh timed out",
	})
	testkit.Requiref(t, !(status.Phase != "unknown" || status.Fresh || status.RuntimeObjectPresent != nil || status.ReadyReplicas != nil), "stale absence must not be published as unavailable: %+v", status)
	testkit.Requiref(t, status.Reason == AppObservationReasonObservationStale, "unexpected stale reason: %+v", status)
}

func TestCalculateAppObservedStatusRequiresCurrentGeneration(t *testing.T) {
	app := model.App{Spec: model.AppSpec{RuntimeID: model.DefaultManagedRuntimeID, Replicas: 1}}
	managed := ManagedAppObject{
		Metadata: ManagedAppMeta{Generation: 4},
		Status: ManagedAppStatus{
			Phase:              runtimeManagedAppReadyForObservedStatusTest,
			ReadyReplicas:      1,
			ObservedGeneration: 3,
		},
	}
	status := CalculateAppObservedStatus(app, AppRuntimeObservation{
		ManagedApp: managed,
		Found:      true,
		Complete:   true,
		Fresh:      true,
		ObservedAt: time.Now(),
		ClusterID:  "cluster-uid",
	})
	testkit.Requiref(t, !(status.Phase != "unknown" || status.Fresh || status.Reason != AppObservationReasonGenerationNotObserved), "unobserved generation must not be deployed: %+v", status)

	managed.Metadata.Generation = 0
	managed.Status.ObservedGeneration = 0
	status = CalculateAppObservedStatus(app, AppRuntimeObservation{
		ManagedApp: managed,
		Found:      true,
		Complete:   true,
		Fresh:      true,
		ObservedAt: time.Now(),
		ClusterID:  "cluster-uid",
	})
	testkit.Requiref(t, !(status.Phase != "unknown" || status.Fresh || status.Reason != AppObservationReasonGenerationNotObserved), "missing generation evidence must not be deployed: %+v", status)

	managed.Metadata.Generation = 4
	managed.Status.ObservedGeneration = managed.Metadata.Generation
	status = CalculateAppObservedStatus(app, AppRuntimeObservation{
		ManagedApp: managed,
		Found:      true,
		Complete:   true,
		Fresh:      true,
		ObservedAt: time.Now(),
		ClusterID:  "cluster-uid",
	})
	testkit.Requiref(t, !(status.Phase != "deployed" || !status.Fresh || status.ReadyReplicas == nil || *status.ReadyReplicas != 1), "current generation ready status must be deployed: %+v", status)
}

func TestCalculateAppObservedStatusUsesObservedRuntimeIdentity(t *testing.T) {
	app := model.App{Spec: model.AppSpec{RuntimeID: "runtime-source", Replicas: 1}}
	managed := ManagedAppObject{
		Spec:     ManagedAppSpec{AppSpec: model.AppSpec{RuntimeID: "runtime-target"}},
		Metadata: ManagedAppMeta{Generation: 2},
		Status:   ManagedAppStatus{Phase: ManagedAppPhaseReady, ReadyReplicas: 1, ObservedGeneration: 2},
	}
	status := CalculateAppObservedStatus(app, AppRuntimeObservation{
		ManagedApp: managed, Found: true, Complete: true, Fresh: true,
		ObservedAt: time.Now().UTC(), ClusterID: "cluster-target",
	})
	testkit.Requiref(t, !(status.Phase != "deployed" || status.RuntimeID != "runtime-target"), "observed runtime identity must win over stored source runtime: %+v", status)
}

func TestCalculateAppObservedStatusUsesProvenCurrentRuntimeIdentity(t *testing.T) {
	app := model.App{Spec: model.AppSpec{RuntimeID: "runtime-source", Replicas: 1}}
	managed := ManagedAppObject{
		Spec:     ManagedAppSpec{AppSpec: model.AppSpec{RuntimeID: "runtime-target"}},
		Metadata: ManagedAppMeta{Generation: 2},
		Status:   ManagedAppStatus{Phase: ManagedAppPhaseError, ReadyReplicas: 1, ObservedGeneration: 2},
	}
	status := CalculateAppObservedStatus(app, AppRuntimeObservation{
		ManagedApp: managed, Found: true, Complete: true, Fresh: true,
		ObservedAt: time.Now().UTC(), ClusterID: "cluster-target", CurrentRuntimeID: "runtime-source",
	})
	testkit.Requiref(t, status.RuntimeID == "runtime-source", "proven current runtime identity must override an incomplete target rollout: %+v", status)
}

func TestCalculateAppObservedStatusPreservesServingLKGAfterFailedOperation(t *testing.T) {
	t.Parallel()

	app := model.App{
		Spec: model.AppSpec{
			Image:     "registry.example/argus-runtime:v1",
			Ports:     []int{7777},
			Replicas:  1,
			RuntimeID: model.DefaultManagedRuntimeID,
		},
		Status: model.AppStatus{Phase: "deployed", CurrentReplicas: 1},
	}
	managed := ManagedAppObject{
		Spec:     ManagedAppSpec{AppSpec: app.Spec},
		Metadata: ManagedAppMeta{Generation: 7},
		Status: ManagedAppStatus{
			Phase:              ManagedAppPhaseError,
			ReadyReplicas:      1,
			ObservedGeneration: 7,
			Message:            "zero-downtime deploy refused",
		},
	}
	status := CalculateAppObservedStatus(app, AppRuntimeObservation{
		ManagedApp:              managed,
		Found:                   true,
		Complete:                true,
		Fresh:                   true,
		ObservedAt:              time.Now().UTC(),
		ClusterID:               "cluster-uid",
		NamespacePresent:        boolPointer(true),
		ServicePresent:          boolPointer(true),
		EndpointPresent:         boolPointer(true),
		EndpointReady:           boolPointer(true),
		PhysicalReplicas:        intPointer(1),
		PhysicalDesiredReplicas: intPointer(1),
		ImagePresent:            boolPointer(true),
	})
	testkit.Requiref(t, !(status.Phase != "deployed" || status.Reason != AppObservationReasonManagedAppErrorLKGServing), "healthy serving LKG must remain deployed while exposing the error reason: %+v", status)
	testkit.Requiref(t, status.Message == "zero-downtime deploy refused", "failed operation message must remain visible: %+v", status)
}

func TestCalculateAppObservedStatusRestoresInvalidatedLKGWithFreshRuntimeEvidence(t *testing.T) {
	t.Parallel()

	readyAt := time.Now().UTC().Add(-time.Minute)
	failure := &model.AppOperationFailure{ID: "op-right-sizing", Type: model.OperationTypeDeploy}
	app := model.App{
		Spec: model.AppSpec{
			Image:     "registry.example/argus-runtime:v1",
			Ports:     []int{7777},
			Replicas:  1,
			RuntimeID: model.DefaultManagedRuntimeID,
		},
		Status: model.AppStatus{
			Phase:                 "unknown",
			CurrentReplicas:       1,
			CurrentReleaseReadyAt: &readyAt,
			LastOperationID:       failure.ID,
			LastFailedOperation:   failure,
		},
	}
	managed := ManagedAppObject{
		Spec:     ManagedAppSpec{AppSpec: app.Spec},
		Metadata: ManagedAppMeta{Generation: 7},
		Status: ManagedAppStatus{
			Phase:              ManagedAppPhaseError,
			ReadyReplicas:      1,
			ObservedGeneration: 7,
			Message:            "zero-downtime deploy refused",
		},
	}
	status := CalculateAppObservedStatus(app, AppRuntimeObservation{
		ManagedApp: managed, Found: true, Complete: true, Fresh: true,
		ObservedAt: time.Now().UTC(), ClusterID: "cluster-uid",
		NamespacePresent: boolPointer(true), ServicePresent: boolPointer(true),
		EndpointPresent: boolPointer(true), EndpointReady: boolPointer(true),
		PhysicalReplicas: intPointer(1), PhysicalDesiredReplicas: intPointer(1), ImagePresent: boolPointer(true),
	})
	testkit.Requiref(t, !(status.Phase != "deployed" || status.Reason != AppObservationReasonManagedAppErrorLKGServing), "fresh runtime evidence must restore the invalidated serving LKG: %+v", status)
}

func TestCalculateAppObservedStatusPreservesServingLKGAfterSuccessfulScale(t *testing.T) {
	t.Parallel()

	readyAt := time.Now().UTC().Add(-time.Minute)
	app := model.App{
		Spec: model.AppSpec{
			Image:     "registry.example/argus-runtime:v1",
			Ports:     []int{7777},
			Replicas:  1,
			RuntimeID: model.DefaultManagedRuntimeID,
		},
		Status: model.AppStatus{
			Phase:                 "scaled",
			CurrentReplicas:       1,
			CurrentReleaseReadyAt: &readyAt,
			LastOperationID:       "op-scale-success",
			LastFailedOperation:   &model.AppOperationFailure{ID: "op-old-failure", Type: model.OperationTypeDeploy},
		},
	}
	managed := ManagedAppObject{
		Spec:     ManagedAppSpec{AppSpec: app.Spec},
		Metadata: ManagedAppMeta{Generation: 7},
		Status: ManagedAppStatus{
			Phase:              ManagedAppPhaseError,
			ReadyReplicas:      1,
			ObservedGeneration: 7,
			Message:            "zero-downtime deploy refused",
		},
	}
	status := CalculateAppObservedStatus(app, AppRuntimeObservation{
		ManagedApp:              managed,
		Found:                   true,
		Complete:                true,
		Fresh:                   true,
		ObservedAt:              time.Now().UTC(),
		ClusterID:               "cluster-uid",
		NamespacePresent:        boolPointer(true),
		ServicePresent:          boolPointer(true),
		EndpointPresent:         boolPointer(true),
		EndpointReady:           boolPointer(true),
		PhysicalReplicas:        intPointer(1),
		PhysicalDesiredReplicas: intPointer(1),
		ImagePresent:            boolPointer(true),
	})
	testkit.Requiref(t, !(status.Phase != "deployed" || status.Reason != AppObservationReasonManagedAppErrorLKGServing), "successful scaled serving baseline must remain deployed while exposing the error reason: %+v", status)
}

func TestCalculateAppObservedStatusDoesNotRestoreUnknownWithoutCompletedLKG(t *testing.T) {
	t.Parallel()

	failure := &model.AppOperationFailure{ID: "op-initial", Type: model.OperationTypeDeploy}
	app := model.App{
		Spec: model.AppSpec{Image: "registry.example/runtime:v1", Ports: []int{7777}, Replicas: 1},
		Status: model.AppStatus{
			Phase:               "unknown",
			CurrentReplicas:     1,
			LastOperationID:     failure.ID,
			LastFailedOperation: failure,
		},
	}
	managed := ManagedAppObject{
		Spec:     ManagedAppSpec{AppSpec: app.Spec},
		Metadata: ManagedAppMeta{Generation: 1},
		Status:   ManagedAppStatus{Phase: ManagedAppPhaseError, ReadyReplicas: 1, ObservedGeneration: 1},
	}
	status := CalculateAppObservedStatus(app, AppRuntimeObservation{
		ManagedApp: managed, Found: true, Complete: true, Fresh: true,
		ObservedAt: time.Now().UTC(), ClusterID: "cluster-uid",
		NamespacePresent: boolPointer(true), ServicePresent: boolPointer(true),
		EndpointPresent: boolPointer(true), EndpointReady: boolPointer(true),
		PhysicalReplicas: intPointer(1), PhysicalDesiredReplicas: intPointer(1), ImagePresent: boolPointer(true),
	})
	testkit.Requiref(t, !(status.Phase != "failed" || status.Reason != AppObservationReasonManagedAppError), "unknown status without a completed durable release must remain failed: %+v", status)
}

func TestCalculateAppObservedStatusDoesNotPromoteInitialFailureToLKG(t *testing.T) {
	t.Parallel()

	app := model.App{
		Spec:   model.AppSpec{Image: "registry.example/runtime:v1", Ports: []int{7777}, Replicas: 1},
		Status: model.AppStatus{Phase: "failed"},
	}
	managed := ManagedAppObject{
		Spec:     ManagedAppSpec{AppSpec: app.Spec},
		Metadata: ManagedAppMeta{Generation: 1},
		Status:   ManagedAppStatus{Phase: ManagedAppPhaseError, ReadyReplicas: 1, ObservedGeneration: 1},
	}
	status := CalculateAppObservedStatus(app, AppRuntimeObservation{
		ManagedApp: managed, Found: true, Complete: true, Fresh: true,
		ObservedAt: time.Now().UTC(), ClusterID: "cluster-uid",
		NamespacePresent: boolPointer(true), ServicePresent: boolPointer(true),
		EndpointPresent: boolPointer(true), EndpointReady: boolPointer(true),
		PhysicalReplicas: intPointer(1), PhysicalDesiredReplicas: intPointer(1), ImagePresent: boolPointer(true),
	})
	testkit.Requiref(t, !(status.Phase != "failed" || status.Reason != AppObservationReasonManagedAppError), "a runtime without a durable deployed LKG must remain failed, got %+v", status)
}

func TestCalculateAppObservedStatusDoesNotPreserveLKGWithoutEndpointEvidence(t *testing.T) {
	t.Parallel()

	app := model.App{
		Spec:   model.AppSpec{Image: "registry.example/argus-runtime:v1", Ports: []int{7777}, Replicas: 1},
		Status: model.AppStatus{Phase: "deployed", CurrentReplicas: 1},
	}
	managed := ManagedAppObject{
		Spec:     ManagedAppSpec{AppSpec: app.Spec},
		Metadata: ManagedAppMeta{Generation: 7},
		Status:   ManagedAppStatus{Phase: ManagedAppPhaseError, ReadyReplicas: 1, ObservedGeneration: 7},
	}
	status := CalculateAppObservedStatus(app, AppRuntimeObservation{
		ManagedApp: managed, Found: true, Complete: true, Fresh: true,
		ObservedAt: time.Now().UTC(), ClusterID: "cluster-uid",
		NamespacePresent: boolPointer(true), ServicePresent: boolPointer(true),
		EndpointPresent: boolPointer(false), EndpointReady: boolPointer(false),
		PhysicalReplicas: intPointer(1), PhysicalDesiredReplicas: intPointer(1), ImagePresent: boolPointer(true),
	})
	testkit.Requiref(t, status.Phase == "failed", "missing endpoint evidence must remain failed closed, got %+v", status)
}

func TestApplyAppObservedStatusPreservesStoredStateAndClearsUnknownReplicaClaim(t *testing.T) {
	storedUpdatedAt := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	observedAt := time.Date(2026, 7, 29, 0, 0, 0, 0, time.UTC)
	app := model.App{Status: model.AppStatus{
		Phase: "deployed", CurrentRuntimeID: model.DefaultManagedRuntimeID,
		CurrentReplicas: 1, UpdatedAt: storedUpdatedAt,
	}}
	updated := ApplyAppObservedStatus(app, model.AppObservedStatus{
		Phase: "unknown", RuntimeID: model.DefaultManagedRuntimeID,
		ObservedAt: observedAt, EvidenceSource: AppObservationSourceKubernetesAPI,
	})
	if updated.StoredStatus == nil || updated.StoredStatus.Phase != "deployed" || updated.StoredStatus.CurrentReplicas != 1 {
		t.Fatalf("durable status was not preserved: %+v", updated.StoredStatus)
	}
	testkit.Requiref(t, !(updated.Status.Phase != "unknown" || updated.Status.CurrentReplicas != 0 || !updated.Status.UpdatedAt.Equal(observedAt)), "legacy projection reused stale runtime state: %+v", updated.Status)
}

func TestApplyAppObservedStatusDoesNotPromotePriorObservationToStoredState(t *testing.T) {
	failed := &model.AppOperationFailure{ID: "op-failed", Type: model.OperationTypeDeploy}
	app := model.App{
		Status: model.AppStatus{Phase: "unknown", CurrentReplicas: 0},
		StoredStatus: &model.AppStatus{
			Phase:               "deployed",
			CurrentReplicas:     2,
			LastFailedOperation: failed,
		},
	}
	updated := ApplyAppObservedStatus(app, model.AppObservedStatus{
		Phase: "unavailable", RuntimeID: "runtime-a", ObservedAt: time.Now().UTC(), EvidenceSource: AppObservationSourceKubernetesAPI,
		ReadyReplicas: intPointer(0),
	})
	if updated.StoredStatus == nil || updated.StoredStatus.Phase != "deployed" || updated.StoredStatus.CurrentReplicas != 2 {
		t.Fatalf("durable stored state was replaced by the previous observation: %+v", updated.StoredStatus)
	}
	if updated.StoredStatus.LastFailedOperation == nil || updated.StoredStatus.LastFailedOperation.ID != failed.ID {
		t.Fatalf("durable last failure was lost during re-overlay: %+v", updated.StoredStatus)
	}
}

func TestCalculateAppObservedStatusFailsClosedOnRuntimeInvariants(t *testing.T) {
	app := model.App{
		Spec:   model.AppSpec{RuntimeID: model.DefaultManagedRuntimeID, Replicas: 1, Ports: []int{8080}},
		Status: model.AppStatus{Phase: "deployed", CurrentReplicas: 1},
	}
	base := func() AppRuntimeObservation {
		return AppRuntimeObservation{
			ManagedApp: ManagedAppObject{
				Metadata: ManagedAppMeta{Generation: 7},
				Status: ManagedAppStatus{
					Phase:              ManagedAppPhaseReady,
					DesiredReplicas:    1,
					ReadyReplicas:      1,
					ObservedGeneration: 7,
				},
			},
			Found:                   true,
			Complete:                true,
			Fresh:                   true,
			ObservedAt:              time.Now().UTC(),
			ClusterID:               "cluster-uid",
			NamespacePresent:        boolPointer(true),
			ServicePresent:          boolPointer(true),
			EndpointPresent:         boolPointer(true),
			EndpointReady:           boolPointer(true),
			PhysicalReplicas:        intPointer(1),
			PhysicalDesiredReplicas: intPointer(1),
			ImagePresent:            boolPointer(true),
		}
	}
	tests := []struct {
		name      string
		violation string
		mutate    func(*AppRuntimeObservation)
	}{
		{name: "namespace missing", violation: "namespace_missing", mutate: func(in *AppRuntimeObservation) { in.NamespacePresent = boolPointer(false) }},
		{name: "service missing", violation: "service_missing", mutate: func(in *AppRuntimeObservation) { in.ServicePresent = boolPointer(false) }},
		{name: "endpoint missing", violation: "endpoint_missing", mutate: func(in *AppRuntimeObservation) { in.EndpointPresent = boolPointer(false) }},
		{name: "endpoint unready", violation: "endpoint_unready", mutate: func(in *AppRuntimeObservation) { in.EndpointReady = boolPointer(false) }},
		{name: "image missing", violation: "image_missing", mutate: func(in *AppRuntimeObservation) { in.ImagePresent = boolPointer(false) }},
		{name: "physical replicas zero", violation: "physical_replicas_zero", mutate: func(in *AppRuntimeObservation) { in.PhysicalReplicas = intPointer(0) }},
		{name: "physical desired below durable desired", violation: "physical_desired_replicas_below_desired", mutate: func(in *AppRuntimeObservation) { in.PhysicalDesiredReplicas = intPointer(0) }},
		{name: "desired replicas unready", violation: "desired_replicas_unready", mutate: func(in *AppRuntimeObservation) {
			in.ManagedApp.Status.ReadyReplicas = 0
			in.PhysicalReplicas = nil
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			evidence := base()
			test.mutate(&evidence)
			status := CalculateAppObservedStatus(app, evidence)
			if status.Phase != "unavailable" {
				t.Fatalf("invariant %s must fail a ready state closed, got %+v", test.violation, status)
			}
			testkit.Requiref(t, slices.Contains(status.InvariantViolations, test.violation), "missing invariant %s in %+v", test.violation, status.InvariantViolations)
		})
	}
}

func TestCalculateAppObservedStatusDoesNotDuplicateEvidenceInvariants(t *testing.T) {
	t.Parallel()

	app := model.App{
		Spec:   model.AppSpec{Image: "registry.example/app:v2", RuntimeID: model.DefaultManagedRuntimeID, Replicas: 1},
		Status: model.AppStatus{Phase: "deployed", CurrentReplicas: 1},
	}
	managed := ManagedAppObject{
		Metadata: ManagedAppMeta{Generation: 2},
		Status: ManagedAppStatus{
			Phase:              ManagedAppPhaseReady,
			ReadyReplicas:      1,
			ObservedGeneration: 2,
		},
	}
	status := CalculateAppObservedStatus(app, AppRuntimeObservation{
		ManagedApp:          managed,
		Found:               true,
		Complete:            true,
		Fresh:               true,
		ObservedAt:          time.Now().UTC(),
		ClusterID:           "cluster-uid",
		ImagePresent:        boolPointer(false),
		InvariantViolations: []string{"current_image_mismatch"},
	})
	counts := make(map[string]int)
	for _, violation := range status.InvariantViolations {
		counts[violation]++
	}
	if counts["current_image_mismatch"] != 1 || counts["image_missing"] != 1 {
		t.Fatalf("runtime invariants must be unique, got %+v", status.InvariantViolations)
	}
}

func boolPointer(value bool) *bool { return &value }

func intPointer(value int) *int { return &value }

const runtimeManagedAppReadyForObservedStatusTest = ManagedAppPhaseReady
