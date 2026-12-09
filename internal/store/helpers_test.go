package store

import (
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestRepairFailedAppPhaseDoesNotReuseManagedReleaseReadyTimestamp(t *testing.T) {
	t.Parallel()

	readyAt := time.Date(2026, time.April, 7, 1, 38, 22, 0, time.UTC)
	app := model.App{
		Status: model.AppStatus{
			Phase:                 "failed",
			CurrentReleaseReadyAt: &readyAt,
		},
	}

	testkit.Require(t, repairFailedAppPhase(&app), "expected failed phase to be repaired")
	testkit.Requiref(t, app.Status.Phase == "unknown", "expected unknown phase without fresh runtime evidence, got %q", app.Status.Phase)
}

func TestRepairFailedAppPhaseDoesNotReuseManagedReleaseStartedTimestamp(t *testing.T) {
	t.Parallel()

	startedAt := time.Date(2026, time.April, 7, 1, 37, 50, 0, time.UTC)
	app := model.App{
		Status: model.AppStatus{
			Phase:                   "failed",
			CurrentReleaseStartedAt: &startedAt,
		},
	}

	testkit.Require(t, repairFailedAppPhase(&app), "expected failed phase to be repaired")
	testkit.Requiref(t, app.Status.Phase == "unknown", "expected unknown phase without fresh runtime evidence, got %q", app.Status.Phase)
}

func TestHistoricalFailedOperationDoesNotSuppressLaterOperation(t *testing.T) {
	t.Parallel()

	status := model.AppStatus{
		Phase:           "deployed",
		CurrentReplicas: 1,
		LastOperationID: "op-success",
		LastFailedOperation: &model.AppOperationFailure{
			ID: "op-old-failure",
		},
	}
	testkit.Require(t, !model.AppHasCurrentFailedOperation(status), "a failure superseded by a later operation must not remain current")
	app := model.App{Status: status}
	if invalidateStoredPhaseAfterFailure(&app) {
		t.Fatalf("historical failure unexpectedly invalidated current phase: %+v", app.Status)
	}
	testkit.Requiref(t, app.Status.Phase == "deployed", "historical failure changed current phase to %q", app.Status.Phase)
}

func TestFreshObservedStatusRestoresServingPhaseWithFailureHistory(t *testing.T) {
	t.Parallel()
	failureAt := time.Date(2026, 9, 1, 12, 36, 2, 0, time.UTC)
	observedAt := failureAt.Add(time.Minute)
	app := model.App{Status: model.AppStatus{
		Phase:           "deployed",
		CurrentReplicas: 1,
		LastOperationID: "failed-op",
		ObservedAt:      &observedAt,
		LastFailedOperation: &model.AppOperationFailure{
			ID:        "failed-op",
			UpdatedAt: failureAt,
		},
	}}
	testkit.Require(t, !invalidateStoredPhaseAfterFailure(&app), "fresh observed serving evidence was invalidated")
	testkit.Requiref(t, app.Status.Phase == "deployed", "fresh observed status changed phase to %q", app.Status.Phase)
}
