package store

import (
	"context"
	"sort"
	"time"

	"fugue/internal/model"
	retirement "fugue/internal/releaseretirement/contract"
	"fugue/internal/store/internal/apprelease"
)

type AppReleaseRetirementTarget = apprelease.RetirementTarget

// Scheduling discovery never needs executable snapshots or every historical
// release row. Return each app once; the retirement transaction still reloads
// its exact release, operation and traffic policy before making any mutation.
func (s *Store) ListAppReleaseRetirementTargets(ctx context.Context) ([]AppReleaseRetirementTarget, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := s.ensureDatabaseReady(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return s.appReleases().RetirementTargets(ctx)
}

// retireStoppedHistoricalAppRelease records observed resource identity only in
// the same transaction that makes an unbound historical release a tombstone.
// A damaged intent snapshot never gains a bound, reactivatable intermediate state.
func (s *Store) retireStoppedHistoricalAppRelease(ctx context.Context, previous, stable model.AppRelease, policy model.AppTrafficPolicy, op model.Operation, workload model.AppReleaseWorkload) (model.AppRelease, error) {
	if previous.RevisionWorkload != nil || previous.Role != model.AppReleaseRolePrevious || previous.Status != model.AppReleaseStatusDraining || workload.DeploymentGeneration < 1 || !workload.BoundAt.IsZero() {
		return model.AppRelease{}, ErrInvalidInput
	}
	for _, v := range []string{workload.OperationID, workload.Namespace, workload.DeploymentName, workload.DeploymentUID, workload.ServiceName, workload.ServiceUID, workload.ReleaseKey, workload.RuntimeID, workload.ImageRef} {
		if v == "" {
			return model.AppRelease{}, ErrInvalidInput
		}
	}
	return s.retireDrainedAppRelease(ctx, previous, stable, policy, &op, &workload)
}

// Commit only against the exact release and policy versions that passed the
// gates. Do not overwrite a newer rollback, retention or canonical target.
func (s *Store) retireDrainedAppRelease(ctx context.Context, previous, stable model.AppRelease, policy model.AppTrafficPolicy, source *model.Operation, workload *model.AppReleaseWorkload) (model.AppRelease, error) {
	if previous.ID == "" || stable.ID == "" || previous.ID == stable.ID || policy.AppID == "" {
		return model.AppRelease{}, ErrInvalidInput
	}
	if err := ctx.Err(); err != nil {
		return model.AppRelease{}, err
	}
	return s.pgRetireDrainedAppRelease(ctx, previous, stable, policy, source, workload)
}

func (s *Store) pgRetireDrainedAppRelease(ctx context.Context, previous, stable model.AppRelease, policy model.AppTrafficPolicy, source *model.Operation, workload *model.AppReleaseWorkload) (model.AppRelease, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.AppRelease{}, err
	}
	defer tx.Rollback()
	var op model.Operation
	if source != nil {
		op, err = s.pgGetOperationTx(ctx, tx, source.ID, true)
		if err != nil {
			return model.AppRelease{}, mapDBErr(err)
		}
	}
	// Match completed-deploy sync: traffic row, then release rows. A stale
	// legacy writer using reverse order is rejected by PostgreSQL deadlock
	// detection and retried with fresh evidence, never treated as success.
	currentPolicy, err := apprelease.TrafficPolicyForUpdate(ctx, tx, policy.AppID)
	if err != nil {
		return model.AppRelease{}, mapDBErr(err)
	}
	ids := []string{previous.ID, stable.ID}
	sort.Strings(ids)
	current := map[string]model.AppRelease{}
	for _, id := range ids {
		r, err := apprelease.ReleaseForUpdate(ctx, tx, id)
		if err != nil {
			return model.AppRelease{}, mapDBErr(err)
		}
		current[id] = r
	}
	currentSnapshot := retirement.Snapshot{Previous: current[previous.ID], Stable: current[stable.ID], Traffic: currentPolicy}
	observedSnapshot := retirement.Snapshot{Previous: previous, Stable: stable, Traffic: policy}
	result, ok := retirement.SettleDrained(currentSnapshot, observedSnapshot, time.Now().UTC())
	if !ok {
		return model.AppRelease{}, ErrConflict
	}
	repository := s.appReleases()
	if source != nil {
		events, err := pgReleaseWorkloadSourceEvents(ctx, tx, previous)
		if err != nil {
			return model.AppRelease{}, err
		}
		bound, err := migrateReleaseWorkload(current[previous.ID], previous, op, *source, *workload, events)
		if err != nil {
			return model.AppRelease{}, err
		}
		result.RevisionWorkload = bound.RevisionWorkload
		result.StatusReason = "historical runtime verified stopped; original intent retained for audit"
		if err := repository.WriteWorkloadBindingTx(ctx, tx, previous.ID, bound.RevisionWorkload, nil); err != nil {
			return model.AppRelease{}, err
		}
	}
	result, err = repository.UpdateTx(ctx, tx, result)
	if err != nil {
		return model.AppRelease{}, err
	}
	if err = tx.Commit(); err != nil {
		return model.AppRelease{}, mapDBErr(err)
	}
	return result, nil
}
