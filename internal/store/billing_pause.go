package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/contract"
	"fugue/internal/store/internal/billingpausepg"
)

type BillingPauseTarget = contract.BillingPauseTarget

type AppRuntimeControlState = billingpausepg.AppControlState

func billingPaidAppRuntime(index billingStateIndex, app model.App, runtimeID string) bool {
	if isBillableManagedRuntimeType(index.runtimeType(runtimeID)) {
		return true
	}
	_, paid := publicRuntimeChargeComponentForResourcesWithIndex(index, app.TenantID, runtimeID, appEffectiveResources(app.Spec))
	return paid
}

func billingPaidPostgresRuntime(index billingStateIndex, service model.BackingService, runtimeID string) bool {
	if !isBillableManagedBackingService(service) || service.Spec.Postgres == nil {
		return false
	}
	if isBillableManagedRuntimeType(index.runtimeType(runtimeID)) {
		return true
	}
	_, paid := publicRuntimeChargeComponentForResourcesWithIndex(index, service.TenantID, runtimeID, backingServiceResources(service))
	return paid
}

func (snapshot TenantBillingSnapshot) BillingPauseTargets() []BillingPauseTarget {
	index := newBillingStateIndex(&storeProjection{Runtimes: snapshot.Runtimes})
	depleted := make(map[string]bool, len(snapshot.Billings))
	for _, record := range snapshot.Billings {
		depleted[record.TenantID] = record.BalanceMicroCents <= 0
	}
	appRuntimes := make(map[string]string, len(snapshot.Apps))
	var targets []BillingPauseTarget
	for _, app := range snapshot.Apps {
		runtimeID := strings.TrimSpace(app.Status.CurrentRuntimeID)
		if runtimeID == "" {
			runtimeID = app.Spec.RuntimeID
		}
		appRuntimes[app.ID] = runtimeID
		if !depleted[app.TenantID] || !billingPaidAppRuntime(index, app, runtimeID) {
			continue
		}
		targets = append(targets, BillingPauseTarget{
			BillingWorkloadPause: model.BillingWorkloadPause{ID: app.ID, Name: app.Name, Kind: model.BillingWorkloadApp},
			TenantID:             app.TenantID, ProjectID: app.ProjectID, RuntimeID: runtimeID,
		})
	}
	for _, db := range snapshot.BackingServices {
		runtimeID := backingServiceRuntimeID(db, appRuntimes[db.OwnerAppID])
		if !depleted[db.TenantID] || !billingPaidPostgresRuntime(index, db, runtimeID) || db.Spec.Postgres.Suspended {
			continue
		}
		targets = append(targets, BillingPauseTarget{
			BillingWorkloadPause: model.BillingWorkloadPause{ID: db.ID, Name: db.Name, Kind: model.BillingWorkloadPostgres},
			TenantID:             db.TenantID, ProjectID: db.ProjectID, RuntimeID: runtimeID,
		})
	}
	return targets
}

func (s *Store) BillingPauseTargets(ctx context.Context) ([]BillingPauseTarget, error) {
	return billingpausepg.Targets(ctx, s.db)
}

func (s *Store) BillingWorkloadPauses(ctx context.Context, tenantID, projectID, appID string) ([]model.BillingWorkloadPause, error) {
	return billingpausepg.List(ctx, s.db, tenantID, projectID, appID)
}

// BeginBillingPause serializes with top-ups and resume. A preview or stale
// settlement result cannot write a hold after a top-up has cleared the debt.
func (s *Store) BeginBillingPause(ctx context.Context, target BillingPauseTarget, nodes []string) (bool, error) {
	return billingpausepg.Begin(ctx, s.db, target, nodes,
		func(ctx context.Context, tx *sql.Tx, tenantID string) (int64, error) {
			ledger, err := s.pgGetTenantBillingRecordTx(ctx, tx, tenantID, true)
			return ledger.BalanceMicroCents, err
		}, s.checkBillingPausePlacement)
}

func (s *Store) checkBillingPausePlacement(ctx context.Context, tx *sql.Tx, target BillingPauseTarget) (bool, error) {
	state, err := s.pgLoadTenantBillingStateTx(ctx, tx, target.TenantID)
	if err != nil {
		return false, err
	}
	index := newBillingStateIndex(&state)
	validPlacement := false
	switch target.Kind {
	case model.BillingWorkloadApp:
		for _, app := range state.Apps {
			if app.ID == target.ID && !isDeletedApp(app) && app.Spec.RuntimeID == target.RuntimeID &&
				(app.Status.CurrentRuntimeID == "" || app.Status.CurrentRuntimeID == target.RuntimeID) {
				validPlacement = billingPaidAppRuntime(index, app, target.RuntimeID)
				break
			}
		}
	case model.BillingWorkloadPostgres:
		if db, found := index.service(target.ID); found && db.Spec.Postgres != nil && !db.Spec.Postgres.Suspended {
			var fallback string
			for _, app := range state.Apps {
				if app.ID == db.OwnerAppID && app.Spec.RuntimeID != "" &&
					(app.Status.CurrentRuntimeID == "" || app.Status.CurrentRuntimeID == app.Spec.RuntimeID) {
					fallback = app.Spec.RuntimeID
					break
				}
			}
			validPlacement = backingServiceRuntimeID(db, fallback) == target.RuntimeID && billingPaidPostgresRuntime(index, db, target.RuntimeID)
		}
	}
	return validPlacement, nil
}

type BillingPauseEvidence = billingpausepg.Evidence

// RunBillingPause holds the episode row lock across a bounded Kubernetes
// reconciliation. Resume cannot race with an obsolete scale-down write.
func (s *Store) RunBillingPause(ctx context.Context, tenantID, id string, reconcile func(*BillingPauseEvidence) (bool, error)) (bool, error) {
	return billingpausepg.Reconcile(ctx, s.db, tenantID, id,
		func(ctx context.Context, tx *sql.Tx, tenantID string) error {
			_, err := s.pgGetTenantBillingRecordTx(ctx, tx, tenantID, true)
			return err
		},
		func(ctx context.Context, tx *sql.Tx, tenantID string) error {
			_, _, _, err := s.pgAccrueTenantBillingTx(ctx, tx, tenantID, time.Now().UTC())
			return err
		}, reconcile)
}

func (s *Store) AppRuntimeControlStates(ctx context.Context, apps []model.App) (map[string]AppRuntimeControlState, error) {
	return billingpausepg.AppControlStates(ctx, s.db, apps)
}

func (s *Store) BillingWorkloadHeld(ctx context.Context, tenantID, id string) (bool, error) {
	return billingpausepg.Held(ctx, s.db, tenantID, id)
}

func (s *Store) ResumeBillingWorkload(ctx context.Context, tenantID, id string, principal model.Principal) error {
	return billingpausepg.Resume(ctx, s.db, tenantID, id, principal,
		func(ctx context.Context, tx *sql.Tx, tenantID string) (int64, func(string) error, error) {
			record, state, index, err := s.pgAccrueTenantBillingTx(ctx, tx, tenantID, time.Now().UTC())
			if err != nil {
				return 0, nil, err
			}
			return record.BalanceMicroCents, func(id string) error {
				for _, app := range state.Apps {
					if app.ID != id || app.Spec.Replicas <= 0 || !isBillableManagedRuntimeType(index.runtimeType(app.Spec.RuntimeID)) {
						continue
					}
					current := addResourceSpec(tenantManagedCommittedResourcesForBillingWithIndex(&state, index, record), tenantRecoveryReservedResources(&state, tenantID))
					additional := multiplyResourceSpec(appEffectiveResources(app.Spec), int64(max(0, app.Spec.Replicas-app.Status.CurrentReplicas)))
					if err := validateTenantManagedCapacityIncrease(record, current, addResourceSpec(current, additional)); err != nil {
						return err
					}
				}
				return nil
			}, nil
		})
}

var (
	ErrBillingResumeForbidden = contract.ErrBillingResumeForbidden
	ErrBillingWorkloadPaused  = errors.New("workload paused for billing; replenish the balance and resume it explicitly")
)
