package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"reflect"
	"time"

	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/storagecapacity"
	"fugue/internal/store/internal/apprelease"
)

func activeRecovery(records []model.AppRecoveryRecord, appID string) bool {
	for _, r := range records {
		if r.AppID == appID && r.Active {
			return true
		}
	}
	return false
}

// Reserve two independent app instances, subtracting the already accounted
// replicas. Backing databases are shared and must not be counted twice. This
// affects admission and available capacity only, never ledger activation.
func tenantRecoveryReservedResources(st *storeProjection, tenantID string) model.BillingResourceSpec {
	var total model.BillingResourceSpec
	if st == nil {
		return total
	}
	for _, app := range st.Apps {
		if app.TenantID != tenantID || isDeletedApp(app) || !(app.Status.RecoveryCapacityReserved || activeRecovery(st.AppRecoveries, app.ID)) {
			continue
		}
		for replicas := app.Status.CurrentReplicas; replicas < 2; replicas++ {
			total = addResourceSpec(total, appEffectiveResources(app.Spec))
		}
	}
	return total
}

func validateRecoveryCapacity(st *storeProjection, app model.App, record model.TenantBilling) error {
	current := addResourceSpec(tenantManagedCommittedResourcesForBilling(st, record), tenantRecoveryReservedResources(st, app.TenantID))
	projection := cloneTenantBillingState(st)
	i := findApp(&projection, app.ID)
	if i < 0 {
		return ErrNotFound
	}
	projection.Apps[i].Status.RecoveryCapacityReserved = true
	next := addResourceSpec(tenantManagedCommittedResourcesForBilling(&projection, record), tenantRecoveryReservedResources(&projection, app.TenantID))
	return validateTenantOperationBilling(record, current, next, 0, 0)
}

func (s *Store) ListAppRecoveries(appID string) ([]model.AppRecoveryRecord, error) {
	out := []model.AppRecoveryRecord{}
	if err := s.ensureDatabaseReady(); err != nil {
		return nil, err
	}
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) ([]model.AppRecoveryRecord, error) {
		rows, err := s.db.QueryContext(ctx, `SELECT record_json FROM fugue_app_recoveries WHERE app_id=$1 ORDER BY id DESC`, appID)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		for rows.Next() {
			var raw []byte
			var r model.AppRecoveryRecord
			if err := rows.Scan(&raw); err != nil {
				return nil, err
			}
			if err := json.Unmarshal(raw, &r); err != nil {
				return nil, err
			}
			out = append(out, r)
		}
		return out, rows.Err()
	})
}

func (s *Store) AppRecoveryHeld(appID string) (bool, error) {
	if err := s.ensureDatabaseReady(); err != nil {
		return false, err
	}
	return withTimeoutValue(s, 5*time.Second, func(ctx context.Context) (bool, error) {
		return pgRecoveryHeld(ctx, s.db, appID)
	})
}

func pgRecoveryHeld(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, appID string) (bool, error) {
	var held bool
	err := q.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_app_recoveries WHERE app_id=$1 AND active)`, appID).Scan(&held)
	return held, err
}

func (s *Store) recoveryGuardedTx(ctx context.Context, appID string) (*sql.Tx, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	if err := s.lockAppOutsideRecovery(ctx, tx, appID); err != nil {
		tx.Rollback()
		return nil, err
	}
	return tx, nil
}

func (s *Store) lockAppOutsideRecovery(ctx context.Context, tx *sql.Tx, appID string) error {
	if _, err := s.pgGetAppTx(ctx, tx, appID, true); err != nil {
		return mapDBErr(err)
	}
	held, err := appMutationHeldTx(ctx, tx, appID)
	if err != nil {
		return err
	}
	if held {
		return ErrConflict
	}
	return nil
}

// Serialize intent, hold, operations and cutover on the same app row.
func (s *Store) mutateAppRecovery(appID string, traffic bool, fn func(*storeProjection) error) error {
	if err := s.ensureDatabaseReady(); err != nil {
		return err
	}
	return s.withTx(15*time.Second, func(ctx context.Context, tx *sql.Tx) error {
		app, err := s.pgGetAppTx(ctx, tx, appID, true)
		if err != nil {
			return mapDBErr(err)
		}
		st := storeProjection{Apps: []model.App{app}}
		rows, err := tx.QueryContext(ctx, `SELECT record_json FROM fugue_app_recoveries WHERE app_id=$1 FOR UPDATE`, appID)
		if err != nil {
			return err
		}
		for rows.Next() {
			var raw []byte
			var r model.AppRecoveryRecord
			if err := rows.Scan(&raw); err != nil {
				rows.Close()
				return err
			}
			if err := json.Unmarshal(raw, &r); err != nil {
				rows.Close()
				return err
			}
			st.AppRecoveries = append(st.AppRecoveries, r)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		rows, err = tx.QueryContext(ctx, `SELECT id, status FROM fugue_operations WHERE app_id=$1 AND status IN ('pending','running','waiting-agent')`, appID)
		if err != nil {
			return err
		}
		for rows.Next() {
			var op model.Operation
			op.AppID = appID
			if err := rows.Scan(&op.ID, &op.Status); err != nil {
				rows.Close()
				return err
			}
			st.Operations = append(st.Operations, op)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if traffic {
			releases, err := apprelease.ReleasesForRecovery(ctx, tx, appID)
			if err != nil {
				return err
			}
			st.AppReleases = append(st.AppReleases, releases...)
			p, e := apprelease.TrafficPolicyForUpdate(ctx, tx, appID)
			if e == nil {
				st.AppTrafficPolicies = append(st.AppTrafficPolicies, p)
			} else if e != sql.ErrNoRows {
				return e
			}
		}
		beforeJSON, _ := json.Marshal(st)
		var before storeProjection
		if err := json.Unmarshal(beforeJSON, &before); err != nil {
			return err
		}
		if err := fn(&st); err != nil {
			return err
		}
		if !activeRecovery(before.AppRecoveries, appID) && activeRecovery(st.AppRecoveries, appID) {
			now := time.Now().UTC()
			billing, err := s.pgEnsureTenantBillingRecordTx(ctx, tx, app.TenantID, true, now)
			if err != nil {
				return err
			}
			capacityState, err := s.pgLoadTenantBillingStateTx(ctx, tx, app.TenantID)
			if err != nil {
				return err
			}
			if err := validateRecoveryCapacity(&capacityState, app, billing); err != nil {
				return err
			}
		}
		if !reflect.DeepEqual(before.Apps, st.Apps) {
			if err := s.pgUpdateAppTx(ctx, tx, st.Apps[0]); err != nil {
				return err
			}
		}
		for _, r := range st.AppRecoveries {
			raw, err := json.Marshal(r)
			if err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO fugue_app_recoveries (id,app_id,active,record_json) VALUES ($1,$2,$3,$4) ON CONFLICT(id) DO UPDATE SET active=EXCLUDED.active,record_json=EXCLUDED.record_json`, r.ID, r.AppID, r.Active, raw); err != nil {
				return err
			}
		}
		if traffic {
			repository := s.appReleases()
			for _, r := range st.AppReleases {
				i := findAppReleaseByID(before.AppReleases, r.ID)
				if i < 0 {
					_, err = repository.CreateTx(ctx, tx, r)
				} else if !reflect.DeepEqual(before.AppReleases[i], r) {
					_, err = repository.UpdateTx(ctx, tx, r)
				}
				if err != nil {
					return err
				}
			}
			for _, p := range st.AppTrafficPolicies {
				if _, err := repository.SyncTrafficPolicyTx(ctx, tx, p, time.Time{}); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func (s *Store) StartAppRecovery(app model.App, req model.AppRecoveryStartRequest) (model.AppRecoveryRecord, error) {
	if ps := app.Spec.PersistentStorage; ps != nil && ps.StorageReservation != "" {
		return model.AppRecoveryRecord{}, storagecapacity.Unsupported("recovery needs an attested destination with the same capacity contract")
	}
	if err := req.Validate(app.Spec); err != nil {
		return model.AppRecoveryRecord{}, fmt.Errorf("%w: %s", ErrInvalidInput, err)
	}
	var out model.AppRecoveryRecord
	err := s.mutateAppRecovery(app.ID, false, func(st *storeProjection) error {
		i := findApp(st, app.ID)
		if i < 0 {
			return ErrNotFound
		}
		current := st.Apps[i]
		if model.AppSpecSHA256(current.Spec) != model.AppSpecSHA256(app.Spec) || current.TenantID != app.TenantID || activeRecovery(st.AppRecoveries, app.ID) || hasInFlightOperationForApp(st.Operations, app.ID) {
			return ErrConflict
		}
		if err := req.Validate(current.Spec); err != nil {
			return ErrInvalidInput
		}
		now := time.Now().UTC()

		out = model.AppRecoveryRecord{AppRecovery: model.AppRecovery{ID: model.NewID("recovery"), AppID: app.ID, Active: true, Phase: "pending", EvidenceStatus: "pending", CreatedAt: now, UpdatedAt: now}, Version: 1, TenantID: app.TenantID, SourceSpec: current.Spec, Request: req, Deadline: now.Add(time.Duration(req.TimeoutSeconds) * time.Second)}
		st.AppRecoveries = append(st.AppRecoveries, out)
		return nil
	})
	return out, err
}

func (s *Store) SaveAppRecovery(previous, next model.AppRecoveryRecord, cutover bool) (model.AppRecoveryRecord, error) {
	err := s.mutateAppRecovery(previous.AppID, cutover || !next.Active, func(st *storeProjection) error {
		for i, r := range st.AppRecoveries {
			if r.ID != previous.ID {
				continue
			}
			if r.Version != previous.Version || !r.Active {
				return ErrConflict
			}
			if !next.Active && r.CutoverAt != nil && r.SourceReleaseID != "" {
				if ri := findAppReleaseByID(st.AppReleases, r.SourceReleaseID); ri >= 0 {
					old := st.AppReleases[ri]
					old.Role = model.AppReleaseRoleRetired
					old.Status = model.AppReleaseStatusRetired
					now := time.Now().UTC()
					old.RetiredAt = &now
					old.UpdatedAt = now
					st.AppReleases[ri] = old
				}
			}
			if cutover {
				if r.Phase != "probing" || len(next.ProbeResults) != len(r.Request.Probes) || len(next.ProbeResults) == 0 || !reflect.DeepEqual(next.ReplacementSpec, r.ReplacementSpec) {
					return ErrConflict
				}
				for _, probe := range next.ProbeResults {
					if probe.Status != model.AppReleaseGateStatusPass {
						return ErrConflict
					}
				}
				ai := findApp(st, r.AppID)
				if ai < 0 {
					return ErrNotFound
				}
				app := st.Apps[ai]
				if r.ReleaseRequested || time.Now().After(r.Deadline) || r.CutoverAt != nil || next.ReplacementSpec == nil || model.AppSpecSHA256(app.Spec) != model.AppSpecSHA256(r.SourceSpec) || hasInFlightOperationForApp(st.Operations, app.ID) {
					return ErrConflict
				}
				pi := findAppTrafficPolicyByApp(st.AppTrafficPolicies, app.ID)
				if r.SourceTraffic == nil {
					if pi >= 0 {
						return ErrConflict
					}
				} else if pi < 0 || !reflect.DeepEqual(st.AppTrafficPolicies[pi], *r.SourceTraffic) {
					return ErrConflict
				}
				now := time.Now().UTC()
				app.Spec = *next.ReplacementSpec
				app.UpdatedAt = now
				st.Apps[ai] = app
				release, ok := apprelease.StableReleaseForApp(app, now, cloneAppSpec)
				if !ok {
					return ErrInvalidInput
				}
				release.ID = model.NewID("apprel")
				release.DeploymentName = runtime.RuntimeAppResourceName(app)
				release.ServiceName = runtime.RuntimeAppServiceName(app)
				release.RollbackTargetID = ""
				if r.SourceReleaseID != "" {
					if ri := findAppReleaseByID(st.AppReleases, r.SourceReleaseID); ri >= 0 {
						old := st.AppReleases[ri]
						old.Role = model.AppReleaseRolePrevious
						old.Status = model.AppReleaseStatusDraining
						old.RetentionUntil = nil
						old.UpdatedAt = now
						st.AppReleases[ri] = old
					}
				}
				st.AppReleases = append(st.AppReleases, release)
				p := model.AppTrafficPolicy{ID: model.NewID("apptraffic"), TenantID: app.TenantID, AppID: app.ID, CreatedAt: now}
				if pi >= 0 {
					p = st.AppTrafficPolicies[pi]
				}
				p = apprelease.StableTraffic(p, release.ID, now)
				p.CandidateReleaseID = ""
				p.UpdatedByType = "system"
				p.UpdatedByID = r.ID
				if pi >= 0 {
					st.AppTrafficPolicies[pi] = p
				} else {
					st.AppTrafficPolicies = append(st.AppTrafficPolicies, p)
				}
				next.CutoverAt = &now
				next.Phase = "publishing"
			}
			next.Version = r.Version + 1
			next.UpdatedAt = time.Now().UTC()
			st.AppRecoveries[i] = next
			return nil
		}
		return ErrNotFound
	})
	return next, err
}

func (s *Store) ReleaseAppRecovery(appID, id string) (model.AppRecoveryRecord, error) {
	var out model.AppRecoveryRecord
	err := s.mutateAppRecovery(appID, false, func(st *storeProjection) error {
		for i, r := range st.AppRecoveries {
			if r.AppID == appID && r.ID == id {
				if r.Active && !r.ReleaseRequested {
					r.ReleaseRequested = true
					r.Version++
					r.UpdatedAt = time.Now().UTC()
					st.AppRecoveries[i] = r
				}
				out = r
				return nil
			}
		}
		return ErrNotFound
	})
	return out, err
}
