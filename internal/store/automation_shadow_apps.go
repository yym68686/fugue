package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"fugue/internal/automation"
	"fugue/internal/model"
)

const automationShadowAppPageSize = 16

// ReconcileAutomationShadowApps fills one bounded page of missing app summaries.
// The database serializes Controller replicas and saves where the next pass starts.
// Installing the private projection schema enables the maintenance loop.
func (s *Store) ReconcileAutomationShadowApps(ctx context.Context) error {
	if err := s.ensureDatabaseReady(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var installed bool
	if err := tx.QueryRowContext(ctx, `SELECT to_regclass('fugue_automation_shadow.app_observation_scan_v1') IS NOT NULL`).Scan(&installed); err != nil || !installed {
		return err
	}
	var after string
	err = tx.QueryRowContext(ctx, `
SELECT after_app_id FROM fugue_automation_shadow.app_observation_scan_v1
WHERE singleton FOR UPDATE SKIP LOCKED`).Scan(&after)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("claim automation app projection page: %w", err)
	}

	appIDs, err := pendingAutomationShadowAppIDs(ctx, tx, after)
	if err != nil {
		return err
	}
	var failed int
	var firstError error
	for _, id := range appIDs {
		if _, err := tx.ExecContext(ctx, "SAVEPOINT automation_app_projection"); err != nil {
			return err
		}
		if err := refreshAutomationShadowApp(ctx, tx, id); err != nil {
			if _, rollbackErr := tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT automation_app_projection"); rollbackErr != nil {
				return errors.Join(err, rollbackErr)
			}
			if !errors.Is(err, ErrNotFound) && !isAutomationShadowAppLocked(err) {
				failed++
				if firstError == nil {
					firstError = err
				}
			}
		}
		if _, err := tx.ExecContext(ctx, "RELEASE SAVEPOINT automation_app_projection"); err != nil {
			return err
		}
	}
	next := ""
	if len(appIDs) == automationShadowAppPageSize {
		next = appIDs[len(appIDs)-1]
	}
	if next != after {
		if _, err := tx.ExecContext(ctx, `
UPDATE fugue_automation_shadow.app_observation_scan_v1
SET after_app_id = $1 WHERE singleton`, next); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if failed > 0 {
		return fmt.Errorf("automation app projection failed for %d app(s), first error: %w", failed, firstError)
	}
	return nil
}

const activeAutomationShadowAppPolicy = `EXISTS (
	SELECT FROM public.fugue_automation_policies AS p
	WHERE p.scope_type = 'app' AND p.scope_id = a.id AND p.tenant_id = a.tenant_id
	  AND p.project_id = a.project_id AND p.owner_type = 'user' AND NOT p.managed AND p.mode = 'shadow'
)`

func pendingAutomationShadowAppIDs(ctx context.Context, tx *sql.Tx, after string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `
SELECT a.id FROM public.fugue_apps AS a
WHERE a.id > $1 AND `+activeAutomationShadowAppPolicy+` AND NOT EXISTS (
	SELECT FROM fugue_automation_shadow.app_observations_v1 AS o WHERE o.app_id = a.id
)
ORDER BY a.id LIMIT $2`, after, automationShadowAppPageSize)
	if err != nil {
		return nil, fmt.Errorf("list applications missing automation projections: %w", err)
	}
	defer rows.Close()
	var appIDs []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		appIDs = append(appIDs, id)
	}
	return appIDs, rows.Err()
}

func isAutomationShadowAppLocked(err error) bool {
	var pgError interface{ SQLState() string }
	return errors.As(err, &pgError) && pgError.SQLState() == "55P03"
}

// The app row lock orders publication with the invalidation trigger, including
// writes by older binaries. If a writer already holds the row, retry next cycle.
func refreshAutomationShadowApp(ctx context.Context, tx *sql.Tx, id string) error {
	var app model.App
	var specRaw, statusRaw []byte
	err := tx.QueryRowContext(ctx, `
SELECT a.id, a.tenant_id, a.project_id, a.name, a.spec_json, a.status_json, a.updated_at
FROM public.fugue_apps AS a
WHERE a.id = $1 AND `+activeAutomationShadowAppPolicy+`
FOR SHARE OF a NOWAIT`, id).Scan(&app.ID, &app.TenantID, &app.ProjectID, &app.Name, &specRaw, &statusRaw, &app.UpdatedAt)
	if err != nil {
		return mapDBErr(err)
	}
	spec, err := decodeJSONValue[model.AppSpec](specRaw)
	if err != nil {
		return fmt.Errorf("decode app spec for automation projection: %w", err)
	}
	status, err := decodeJSONValue[model.AppStatus](statusRaw)
	if err != nil {
		return fmt.Errorf("decode app status for automation projection: %w", err)
	}
	app.Spec = spec
	app.Status = status
	normalizeAppStatusForRead(&app)
	if isDeletedApp(app) {
		return ErrNotFound
	}
	view, err := automation.ObserveApp(app)
	if err != nil {
		return err
	}
	var observedAt any
	if view.Eligible {
		if view.ReadinessObservedAt.IsZero() {
			return fmt.Errorf("automation app summary has no observation time")
		}
		observedAt = view.ReadinessObservedAt
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO fugue_automation_shadow.app_observations_v1
	(app_id, tenant_id, project_id, eligible, revision, readiness, observed_at)
VALUES ($1,$2,$3,$4,$5,$6,$7)
ON CONFLICT (app_id) DO UPDATE SET tenant_id = EXCLUDED.tenant_id,
	project_id = EXCLUDED.project_id, eligible = EXCLUDED.eligible,
	revision = EXCLUDED.revision, readiness = EXCLUDED.readiness, observed_at = EXCLUDED.observed_at`,
		id, view.TenantID, view.ProjectID, view.Eligible, view.Revision, view.Readiness, observedAt); err != nil {
		return fmt.Errorf("publish automation app summary: %w", err)
	}
	return nil
}
