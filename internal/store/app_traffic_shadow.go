package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/internal/apprelease"
	"fugue/internal/store/internal/runtimepg"
)

type AppTrafficShadowWork struct {
	TenantID, AppID string
	Revision        int64
	EnqueuedAt      time.Time
	Attempts        int
	Proposal        json.RawMessage
}

func (s *Store) NextAppTrafficShadow(ctx context.Context) (AppTrafficShadowWork, error) {
	var w AppTrafficShadowWork
	var proposal []byte
	err := s.db.QueryRowContext(ctx, `SELECT tenant_id,app_id,revision,enqueued_at,attempts,proposal
FROM fugue_app_traffic_shadow WHERE outcome IN ('pending','computed') AND next_attempt_at<=now()
ORDER BY next_attempt_at,revision LIMIT 1`).Scan(&w.TenantID, &w.AppID, &w.Revision, &w.EnqueuedAt, &w.Attempts, &proposal)
	w.Proposal = proposal
	return w, mapDBErr(err)
}

func (s *Store) CaptureAppTrafficShadow(ctx context.Context, w AppTrafficShadowWork) (model.App, model.Runtime, model.AppTrafficPolicy, []model.AppRelease, error) {
	var app model.App
	var rt model.Runtime
	var policy model.AppTrafficPolicy
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return app, rt, policy, nil, err
	}
	defer tx.Rollback()
	var current int64
	if err = tx.QueryRowContext(ctx, `SELECT revision FROM fugue_app_traffic_shadow WHERE app_id=$1 AND tenant_id=$2`, w.AppID, w.TenantID).Scan(&current); err != nil {
		return app, rt, policy, nil, mapDBErr(err)
	}
	if current != w.Revision {
		return app, rt, policy, nil, ErrConflict
	}
	app, err = scanApp(tx.QueryRowContext(ctx, `SELECT `+routeBusinessAppSelectColumns+`
FROM fugue_apps WHERE id=$1 AND tenant_id=$2 AND `+appVisiblePhasePredicate, w.AppID, w.TenantID))
	if err != nil {
		return app, rt, policy, nil, mapDBErr(err)
	}
	normalizeAppStatusForRead(&app)
	rt, err = runtimepg.GetTx(ctx, tx, app.Spec.RuntimeID, false)
	// Missing runtime metadata is not permission to treat a workload as local.
	// Return the observation so the worker can explicitly mark it ineligible.
	if err != nil && !errors.Is(err, ErrNotFound) {
		return app, rt, policy, nil, err
	}
	policy, releases, err := apprelease.RouteTrafficInputs(ctx, tx, w.TenantID, w.AppID)
	if err != nil {
		return app, rt, policy, nil, mapDBErr(err)
	}
	return routeBusinessAppProjection(app), rt, policy, releases, tx.Commit()
}

// An in-flight observation cannot overwrite a newer desired revision, or an
// attempt recorded by a successor after this process lost its leader lock.
func (s *Store) RecordAppTrafficShadow(ctx context.Context, w AppTrafficShadowWork, outcome string, proposal json.RawMessage, next time.Time) (bool, error) {
	var payload any
	if len(proposal) != 0 {
		payload = string(proposal)
	}
	result, err := s.db.ExecContext(ctx, `UPDATE fugue_app_traffic_shadow
SET outcome=$4, proposal=$5, next_attempt_at=$6, attempts=attempts+1
WHERE app_id=$1 AND tenant_id=$2 AND revision=$3 AND attempts=$7`,
		w.AppID, w.TenantID, w.Revision, outcome, payload, next, w.Attempts)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n == 1, err
}
