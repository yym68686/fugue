package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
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

// A serving publisher can observe a new revision itself. It must not wait for
// the independent shadow comparator's retry schedule or trust its outcome as
// evidence of live readiness.
func (s *Store) RecentAppTrafficPublicationWork(ctx context.Context, since time.Time) ([]AppTrafficShadowWork, error) {
	return readRouteBusinessRows(ctx, s.db, `SELECT tenant_id,app_id,revision,enqueued_at
FROM fugue_app_traffic_shadow WHERE outcome IN ('pending','computed','baseline_changed') AND enqueued_at >= $1
ORDER BY enqueued_at DESC, revision DESC LIMIT 4`, func(row sqlScanner) (AppTrafficShadowWork, error) {
		var w AppTrafficShadowWork
		err := row.Scan(&w.TenantID, &w.AppID, &w.Revision, &w.EnqueuedAt)
		return w, err
	}, since)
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
	app, rt, policy, releases, err := readAppTrafficInputs(ctx, tx, w, false)
	if err != nil {
		return app, rt, policy, nil, err
	}
	return app, rt, policy, releases, tx.Commit()
}

// AppTrafficPublicationInputDigest binds the desired app, policy and release
// rows the observer used to calculate the candidate. A policy revision alone
// won't catch a spec change, release rebind or runtime reassignment.
func AppTrafficPublicationInputDigest(app model.App, rt model.Runtime, policy model.AppTrafficPolicy, releases []model.AppRelease) (string, error) {
	ordered := slices.Clone(releases)
	slices.SortFunc(ordered, func(a, b model.AppRelease) int { return strings.Compare(a.ID, b.ID) })
	return platformconfig.Digest(struct {
		App      model.App
		Runtime  [9]string
		Policy   model.AppTrafficPolicy
		Releases []model.AppRelease
	}{app, [9]string{rt.ID, rt.TenantID, rt.Type, rt.PoolMode, rt.ConnectionMode, rt.Status, rt.Endpoint, rt.NodeKeyID, rt.ClusterNodeName}, policy, ordered})
}

func readAppTrafficInputs(ctx context.Context, tx *sql.Tx, w AppTrafficShadowWork, lock bool) (model.App, model.Runtime, model.AppTrafficPolicy, []model.AppRelease, error) {
	var app model.App
	var rt model.Runtime
	var policy model.AppTrafficPolicy
	clause := ""
	if lock {
		clause = " FOR SHARE"
	}
	// Policy/release writers lock the app before updating their rows. The
	// trigger updates the work row last; don't take that lock first here.
	app, err := scanApp(tx.QueryRowContext(ctx, `SELECT `+routeBusinessAppSelectColumns+`
FROM fugue_apps WHERE id=$1 AND tenant_id=$2 AND `+appVisiblePhasePredicate+clause, w.AppID, w.TenantID))
	if err != nil {
		return app, rt, policy, nil, mapDBErr(err)
	}
	normalizeAppStatusForRead(&app)
	rt, err = runtimepg.GetTx(ctx, tx, app.Spec.RuntimeID, lock)
	if err != nil && (lock || !errors.Is(err, ErrNotFound)) {
		return app, rt, policy, nil, err
	}
	read := apprelease.RouteTrafficInputs
	if lock {
		read = apprelease.LockRouteTrafficInputs
	}
	policy, releases, err := read(ctx, tx, w.TenantID, w.AppID)
	if err != nil {
		return app, rt, policy, nil, mapDBErr(err)
	}
	var current int64
	if err = tx.QueryRowContext(ctx, `SELECT revision FROM fugue_app_traffic_shadow WHERE app_id=$1 AND tenant_id=$2`+clause, w.AppID, w.TenantID).Scan(&current); err != nil {
		return app, rt, policy, nil, mapDBErr(err)
	}
	if current != w.Revision {
		return app, rt, policy, nil, ErrConflict
	}
	return routeBusinessAppProjection(app), rt, policy, releases, nil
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
