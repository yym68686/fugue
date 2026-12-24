package store

import (
	"context"
	"regexp"
	"time"

	"fugue/internal/model"
)

var googleSiteVerification = regexp.MustCompile(`^google-site-verification=[A-Za-z0-9_-]{16,128}$`)

type SiteVerification struct {
	ID, Hostname, AppID, TenantID, ProjectID, Value string
	WithdrawnAt, AbsentSince                        *time.Time
}

func (v SiteVerification) Matches(app model.App) bool {
	return app.Route != nil && v.Hostname == app.Route.Hostname && v.AppID == app.ID &&
		v.TenantID == app.TenantID && v.ProjectID == app.ProjectID && googleSiteVerification.MatchString(v.Value)
}

const siteColumns = "id,hostname,app_id,tenant_id,project_id,value,withdrawn_at,absent_since"

func scanSiteVerification(row sqlScanner) (v SiteVerification, err error) {
	err = row.Scan(&v.ID, &v.Hostname, &v.AppID, &v.TenantID, &v.ProjectID, &v.Value, &v.WithdrawnAt, &v.AbsentSince)
	return
}

// An explicitly declared project hostname, a domain binding or a second path
// owner is outside the implicit assignment. Google verification covers descendants.
const siteSharedSQL = `SELECT EXISTS (
 SELECT 1 FROM fugue_apps WHERE id<>$2 AND (lower(route_json->>'hostname')=$1 OR lower(route_json->>'hostname') LIKE '%.'||$1)
 UNION ALL SELECT 1 FROM fugue_app_domains WHERE lower(hostname)=$1 OR lower(hostname) LIKE '%.'||$1
 UNION ALL SELECT 1 FROM fugue_project_route_tables, fugue_site_project_hosts(domains_json,entrypoints_json)
 WHERE hostname=$1 OR hostname LIKE '%.'||$1
)`

func (s *Store) SiteVerifications(ctx context.Context, app model.App) ([]SiteVerification, bool, error) {
	if app.Route == nil {
		return nil, false, nil
	}
	host := app.Route.Hostname
	var shared bool
	if err := s.db.QueryRowContext(ctx, siteSharedSQL, host, app.ID).Scan(&shared); err != nil {
		return nil, false, err
	}
	rows, err := readRouteBusinessRows(ctx, s.db, `SELECT `+siteColumns+` FROM fugue_site_verifications
 WHERE hostname=$1 AND app_id=$2 AND tenant_id=$3 AND project_id=$4 ORDER BY id`, scanSiteVerification, host, app.ID, app.TenantID, app.ProjectID)
	return rows, shared, err
}

func (s *Store) ChangeSiteVerification(ctx context.Context, expected model.App, value, removeID string) error {
	if expected.Route == nil || (removeID == "" && !googleSiteVerification.MatchString(value)) || (removeID != "" && value != "") {
		return ErrInvalidInput
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	app, err := s.pgGetAppTx(ctx, tx, expected.ID, true)
	if err != nil {
		return mapDBErr(err)
	}
	host := expected.Route.Hostname
	if app.TenantID != expected.TenantID || app.ProjectID != expected.ProjectID || app.Route == nil || app.Route.Hostname != host || model.NormalizeAppRoutePathPrefix(app.Route.PathPrefix) != "/" || isDeletedApp(app) {
		return ErrConflict
	}
	if removeID != "" {
		result, err := tx.ExecContext(ctx, `UPDATE fugue_site_verifications SET withdrawn_at=coalesce(withdrawn_at,now()),check_after=coalesce(check_after,now())
 WHERE id=$1 AND hostname=$2 AND app_id=$3 AND tenant_id=$4 AND project_id=$5`, removeID, host, app.ID, app.TenantID, app.ProjectID)
		if err != nil {
			return err
		}
		if n, err := result.RowsAffected(); err != nil || n != 1 {
			return ErrNotFound
		}
		return tx.Commit()
	}
	if held, err := appMutationHeldTx(ctx, tx, app.ID); err != nil {
		return err
	} else if held || app.Status.Phase == "deleting" || app.Status.Phase == "disabled" {
		return ErrConflict
	}
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('site:' || $1,0))`, host); err != nil {
		return err
	}
	var shared bool
	if err = tx.QueryRowContext(ctx, siteSharedSQL, host, app.ID).Scan(&shared); err != nil {
		return err
	}
	if shared {
		return ErrConflict
	}
	existing, err := readRouteBusinessRows(ctx, tx, "SELECT "+siteColumns+" FROM fugue_site_verifications WHERE hostname=$1", scanSiteVerification, host)
	if err != nil {
		return err
	}
	for _, v := range existing {
		if !v.Matches(app) {
			return ErrConflict
		}
		if v.Value == value {
			if v.WithdrawnAt != nil {
				return ErrConflict
			}
			return tx.Commit()
		}
	}
	if len(existing) >= 5 {
		return ErrConflict
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO fugue_site_verifications(id,hostname,app_id,tenant_id,project_id,value) VALUES ($1,$2,$3,$4,$5,$6)`, model.NewID("site"), host, app.ID, app.TenantID, app.ProjectID, value)
	if err != nil {
		return mapDBErr(err)
	}
	return tx.Commit()
}

// Advance a bounded, durable queue even when a nameserver is unreachable.
// A stopped API replica loses only its short observation lease.
func (s *Store) NextSiteWithdrawal(ctx context.Context) (SiteVerification, error) {
	v, err := scanSiteVerification(s.db.QueryRowContext(ctx, `UPDATE fugue_site_verifications
 SET check_after=now()+interval '2 minutes' WHERE id=(
 SELECT id FROM fugue_site_verifications WHERE withdrawn_at IS NOT NULL AND check_after<=now()
 ORDER BY check_after,id LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING `+siteColumns))
	return v, mapDBErr(err)
}

// Allow the maximum platform TXT TTL, including an existing mail RRset.
// Recheck every authority before releasing the name. IDs are never reused.
func (s *Store) ObserveSiteWithdrawal(ctx context.Context, v SiteVerification, absent bool) error {
	if v.WithdrawnAt == nil {
		return ErrInvalidInput
	}
	if !absent {
		_, err := s.db.ExecContext(ctx, `UPDATE fugue_site_verifications SET absent_since=NULL WHERE id=$1 AND withdrawn_at=$2`, v.ID, *v.WithdrawnAt)
		return err
	}
	if v.AbsentSince == nil {
		_, err := s.db.ExecContext(ctx, `UPDATE fugue_site_verifications SET absent_since=now(),check_after=now()+interval '24 hours'
 WHERE id=$1 AND withdrawn_at=$2 AND absent_since IS NULL`, v.ID, *v.WithdrawnAt)
		return err
	}
	_, err := s.db.ExecContext(ctx, `DELETE FROM fugue_site_verifications WHERE id=$1 AND withdrawn_at=$2 AND absent_since=$3 AND absent_since<=now()-interval '24 hours'`, v.ID, *v.WithdrawnAt, *v.AbsentSince)
	return err
}

// CheckSiteAssignment uses the same guard as the assignment transaction.
func (s *Store) CheckSiteAssignment(host string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err := s.db.ExecContext(ctx, "SELECT fugue_check_site_assignment($1)", host)
	return mapDBErr(err)
}
