package store

import (
	"context"
	"database/sql"
	"fugue/internal/model"
	"fugue/internal/store/internal/appdomainpg"
	"time"
)

func (s *Store) appDomains() appdomainpg.Repository {
	return appdomainpg.New(s.db, s.lockActiveAppForHostname, mapDBErr, refreshTLSIssuanceMembership)
}

func (s *Store) lockActiveAppForHostname(ctx context.Context, tx *sql.Tx, appID string) (string, error) {
	app, err := s.pgGetAppTx(ctx, tx, appID, true)
	if err != nil {
		return "", mapDBErr(err)
	}
	if isDeletedApp(app) {
		return "", ErrNotFound
	}
	return app.TenantID, nil
}

func (s *Store) ListAppDomains(appID string) ([]model.AppDomain, error) {
	return s.appDomains().ListAppDomains(appID)
}

func (s *Store) ListVerifiedAppDomains() ([]model.AppDomain, error) {
	return s.appDomains().ListVerifiedAppDomains()
}

func (s *Store) GetAppDomain(hostname string) (model.AppDomain, error) {
	return s.appDomains().GetAppDomain(hostname)
}

func (s *Store) PutAppDomain(domain model.AppDomain) (model.AppDomain, error) {
	return s.appDomains().PutAppDomain(domain)
}

func (s *Store) DeleteAppDomain(appID, hostname string) (model.AppDomain, error) {
	return s.appDomains().DeleteAppDomain(appID, hostname)
}

func (s *Store) pgDeleteAppDomainsByAppTx(ctx context.Context, tx *sql.Tx, appID string) error {
	return s.appDomains().DeleteByAppTx(ctx, tx, appID)
}

func normalizeAppDomainHostname(hostname string) string {
	return appdomainpg.NormalizeHostname(hostname)
}

func appRouteClaimsHostnameRoot(route *model.AppRoute) bool {
	return route != nil &&
		normalizeAppDomainHostname(route.Hostname) != "" &&
		model.NormalizeAppRoutePathPrefix(route.PathPrefix) == "/"
}

func (s *Store) pgGetVerifiedAppByCustomDomainHostname(hostname string) (model.App, error) {
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.App, error) {

		app, err := scanApp(s.db.QueryRowContext(ctx, `
SELECT a.id, a.tenant_id, a.project_id, a.name, a.description, a.source_json, a.route_json, a.spec_json, a.status_json, a.created_at, a.updated_at
FROM fugue_apps AS a
JOIN fugue_app_domains AS d ON d.app_id = a.id
WHERE lower(d.hostname) = lower($1)
  AND d.status = $2
LIMIT 1
`, hostname, model.AppDomainStatusVerified))
		if err != nil {
			return model.App{}, mapDBErr(err)
		}
		normalizeAppStatusForRead(&app)
		if err := s.pgHydrateAppBackingServices(ctx, &app); err != nil {
			return model.App{}, err
		}
		return app, nil
	})
}

func scanAppDomain(scanner sqlScanner) (model.AppDomain, error) {
	return appdomainpg.Scan(scanner)
}
