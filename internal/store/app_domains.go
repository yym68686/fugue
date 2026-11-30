package store

import (
	"context"
	"database/sql"

	"fugue/internal/model"
	"fugue/internal/store/internal/appdomainpg"
)

func (s *Store) appDomains() appdomainpg.Repository {
	return appdomainpg.New(s.db, s.lockActiveAppForHostname, mapDBErr)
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
