package store

import (
	"context"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/internal/appdomainpg"
)

func (s *Store) pgGetVerifiedAppByCustomDomainHostname(hostname string) (model.App, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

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
}

func scanAppDomain(scanner sqlScanner) (model.AppDomain, error) {
	return appdomainpg.Scan(scanner)
}
