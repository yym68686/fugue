package store

import (
	"context"

	"fugue/internal/model"
	"fugue/internal/store/internal/appdomainpg"
)

func (s *Store) pgGetVerifiedAppByCustomDomainHostname(ctx context.Context, hostname string) (model.App, error) {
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
	return app, nil
}

func scanAppDomain(scanner sqlScanner) (model.AppDomain, error) {
	return appdomainpg.Scan(scanner)
}
