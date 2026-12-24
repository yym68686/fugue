package schemamigrate

// PackageReleasesSQL is additive. Existing applications need no backfill.
const PackageReleasesSQL = `CREATE TABLE IF NOT EXISTS fugue_package_releases (
		id BIGSERIAL PRIMARY KEY,
		project_id TEXT NOT NULL REFERENCES fugue_projects(id) ON DELETE CASCADE,
		tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
		version TEXT NOT NULL,
		record JSONB NOT NULL,
		UNIQUE(project_id, version)
	);
CREATE INDEX IF NOT EXISTS idx_fugue_package_releases_project ON fugue_package_releases (project_id, tenant_id, id DESC);`
