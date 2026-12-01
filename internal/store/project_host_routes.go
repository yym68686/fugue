package store

import (
	"context"
	"database/sql"

	"fugue/internal/model"
	"fugue/internal/store/contract"
	"fugue/internal/store/internal/projectroutepg"
)

type ProjectHostRouteInputs = contract.ProjectHostRouteInputs

// EditProjectHostRoutes serializes with whole-table writes. The callback must
// only compute over the supplied inputs, and can return nil for plan/no-op.
// Domain identity and application ownership cannot change within the write.
func (s *Store) EditProjectHostRoutes(ctx context.Context, projectID, hostname string, write bool, edit func(ProjectHostRouteInputs) (*model.ProjectRouteTable, error)) error {
	if projectID == "" || hostname == "" || edit == nil {
		return ErrInvalidInput
	}
	return s.projectRoutes().EditHost(ctx, projectID, hostname, write, pgReadProjectHostInputs, edit)
}

// Publisher reads must reuse their caller's transaction until the pointer write.
func pgProjectHostInputs(ctx context.Context, tx *sql.Tx, projectID, hostname string, lock bool) (ProjectHostRouteInputs, error) {
	mode := projectroutepg.NoLock
	if lock {
		mode = projectroutepg.LockForUpdate
	}
	return pgReadProjectHostInputs(ctx, tx, projectID, hostname, mode)
}

func pgReadProjectHostInputs(ctx context.Context, tx *sql.Tx, projectID, hostname string, lock projectroutepg.Lock) (in ProjectHostRouteInputs, err error) {
	update, share := "", ""
	switch lock {
	case projectroutepg.LockForUpdate:
		update, share = " FOR UPDATE", " FOR SHARE"
	case projectroutepg.LockForShare:
		update, share = " FOR SHARE", " FOR SHARE"
	}
	in.Project, err = scanProject(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, name, slug, description, default_runtime_id, created_at, updated_at
FROM fugue_projects WHERE id = $1`+update, projectID))
	if err != nil {
		return in, mapDBErr(err)
	}
	in.Apps, err = readRouteBusinessRows(ctx, tx, `SELECT `+routeBusinessAppSelectColumns+`
FROM fugue_apps WHERE project_id = $1 AND `+appVisiblePhasePredicate+` ORDER BY id`+share, scanApp, projectID)
	if err != nil {
		return in, err
	}
	in.Domain, err = scanAppDomain(tx.QueryRowContext(ctx, `
SELECT hostname, tenant_id, app_id, status, dns_mode, dns_zone_id, dns_record_id, dns_record_source, dns_status, dns_record_kind, tls_status, verification_txt_name, verification_txt_value, route_target, last_message, dns_last_message, tls_last_message, last_checked_at, dns_last_checked_at, verified_at, tls_last_checked_at, tls_ready_at, created_at, updated_at
FROM fugue_app_domains WHERE lower(hostname) = $1`+share, hostname))
	if err != nil {
		return in, mapDBErr(err)
	}
	if in.Domain.DNSMode == model.AppDomainDNSModeManaged && in.Domain.DNSZoneID != "" && in.Domain.DNSRecordID != "" {
		in.Zone, err = scanHostedZone(tx.QueryRowContext(ctx, hostedZoneSelect()+` WHERE id = $1`+share, in.Domain.DNSZoneID))
		if err != nil && err != sql.ErrNoRows {
			return in, mapDBErr(err)
		}
		in.DNS, err = scanDNSRecord(tx.QueryRowContext(ctx, dnsRecordSelect()+` WHERE zone_id = $1 AND id = $2`+share, in.Domain.DNSZoneID, in.Domain.DNSRecordID))
		if err != nil && err != sql.ErrNoRows {
			return in, mapDBErr(err)
		}
	}
	in.Table, err = projectroutepg.ReadTx(ctx, tx, projectID, lock)
	if err != nil && err != sql.ErrNoRows {
		return in, mapDBErr(err)
	}
	return in, nil
}
