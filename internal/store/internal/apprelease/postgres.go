package apprelease

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"fugue/internal/model"
)

const appReleaseSelectColumns = `id, tenant_id, app_id, role, source_ref, resolved_image_ref, upstream_url, runtime_id, deployment_name, service_name, status, status_reason, rollback_target_release_id, release_message, spec_snapshot_json, ready_at, promoted_at, retired_at, retention_until, created_at, updated_at, revision_workload_json`
const appTrafficPolicySelectColumns = `id, tenant_id, app_id, mode, stable_release_id, candidate_release_id, stable_weight, candidate_weight, sticky_header, sticky_cookie, updated_by_type, updated_by_id, created_at, updated_at`

type SpecProjection uint8

const (
	FullSpec SpecProjection = iota
	NoSpec
	DrainSpec
)

type sqlScanner interface{ Scan(...any) error }

type Repository struct {
	db           *sql.DB
	beginWrite   func(context.Context, string) (*sql.Tx, error)
	mapDBErr     func(error) error
	invalidInput error
}

func NewRepository(db *sql.DB, beginWrite func(context.Context, string) (*sql.Tx, error), mapDBErr func(error) error, invalidInput error) Repository {
	return Repository{db: db, beginWrite: beginWrite, mapDBErr: mapDBErr, invalidInput: invalidInput}
}

func (s Repository) Create(release model.AppRelease) (model.AppRelease, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tx, err := s.beginWrite(ctx, release.AppID)
	if err != nil {
		return model.AppRelease{}, err
	}
	defer tx.Rollback()
	out, err := s.CreateTx(ctx, tx, release)
	if err != nil {
		return out, err
	}
	return out, tx.Commit()
}

// CreateTx writes the release without committing the caller's transaction.
func (s Repository) CreateTx(ctx context.Context, tx *sql.Tx, release model.AppRelease) (model.AppRelease, error) {
	specJSON, err := marshalNullableAppSpec(release.SpecSnapshot)
	if err != nil {
		return model.AppRelease{}, err
	}
	out, err := scanAppRelease(tx.QueryRowContext(ctx, `
INSERT INTO fugue_app_releases (
	id, tenant_id, app_id, role, source_ref, resolved_image_ref, upstream_url, runtime_id,
	deployment_name, service_name, status, status_reason, spec_snapshot_json,
	rollback_target_release_id, release_message, ready_at, promoted_at, retired_at, retention_until,
	created_at, updated_at
) VALUES (
	$1, $2, $3, $4, $5, $6, $7, $8,
	$9, $10, $11, $12, $13,
	$14, $15, $16, $17, $18, $19,
	$20, $21
)
RETURNING `+appReleaseSelectColumns,
		release.ID, release.TenantID, release.AppID, release.Role, release.SourceRef, release.ResolvedImageRef, release.UpstreamURL, release.RuntimeID,
		release.DeploymentName, release.ServiceName, release.Status, release.StatusReason, specJSON,
		release.RollbackTargetID, release.ReleaseMessage, release.ReadyAt, release.PromotedAt, release.RetiredAt, release.RetentionUntil,
		release.CreatedAt, release.UpdatedAt))
	return out, s.mapDBErr(err)
}

func (s Repository) Update(release model.AppRelease) (model.AppRelease, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tx, err := s.beginWrite(ctx, release.AppID)
	if err != nil {
		return model.AppRelease{}, err
	}
	defer tx.Rollback()
	out, err := s.UpdateTx(ctx, tx, release)
	if err != nil {
		return out, err
	}
	return out, tx.Commit()
}

// UpdateTx preserves the workload guard without owning the caller's commit.
func (s Repository) UpdateTx(ctx context.Context, tx *sql.Tx, release model.AppRelease) (model.AppRelease, error) {
	bindingJSON, err := marshalReleaseWorkload(release.RevisionWorkload)
	if err != nil {
		return model.AppRelease{}, err
	}

	specJSON, err := marshalNullableAppSpec(release.SpecSnapshot)
	if err != nil {
		return model.AppRelease{}, err
	}
	out, err := scanAppRelease(tx.QueryRowContext(ctx, `
UPDATE fugue_app_releases
SET tenant_id = $2,
	app_id = $3,
	role = $4,
	source_ref = $5,
	resolved_image_ref = $6,
	upstream_url = $7,
	runtime_id = $8,
	deployment_name = $9,
	service_name = $10,
	status = $11,
	status_reason = $12,
	rollback_target_release_id = $13,
	release_message = $14,
	spec_snapshot_json = $15,
	ready_at = $16,
	promoted_at = $17,
	retired_at = $18,
	retention_until = $19,
	updated_at = $20
WHERE id = $1 AND ($21::jsonb IS NULL OR revision_workload_json = $21::jsonb)
RETURNING `+appReleaseSelectColumns,
		release.ID, release.TenantID, release.AppID, release.Role, release.SourceRef, release.ResolvedImageRef, release.UpstreamURL, release.RuntimeID,
		release.DeploymentName, release.ServiceName, release.Status, release.StatusReason, release.RollbackTargetID, release.ReleaseMessage, specJSON,
		release.ReadyAt, release.PromotedAt, release.RetiredAt, release.RetentionUntil, release.UpdatedAt, bindingJSON))
	return out, s.mapDBErr(err)
}

func (s Repository) Get(tenantID string, platformAdmin bool, releaseID string) (model.AppRelease, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	args := []any{strings.TrimSpace(releaseID)}
	query := `SELECT ` + appReleaseSelectColumns + ` FROM fugue_app_releases WHERE id = $1`
	if !platformAdmin {
		args = append(args, strings.TrimSpace(tenantID))
		query += fmt.Sprintf(" AND tenant_id = $%d", len(args))
	}
	out, err := scanAppRelease(s.db.QueryRowContext(ctx, query, args...))
	return out, s.mapDBErr(err)
}

func (s Repository) List(ctx context.Context, filter model.AppReleaseFilter, projection SpecProjection, releaseIDs []string) ([]model.AppRelease, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	return s.list(ctx, s.db, filter, projection, releaseIDs)
}

func (s Repository) list(ctx context.Context, reader interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, filter model.AppReleaseFilter, projection SpecProjection, releaseIDs []string) ([]model.AppRelease, error) {
	clauses := []string{}
	args := []any{}
	if len(releaseIDs) > 0 {
		placeholders := make([]string, 0, len(releaseIDs))
		for _, id := range releaseIDs {
			args = append(args, id)
			placeholders = append(placeholders, fmt.Sprintf("$%d", len(args)))
		}
		clauses = append(clauses, "id IN ("+strings.Join(placeholders, ",")+")")
	}
	if !filter.PlatformAdmin {
		args = append(args, strings.TrimSpace(filter.TenantID))
		clauses = append(clauses, fmt.Sprintf("tenant_id = $%d", len(args)))
	} else if filter.TenantID != "" {
		args = append(args, filter.TenantID)
		clauses = append(clauses, fmt.Sprintf("tenant_id = $%d", len(args)))
	}
	if filter.AppID != "" {
		args = append(args, filter.AppID)
		clauses = append(clauses, fmt.Sprintf("app_id = $%d", len(args)))
	}
	if filter.Role != "" {
		args = append(args, filter.Role)
		clauses = append(clauses, fmt.Sprintf("role = $%d", len(args)))
	}
	if !filter.IncludeRetired {
		args = append(args, model.AppReleaseRoleRetired)
		clauses = append(clauses, fmt.Sprintf("role <> $%d", len(args)))
	}
	if filter.ActiveOnly {
		activeRoles := []string{model.AppReleaseRoleStable, model.AppReleaseRoleCandidate, model.AppReleaseRolePrevious}
		rolePlaceholders := make([]string, 0, len(activeRoles))
		for _, role := range activeRoles {
			args = append(args, role)
			rolePlaceholders = append(rolePlaceholders, fmt.Sprintf("$%d", len(args)))
		}
		clauses = append(clauses, "role IN ("+strings.Join(rolePlaceholders, ", ")+")")
		activeStatuses := []string{model.AppReleaseStatusReady, model.AppReleaseStatusServing, model.AppReleaseStatusDraining}
		statusPlaceholders := make([]string, 0, len(activeStatuses))
		for _, status := range activeStatuses {
			args = append(args, status)
			statusPlaceholders = append(statusPlaceholders, fmt.Sprintf("$%d", len(args)))
		}
		clauses = append(clauses, "status IN ("+strings.Join(statusPlaceholders, ", ")+")")
	}

	columns := appReleaseSelectColumns
	switch projection {
	case FullSpec:
	case NoSpec:
		columns = strings.Replace(columns, "spec_snapshot_json", "NULL AS spec_snapshot_json", 1)
	case DrainSpec:
		// Same exact role/status predicate as retirement.AwaitingDrain. All rows,
		// ordering, ownership filters and revision bindings remain unchanged.
		expression := fmt.Sprintf(`CASE WHEN (role = '%s' AND status = '%s') OR (role = '%s' AND status = '%s') THEN spec_snapshot_json ELSE NULL END AS spec_snapshot_json`,
			model.AppReleaseRolePrevious, model.AppReleaseStatusDraining,
			model.AppReleaseRoleCandidate, model.AppReleaseStatusFailed)
		columns = strings.Replace(columns, "spec_snapshot_json", expression, 1)
	default:
		return nil, s.invalidInput
	}
	query := `SELECT ` + columns + ` FROM fugue_app_releases`
	if len(clauses) > 0 {
		query += " WHERE " + strings.Join(clauses, " AND ")
	}
	query += " ORDER BY app_id ASC, role ASC, created_at DESC"

	rows, err := reader.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, s.mapDBErr(err)
	}
	defer rows.Close()
	return s.scanAppReleaseRows(rows)
}

func (s Repository) GetTrafficPolicy(tenantID string, platformAdmin bool, appID string) (model.AppTrafficPolicy, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	args := []any{strings.TrimSpace(appID)}
	query := `SELECT ` + appTrafficPolicySelectColumns + ` FROM fugue_app_traffic_policies WHERE app_id = $1`
	if !platformAdmin {
		args = append(args, strings.TrimSpace(tenantID))
		query += fmt.Sprintf(" AND tenant_id = $%d", len(args))
	}
	out, err := scanAppTrafficPolicy(s.db.QueryRowContext(ctx, query, args...))
	return out, s.mapDBErr(err)
}

func (s Repository) ListTrafficPolicies(ctx context.Context, tenantID string, platformAdmin bool) ([]model.AppTrafficPolicy, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	args := []any{}
	query := `SELECT ` + appTrafficPolicySelectColumns + ` FROM fugue_app_traffic_policies`
	if !platformAdmin {
		args = append(args, strings.TrimSpace(tenantID))
		query += " WHERE tenant_id = $1"
	} else if strings.TrimSpace(tenantID) != "" {
		args = append(args, strings.TrimSpace(tenantID))
		query += " WHERE tenant_id = $1"
	}
	query += " ORDER BY app_id ASC, updated_at DESC"

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, s.mapDBErr(err)
	}
	defer rows.Close()
	return s.scanAppTrafficPolicyRows(rows)
}

// SyncTrafficPolicyTx applies a completed deploy or recovery event in its
// existing transaction. Those events deliberately update the causal metadata.
func (s Repository) SyncTrafficPolicyTx(ctx context.Context, tx *sql.Tx, policy model.AppTrafficPolicy, eventAt time.Time) (model.AppTrafficPolicy, error) {
	policy, err := s.NormalizeTraffic(policy)
	if err != nil {
		return model.AppTrafficPolicy{}, err
	}
	// The deploy transaction's timestamp establishes causal order.
	if !eventAt.IsZero() {
		policy.UpdatedAt = eventAt
	}
	out, err := s.upsertTrafficPolicyTx(ctx, tx, policy, false)
	if err != nil {
		return model.AppTrafficPolicy{}, fmt.Errorf("upsert app traffic policy during stable release sync: %w", err)
	}
	return out, nil
}

func (s Repository) upsertTrafficPolicyTx(ctx context.Context, tx *sql.Tx, policy model.AppTrafficPolicy, preserveUnchangedIntent bool) (model.AppTrafficPolicy, error) {
	// Compare under the ON CONFLICT row lock, rather than a read-before-write
	// check that could overwrite a concurrent operator's routing change.
	const sameIntent = `ROW(fugue_app_traffic_policies.tenant_id, fugue_app_traffic_policies.app_id,
		fugue_app_traffic_policies.mode, fugue_app_traffic_policies.stable_release_id,
		fugue_app_traffic_policies.candidate_release_id, fugue_app_traffic_policies.stable_weight,
		fugue_app_traffic_policies.candidate_weight, fugue_app_traffic_policies.sticky_header,
		fugue_app_traffic_policies.sticky_cookie) IS NOT DISTINCT FROM
		ROW(EXCLUDED.tenant_id, EXCLUDED.app_id, EXCLUDED.mode, EXCLUDED.stable_release_id,
		EXCLUDED.candidate_release_id, EXCLUDED.stable_weight, EXCLUDED.candidate_weight,
		EXCLUDED.sticky_header, EXCLUDED.sticky_cookie)`
	const eventMetadata = `
	updated_by_type = EXCLUDED.updated_by_type,
	updated_by_id = EXCLUDED.updated_by_id,
	updated_at = EXCLUDED.updated_at`
	const operatorMetadata = `
	updated_by_type = CASE WHEN ` + sameIntent + ` THEN fugue_app_traffic_policies.updated_by_type ELSE EXCLUDED.updated_by_type END,
	updated_by_id = CASE WHEN ` + sameIntent + ` THEN fugue_app_traffic_policies.updated_by_id ELSE EXCLUDED.updated_by_id END,
	updated_at = CASE WHEN ` + sameIntent + ` THEN fugue_app_traffic_policies.updated_at ELSE EXCLUDED.updated_at END`
	metadata := eventMetadata
	if preserveUnchangedIntent {
		metadata = operatorMetadata
	}
	out, err := scanAppTrafficPolicy(tx.QueryRowContext(ctx, `
INSERT INTO fugue_app_traffic_policies (
	id, tenant_id, app_id, mode, stable_release_id, candidate_release_id,
	stable_weight, candidate_weight, sticky_header, sticky_cookie,
	updated_by_type, updated_by_id, created_at, updated_at
) VALUES (
	$1, $2, $3, $4, $5, $6,
	$7, $8, $9, $10,
	$11, $12, $13, $14
)
ON CONFLICT (app_id) DO UPDATE SET
	tenant_id = EXCLUDED.tenant_id,
	mode = EXCLUDED.mode,
	stable_release_id = EXCLUDED.stable_release_id,
	candidate_release_id = EXCLUDED.candidate_release_id,
	stable_weight = EXCLUDED.stable_weight,
	candidate_weight = EXCLUDED.candidate_weight,
	sticky_header = EXCLUDED.sticky_header,
	sticky_cookie = EXCLUDED.sticky_cookie,`+metadata+`
RETURNING `+appTrafficPolicySelectColumns,
		policy.ID, policy.TenantID, policy.AppID, policy.Mode, policy.StableReleaseID, policy.CandidateReleaseID,
		policy.StableWeight, policy.CandidateWeight, policy.StickyHeader, policy.StickyCookie,
		policy.UpdatedByType, policy.UpdatedByID, policy.CreatedAt, policy.UpdatedAt))
	return out, s.mapDBErr(err)
}

func (s Repository) scanAppReleaseRows(rows *sql.Rows) ([]model.AppRelease, error) {
	out := []model.AppRelease{}
	for rows.Next() {
		release, err := scanAppRelease(rows)
		if err != nil {
			return nil, s.mapDBErr(err)
		}
		out = append(out, release)
	}
	if err := rows.Err(); err != nil {
		return nil, s.mapDBErr(err)
	}
	return out, nil
}

// ReleaseForUpdate joins the caller's transaction and leaves lock order to it.
func ReleaseForUpdate(ctx context.Context, tx *sql.Tx, releaseID string) (model.AppRelease, error) {
	return scanAppRelease(tx.QueryRowContext(ctx, `SELECT `+appReleaseSelectColumns+` FROM fugue_app_releases WHERE id=$1 FOR UPDATE`, releaseID))
}

// TrafficPolicyForUpdate joins the caller's transaction without taking any other lock.
func TrafficPolicyForUpdate(ctx context.Context, tx *sql.Tx, appID string) (model.AppTrafficPolicy, error) {
	return scanAppTrafficPolicy(tx.QueryRowContext(ctx, `SELECT `+appTrafficPolicySelectColumns+` FROM fugue_app_traffic_policies WHERE app_id=$1 FOR UPDATE`, appID))
}

func ReleasesForRecovery(ctx context.Context, tx *sql.Tx, appID string) ([]model.AppRelease, error) {
	rows, err := tx.QueryContext(ctx, `SELECT `+appReleaseSelectColumns+` FROM fugue_app_releases WHERE app_id=$1 FOR UPDATE`, appID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []model.AppRelease
	for rows.Next() {
		release, err := scanAppRelease(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, release)
	}
	return out, rows.Err()
}

func (s Repository) findReusableStable(ctx context.Context, tx *sql.Tx, desired model.AppRelease) (model.AppRelease, bool, error) {
	rows, err := tx.QueryContext(ctx, `
SELECT `+appReleaseSelectColumns+`
FROM fugue_app_releases
WHERE tenant_id = $1 AND app_id = $2
FOR UPDATE
`, desired.TenantID, desired.AppID)
	if err != nil {
		return model.AppRelease{}, false, s.mapDBErr(err)
	}
	defer rows.Close()
	for rows.Next() {
		release, err := scanAppRelease(rows)
		if err != nil {
			return model.AppRelease{}, false, err
		}
		if MatchesCurrentStable(release, desired) {
			return release, true, nil
		}
	}
	return model.AppRelease{}, false, rows.Err()
}

func scanAppRelease(scanner sqlScanner) (model.AppRelease, error) {
	var release model.AppRelease
	var specJSON []byte
	var workloadJSON []byte
	var readyAt sql.NullTime
	var promotedAt sql.NullTime
	var retiredAt sql.NullTime
	var retentionUntil sql.NullTime
	if err := scanner.Scan(
		&release.ID,
		&release.TenantID,
		&release.AppID,
		&release.Role,
		&release.SourceRef,
		&release.ResolvedImageRef,
		&release.UpstreamURL,
		&release.RuntimeID,
		&release.DeploymentName,
		&release.ServiceName,
		&release.Status,
		&release.StatusReason,
		&release.RollbackTargetID,
		&release.ReleaseMessage,
		&specJSON,
		&readyAt,
		&promotedAt,
		&retiredAt,
		&retentionUntil,
		&release.CreatedAt,
		&release.UpdatedAt,
		&workloadJSON,
	); err != nil {
		return model.AppRelease{}, err
	}
	if len(specJSON) > 0 && string(specJSON) != "null" {
		var spec model.AppSpec
		if err := json.Unmarshal(specJSON, &spec); err != nil {
			return model.AppRelease{}, err
		}
		release.SpecSnapshot = &spec
	}
	if len(workloadJSON) > 0 && string(workloadJSON) != "null" {
		if err := json.Unmarshal(workloadJSON, &release.RevisionWorkload); err != nil {
			return model.AppRelease{}, err
		}
	}
	if readyAt.Valid {
		release.ReadyAt = &readyAt.Time
	}
	if promotedAt.Valid {
		release.PromotedAt = &promotedAt.Time
	}
	if retiredAt.Valid {
		release.RetiredAt = &retiredAt.Time
	}
	if retentionUntil.Valid {
		release.RetentionUntil = &retentionUntil.Time
	}
	return release, nil
}

func (s Repository) scanAppTrafficPolicyRows(rows *sql.Rows) ([]model.AppTrafficPolicy, error) {
	out := []model.AppTrafficPolicy{}
	for rows.Next() {
		policy, err := scanAppTrafficPolicy(rows)
		if err != nil {
			return nil, s.mapDBErr(err)
		}
		out = append(out, policy)
	}
	if err := rows.Err(); err != nil {
		return nil, s.mapDBErr(err)
	}
	return out, nil
}

func scanAppTrafficPolicy(scanner sqlScanner) (model.AppTrafficPolicy, error) {
	var policy model.AppTrafficPolicy
	if err := scanner.Scan(
		&policy.ID,
		&policy.TenantID,
		&policy.AppID,
		&policy.Mode,
		&policy.StableReleaseID,
		&policy.CandidateReleaseID,
		&policy.StableWeight,
		&policy.CandidateWeight,
		&policy.StickyHeader,
		&policy.StickyCookie,
		&policy.UpdatedByType,
		&policy.UpdatedByID,
		&policy.CreatedAt,
		&policy.UpdatedAt,
	); err != nil {
		return model.AppTrafficPolicy{}, err
	}
	return policy, nil
}

func marshalNullableAppSpec(spec *model.AppSpec) (any, error) {
	if spec == nil {
		return nil, nil
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		return nil, err
	}
	return raw, nil
}

// TransferProjectTx keeps current traffic selection consistent with the
// application rows. Audit events and previous operation records stay put.
func TransferProjectTx(ctx context.Context, tx *sql.Tx, projectID, source, target string) error {
	const filter = ` WHERE app_id IN (SELECT id FROM fugue_apps WHERE project_id=$1) AND tenant_id=$2`
	if _, err := tx.ExecContext(ctx, `UPDATE fugue_app_releases SET tenant_id=$3`+filter, projectID, source, target); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `UPDATE fugue_app_traffic_policies SET tenant_id=$3`+filter, projectID, source, target)
	return err
}
