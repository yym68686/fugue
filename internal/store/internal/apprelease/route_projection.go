package apprelease

import (
	"context"
	"database/sql"
	"strings"

	"fugue/internal/model"
	"fugue/internal/store/internal/appstatuspg"
)

// RouteReleases reads only routing evidence from the caller's existing
// repeatable-read snapshot.
func RouteReleases(ctx context.Context, tx *sql.Tx) ([]model.AppRelease, error) {
	return readRows(ctx, tx, `SELECT `+routeBusinessReleaseSelectColumns+` FROM fugue_app_releases`, scanAppRelease)
}

func RouteTrafficPolicies(ctx context.Context, tx *sql.Tx) ([]model.AppTrafficPolicy, error) {
	return readRows(ctx, tx, `SELECT `+appTrafficPolicySelectColumns+` FROM fugue_app_traffic_policies`, scanAppTrafficPolicy)
}

// SelectedRoutePolicies follows the same application order as the publication
// guard. A concurrent deploy should postpone this capture, never stall the lane.
func SelectedRoutePolicies(ctx context.Context, db rowsQueryer, ids []string, lock bool) ([]model.AppTrafficPolicy, error) {
	q := "SELECT " + appTrafficPolicySelectColumns + " FROM fugue_app_traffic_policies WHERE app_id=ANY($1::text[]) ORDER BY app_id"
	if lock {
		q += " FOR SHARE NOWAIT"
	}
	return readRows(ctx, db, q, scanAppTrafficPolicy, ids)
}

type RouteServingIdentity struct {
	AppID, TenantID, OperationID, StableReleaseID string
}

func ChangedRouteServingIdentity(ctx context.Context, db *sql.DB, expected []RouteServingIdentity) (string, error) {
	ids := make([]string, 0, len(expected))
	for _, identity := range expected {
		ids = append(ids, identity.AppID)
	}
	rows, err := readRows(ctx, db, `SELECT a.id, a.tenant_id, COALESCE(a.status_json->>'last_operation_id',''), COALESCE(p.stable_release_id,'')
FROM fugue_apps a LEFT JOIN fugue_app_traffic_policies p ON p.app_id=a.id AND p.tenant_id=a.tenant_id
WHERE a.id=ANY($1::text[]) AND `+appstatuspg.VisiblePhasePredicate, func(row sqlScanner) (RouteServingIdentity, error) {
		var identity RouteServingIdentity
		err := row.Scan(&identity.AppID, &identity.TenantID, &identity.OperationID, &identity.StableReleaseID)
		return identity, err
	}, ids)
	if err != nil {
		return "", err
	}
	current := make(map[string]RouteServingIdentity, len(rows))
	for _, row := range rows {
		current[row.AppID] = row
	}
	for _, identity := range expected {
		if current[identity.AppID] != identity {
			return identity.AppID, nil
		}
	}
	return "", nil
}

func RouteTrafficInputs(ctx context.Context, tx *sql.Tx, tenant, app string) (model.AppTrafficPolicy, []model.AppRelease, error) {
	return routeTrafficInputs(ctx, tx, tenant, app, "")
}

// LockRouteTrafficInputs keeps the desired policy and both referenced
// release rows fixed until the caller's publication transaction ends. This
// runs after the caller locks the app row, like release mutations.
func LockRouteTrafficInputs(ctx context.Context, tx *sql.Tx, tenant, app string) (model.AppTrafficPolicy, []model.AppRelease, error) {
	return routeTrafficInputs(ctx, tx, tenant, app, " FOR SHARE")
}

func routeTrafficInputs(ctx context.Context, tx *sql.Tx, tenant, app, lock string) (model.AppTrafficPolicy, []model.AppRelease, error) {
	policy, err := scanAppTrafficPolicy(tx.QueryRowContext(ctx, `SELECT `+appTrafficPolicySelectColumns+`
FROM fugue_app_traffic_policies WHERE app_id=$1 AND tenant_id=$2`+lock, app, tenant))
	if err != nil {
		return policy, nil, err
	}
	releases, err := readRows(ctx, tx, `SELECT `+routeBusinessReleaseSelectColumns+`
FROM fugue_app_releases WHERE id IN ($3,$4) AND app_id=$1 AND tenant_id=$2 ORDER BY id`+lock, scanAppRelease,
		app, tenant, policy.StableReleaseID, policy.CandidateReleaseID)
	return policy, releases, err
}

type rowsQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func readRows[T any](ctx context.Context, q rowsQueryer, query string, scan func(sqlScanner) (T, error), args ...any) ([]T, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []T{}
	for rows.Next() {
		item, err := scan(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, item)
	}
	return result, rows.Err()
}

// Keep presence-only configuration (such as SSH) at the database boundary.
var routeBusinessReleaseSpecSQL = func() string {
	var pairs []string
	for _, key := range []string{"image", "runtime_id", "replicas", "ports", "network_mode", "workload_generation"} {
		pairs = append(pairs, "'"+key+"', spec_snapshot_json->'"+key+"'")
	}
	for _, key := range []string{"workspace", "persistent_storage", "data", "postgres", "ssh", "failover", "volume_replication", "node_loss"} {
		pairs = append(pairs, "'"+key+"', CASE WHEN NULLIF(spec_snapshot_json->'"+key+"','null'::jsonb) IS NOT NULL THEN '{}'::jsonb END")
	}
	pairs = append(pairs, `'continuity', CASE WHEN NULLIF(spec_snapshot_json#>'{continuity,zero_downtime}','null'::jsonb) IS NOT NULL THEN jsonb_build_object('zero_downtime',jsonb_build_object('enabled',spec_snapshot_json#>'{continuity,zero_downtime,enabled}','mode',spec_snapshot_json#>'{continuity,zero_downtime,mode}')) END`)
	return "CASE WHEN jsonb_typeof(spec_snapshot_json)='object' THEN jsonb_strip_nulls(jsonb_build_object(" + strings.Join(pairs, ",") + ")) ELSE spec_snapshot_json END"
}()

var routeBusinessReleaseSelectColumns = strings.Replace(appReleaseSelectColumns, "spec_snapshot_json", routeBusinessReleaseSpecSQL+" AS spec_snapshot_json", 1)

// RouteSpec keeps facts consumed by release readiness, including every
// exclusion from singleton drain. It drops executable payloads and credentials.
func RouteSpec(s *model.AppSpec) *model.AppSpec {
	if s == nil {
		return nil
	}
	p := &model.AppSpec{Image: s.Image, RuntimeID: s.RuntimeID, Replicas: s.Replicas,
		Ports: append([]int(nil), s.Ports...), NetworkMode: s.NetworkMode, WorkloadGeneration: s.WorkloadGeneration,
		Workspace: routeMarker(s.Workspace), PersistentStorage: routeMarker(s.PersistentStorage),
		Data: routeMarker(s.Data), Postgres: routeMarker(s.Postgres), SSH: routeMarker(s.SSH),
		Failover: routeMarker(s.Failover), VolumeReplication: routeMarker(s.VolumeReplication), NodeLoss: routeMarker(s.NodeLoss)}
	if s.Continuity != nil && s.Continuity.ZeroDowntime != nil {
		z := s.Continuity.ZeroDowntime
		p.Continuity = &model.AppContinuityPolicy{ZeroDowntime: &model.AppZeroDowntimePolicy{Enabled: z.Enabled, Mode: z.Mode}}
	}
	return p
}

func routeMarker[T any](v *T) *T {
	if v == nil {
		return nil
	}
	return new(T)
}
