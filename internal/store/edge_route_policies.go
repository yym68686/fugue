package store

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"fugue/internal/model"
	"fugue/internal/store/internal/edgeactivation"
	"fugue/internal/store/internal/edgeactivationpg"
	"sort"
	"strings"
	"time"
)

func (s *Store) ListEdgeRoutePolicies() ([]model.EdgeRoutePolicy, error) {
	policies, err := s.pgListEdgeRoutePolicies()
	if err != nil {
		return nil, err
	}
	now, err := s.EdgeRoutePolicyTime()
	if err != nil {
		return nil, err
	}
	for index := range policies {
		policies[index].ExclusionLifecycle = model.EdgeRoutePolicyExclusionLifecycleAt(policies[index], now)
	}
	return policies, nil
}

func (s *Store) GetEdgeRoutePolicy(hostname string) (model.EdgeRoutePolicy, error) {
	hostname = normalizeEdgeRoutePolicyHostname(hostname)
	if hostname == "" {
		return model.EdgeRoutePolicy{}, ErrInvalidInput
	}
	policy, err := s.pgGetEdgeRoutePolicy(hostname)
	if err != nil {
		return model.EdgeRoutePolicy{}, err
	}
	now, err := s.EdgeRoutePolicyTime()
	if err != nil {
		return model.EdgeRoutePolicy{}, err
	}
	policy.ExclusionLifecycle = model.EdgeRoutePolicyExclusionLifecycleAt(policy, now)
	return policy, nil
}

func (s *Store) PutEdgeRoutePolicy(policy model.EdgeRoutePolicy) (model.EdgeRoutePolicy, error) {
	policy, err := normalizeEdgeRoutePolicyForStore(policy)
	if err != nil {
		return model.EdgeRoutePolicy{}, err
	}
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.EdgeRoutePolicy, error) {
		now := time.Now().UTC()
		if policy.ID == "" {
			policy.ID = model.NewID("edge_route_policy")
		}
		if policy.CreatedAt.IsZero() {
			policy.CreatedAt = now
		}
		policy.UpdatedAt = now
		tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
		if err != nil {
			return model.EdgeRoutePolicy{}, err
		}
		defer tx.Rollback()
		if err := s.pgGuardRoutePolicyMigration(ctx, tx, policy.Hostname, &policy); err != nil {
			return model.EdgeRoutePolicy{}, err
		}
		stored, err := pgUpsertEdgeRoutePolicy(ctx, tx, policy)
		if err != nil {
			return model.EdgeRoutePolicy{}, err
		}
		if err := tx.Commit(); err != nil {
			return model.EdgeRoutePolicy{}, mapDBErr(err)
		}
		return stored, nil
	})
}

// PutEdgeRoutePolicyCAS is the only mutation path for exclusion state. The
// generation and opaque fence are both required so stale writers and replays
// fail closed across file and PostgreSQL backends.
func (s *Store) PutEdgeRoutePolicyCAS(policy model.EdgeRoutePolicy, expectedGeneration uint64, expectedFence string) (model.EdgeRoutePolicy, error) {
	policy, err := normalizeEdgeRoutePolicyForStore(policy)
	if err != nil {
		return model.EdgeRoutePolicy{}, err
	}
	if model.EdgeRoutePolicyHasExclusions(policy) && (policy.ExclusionReason == "" || len(policy.ExclusionReason) > 512 || !validEdgeExclusionOwnerDigest(policy.ExclusionOwnerDigest)) {
		return model.EdgeRoutePolicy{}, ErrInvalidInput
	}
	expectedFence = strings.TrimSpace(expectedFence)
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.EdgeRoutePolicy, error) {
		tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
		if err != nil {
			return model.EdgeRoutePolicy{}, fmt.Errorf("begin edge route exclusion CAS: %w", err)
		}
		defer tx.Rollback()

		now, err := edgeactivationpg.ServerTime(ctx, tx)
		if err != nil {
			return model.EdgeRoutePolicy{}, err
		}
		current, getErr := scanEdgeRoutePolicy(tx.QueryRowContext(ctx, `SELECT `+edgeRoutePolicySelectColumns+` FROM fugue_edge_route_policies WHERE lower(hostname) = lower($1) FOR UPDATE`, policy.Hostname))
		switch {
		case errors.Is(getErr, sql.ErrNoRows):
			if expectedGeneration != 0 || expectedFence != "" {
				return model.EdgeRoutePolicy{}, ErrConflict
			}
			policy.ID = firstNonEmptyStore(policy.ID, model.NewID("edge_route_policy"))
			policy.CreatedAt = now
		case getErr != nil:
			return model.EdgeRoutePolicy{}, mapDBErr(getErr)
		default:
			if current.ExclusionGeneration != expectedGeneration || strings.TrimSpace(current.ExclusionFence) != expectedFence {
				return model.EdgeRoutePolicy{}, ErrConflict
			}
			removedEdges := removedEdgeExclusionIDs(current.ExcludedEdgeIDs, policy.ExcludedEdgeIDs, false)
			removedGroups := removedEdgeExclusionIDs(current.ExcludedEdgeGroupIDs, policy.ExcludedEdgeGroupIDs, true)
			if len(removedEdges) > 0 || len(removedGroups) > 0 {
				if err := s.pgValidateEdgeExclusionClearTx(ctx, tx, removedEdges, removedGroups, true); err != nil {
					return model.EdgeRoutePolicy{}, err
				}
			}
			policy.ID = current.ID
			policy.CreatedAt = current.CreatedAt
		}
		policy.ExclusionGeneration = expectedGeneration + 1
		policy.ExclusionFence = model.NewID("edge_exclusion_fence")
		policy.UpdatedAt = now
		if model.EdgeRoutePolicyHasExclusions(policy) {
			if policy.ExclusionCreatedAt == nil {
				created := now
				policy.ExclusionCreatedAt = &created
			}
			policy.ExclusionScope = model.EdgeRoutePolicyExclusionScope(policy)
		} else {
			clearEdgeRoutePolicyExclusionMetadata(&policy)
			policy.ExclusionGeneration = expectedGeneration + 1
			policy.ExclusionFence = model.NewID("edge_exclusion_fence")
		}
		if err := s.pgGuardRoutePolicyMigration(ctx, tx, policy.Hostname, &policy); err != nil {
			return model.EdgeRoutePolicy{}, err
		}
		stored, err := pgUpsertEdgeRoutePolicy(ctx, tx, policy)
		if err != nil {
			return model.EdgeRoutePolicy{}, err
		}
		if err := tx.Commit(); err != nil {
			return model.EdgeRoutePolicy{}, fmt.Errorf("commit edge route exclusion CAS: %w", err)
		}
		return stored, nil
	})
}

func (s *Store) DeleteEdgeRoutePolicy(hostname string) (model.EdgeRoutePolicy, error) {
	hostname = normalizeEdgeRoutePolicyHostname(hostname)
	if hostname == "" {
		return model.EdgeRoutePolicy{}, ErrInvalidInput
	}
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.EdgeRoutePolicy, error) {
		tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
		if err != nil {
			return model.EdgeRoutePolicy{}, fmt.Errorf("begin edge route policy delete: %w", err)
		}
		defer tx.Rollback()
		current, err := scanEdgeRoutePolicy(tx.QueryRowContext(ctx, `SELECT `+edgeRoutePolicySelectColumns+` FROM fugue_edge_route_policies WHERE lower(hostname)=lower($1) FOR UPDATE`, hostname))
		if err != nil {
			return model.EdgeRoutePolicy{}, mapDBErr(err)
		}
		if model.EdgeRoutePolicyHasExclusions(current) {
			return model.EdgeRoutePolicy{}, ErrConflict
		}
		if err := s.pgGuardRoutePolicyMigration(ctx, tx, hostname, nil); err != nil {
			return model.EdgeRoutePolicy{}, err
		}
		policy, err := scanEdgeRoutePolicy(tx.QueryRowContext(ctx, `DELETE FROM fugue_edge_route_policies WHERE lower(hostname) = lower($1) RETURNING `+edgeRoutePolicySelectColumns, hostname))
		if err != nil {
			return model.EdgeRoutePolicy{}, mapDBErr(err)
		}
		if err := tx.Commit(); err != nil {
			return model.EdgeRoutePolicy{}, mapDBErr(err)
		}
		return policy, nil
	})
}

func (s *Store) DeleteEdgeRoutePolicyCAS(hostname string, expectedGeneration uint64, expectedFence string) (model.EdgeRoutePolicy, error) {
	hostname = normalizeEdgeRoutePolicyHostname(hostname)
	expectedFence = strings.TrimSpace(expectedFence)
	if hostname == "" || expectedGeneration == 0 || expectedFence == "" {
		return model.EdgeRoutePolicy{}, ErrInvalidInput
	}
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.EdgeRoutePolicy, error) {
		tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
		if err != nil {
			return model.EdgeRoutePolicy{}, fmt.Errorf("begin edge exclusion delete CAS: %w", err)
		}
		defer tx.Rollback()
		current, err := scanEdgeRoutePolicy(tx.QueryRowContext(ctx, `SELECT `+edgeRoutePolicySelectColumns+` FROM fugue_edge_route_policies WHERE lower(hostname)=lower($1) FOR UPDATE`, hostname))
		if err != nil {
			return model.EdgeRoutePolicy{}, mapDBErr(err)
		}
		if current.ExclusionGeneration != expectedGeneration || current.ExclusionFence != expectedFence {
			return model.EdgeRoutePolicy{}, ErrConflict
		}
		if model.EdgeRoutePolicyHasExclusions(current) {
			if err := s.pgValidateEdgeExclusionClearTx(ctx, tx, current.ExcludedEdgeIDs, current.ExcludedEdgeGroupIDs, true); err != nil {
				return model.EdgeRoutePolicy{}, err
			}
		}
		if err := s.pgGuardRoutePolicyMigration(ctx, tx, hostname, nil); err != nil {
			return model.EdgeRoutePolicy{}, err
		}
		policy, err := scanEdgeRoutePolicy(tx.QueryRowContext(ctx, `DELETE FROM fugue_edge_route_policies WHERE lower(hostname) = lower($1) AND exclusion_generation = $2 AND exclusion_fence = $3 RETURNING `+edgeRoutePolicySelectColumns, hostname, expectedGeneration, expectedFence))
		if errors.Is(err, sql.ErrNoRows) {
			return model.EdgeRoutePolicy{}, ErrConflict
		}
		if err != nil {
			return model.EdgeRoutePolicy{}, mapDBErr(err)
		}
		if err := tx.Commit(); err != nil {
			return model.EdgeRoutePolicy{}, mapDBErr(err)
		}
		return policy, nil
	})
}

func normalizeEdgeRoutePolicyForStore(policy model.EdgeRoutePolicy) (model.EdgeRoutePolicy, error) {
	// Lifecycle and clear-evidence fields are read-time projections. They must
	// never become authoritative durable input when a read model is written back.
	policy.ExclusionLifecycle = ""
	policy.ExclusionEvidenceFresh = false
	policy.ExclusionEvidenceCheckedAt = nil
	policy.ExclusionEvidenceReason = ""
	policy.ID = strings.TrimSpace(policy.ID)
	policy.Hostname = normalizeEdgeRoutePolicyHostname(policy.Hostname)
	policy.AppID = strings.TrimSpace(policy.AppID)
	policy.TenantID = strings.TrimSpace(policy.TenantID)
	policy.EdgeGroupID = edgeactivation.NormalizeGroupID(policy.EdgeGroupID)
	policy.ExcludedEdgeIDs = normalizeEdgeRoutePolicyIDList(policy.ExcludedEdgeIDs, false)
	policy.ExcludedEdgeGroupIDs = normalizeEdgeRoutePolicyIDList(policy.ExcludedEdgeGroupIDs, true)
	policy.ExclusionReason = strings.TrimSpace(policy.ExclusionReason)
	policy.ExclusionScope = strings.TrimSpace(strings.ToLower(policy.ExclusionScope))
	policy.ExclusionOwnerDigest = strings.TrimSpace(strings.ToLower(policy.ExclusionOwnerDigest))
	policy.ExclusionFence = strings.TrimSpace(policy.ExclusionFence)
	if policy.ExclusionCreatedAt != nil {
		created := policy.ExclusionCreatedAt.UTC()
		policy.ExclusionCreatedAt = &created
	}
	if policy.MinHealthyEdgeNodes < 0 {
		policy.MinHealthyEdgeNodes = 0
	}
	if policy.ExclusionExpiresAt != nil {
		expiresAt := policy.ExclusionExpiresAt.UTC()
		policy.ExclusionExpiresAt = &expiresAt
		if expiresAt.IsZero() {
			policy.ExclusionExpiresAt = nil
		}
	}
	policy.RoutePolicy = model.NormalizeEdgeRoutePolicy(policy.RoutePolicy)
	if policy.Hostname == "" || policy.AppID == "" || policy.TenantID == "" || policy.RoutePolicy == "" {
		return model.EdgeRoutePolicy{}, ErrInvalidInput
	}
	policy.Enabled = model.EdgeRoutePolicyAllowsTraffic(policy.RoutePolicy)
	if policy.Enabled && policy.EdgeGroupID == "" && len(policy.ExcludedEdgeIDs) == 0 && len(policy.ExcludedEdgeGroupIDs) == 0 {
		return model.EdgeRoutePolicy{}, ErrInvalidInput
	}
	if !policy.Enabled {
		policy.EdgeGroupID = ""
		policy.ExcludedEdgeIDs = nil
		policy.ExcludedEdgeGroupIDs = nil
		policy.ExclusionReason = ""
		policy.ExclusionExpiresAt = nil
		policy.MinHealthyEdgeNodes = 0
	}
	if !model.EdgeRoutePolicyHasExclusions(policy) {
		clearEdgeRoutePolicyExclusionMetadata(&policy)
	} else {
		policy.ExclusionScope = model.EdgeRoutePolicyExclusionScope(policy)
	}
	return policy, nil
}

// EdgeRoutePolicyTime is the canonical lifecycle clock. PostgreSQL-backed API
// replicas share database server time so expiry cannot disagree across pods.
func (s *Store) EdgeRoutePolicyTime() (time.Time, error) {
	return withTimeoutValue(s, 5*time.Second, func(ctx context.Context) (time.Time, error) {
		var now time.Time
		if err := s.db.QueryRowContext(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
			return time.Time{}, fmt.Errorf("read edge exclusion lifecycle time: %w", err)
		}
		return now.UTC(), nil
	})
}

func validEdgeExclusionOwnerDigest(value string) bool {
	value = strings.TrimSpace(strings.ToLower(value))
	if !strings.HasPrefix(value, "sha256:") || len(value) != len("sha256:")+64 {
		return false
	}
	_, err := hex.DecodeString(strings.TrimPrefix(value, "sha256:"))
	return err == nil
}

func clearEdgeRoutePolicyExclusionMetadata(policy *model.EdgeRoutePolicy) {
	if policy == nil {
		return
	}
	policy.ExclusionReason = ""
	policy.ExclusionExpiresAt = nil
	policy.ExclusionScope = ""
	policy.ExclusionOwnerDigest = ""
	policy.ExclusionCreatedAt = nil
	policy.ExclusionLifecycle = ""
	policy.ExclusionEvidenceFresh = false
	policy.ExclusionEvidenceCheckedAt = nil
	policy.ExclusionEvidenceReason = ""
}

func firstNonEmptyStore(values ...string) string {
	for _, value := range values {
		if value = strings.TrimSpace(value); value != "" {
			return value
		}
	}
	return ""
}

func sortEdgeRoutePolicies(policies []model.EdgeRoutePolicy) {
	sort.Slice(policies, func(i, j int) bool {
		if policies[i].Hostname != policies[j].Hostname {
			return policies[i].Hostname < policies[j].Hostname
		}
		return policies[i].CreatedAt.Before(policies[j].CreatedAt)
	})
}

func normalizeEdgeRoutePolicyHostname(hostname string) string {
	return strings.Trim(strings.TrimSpace(strings.ToLower(hostname)), ".")
}

func normalizeEdgeRoutePolicyIDList(values []string, edgeGroup bool) []string {
	if len(values) == 0 {
		return nil
	}
	out := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		if edgeGroup {
			value = edgeactivation.NormalizeGroupID(value)
		} else {
			value = edgeactivation.NormalizeID(value)
		}
		if value == "" {
			continue
		}
		key := value
		if edgeGroup {
			key = strings.ToLower(value)
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, value)
	}
	sort.Strings(out)
	if len(out) == 0 {
		return nil
	}
	return out
}

const edgeRoutePolicySelectColumns = `id, hostname, tenant_id, app_id, edge_group_id, excluded_edge_ids, excluded_edge_group_ids, exclusion_reason, exclusion_expires_at, exclusion_scope, exclusion_owner_digest, exclusion_created_at, exclusion_generation, exclusion_fence, min_healthy_edge_nodes, route_policy, enabled, created_at, updated_at`

func (s *Store) pgListEdgeRoutePolicies() ([]model.EdgeRoutePolicy, error) {
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) ([]model.EdgeRoutePolicy, error) {
		rows, err := s.db.QueryContext(ctx, `SELECT `+edgeRoutePolicySelectColumns+` FROM fugue_edge_route_policies ORDER BY hostname ASC, created_at ASC`)
		if err != nil {
			return nil, fmt.Errorf("list edge route policies: %w", err)
		}
		defer rows.Close()
		policies := make([]model.EdgeRoutePolicy, 0)
		for rows.Next() {
			policy, err := scanEdgeRoutePolicy(rows)
			if err != nil {
				return nil, err
			}
			policies = append(policies, policy)
		}
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("iterate edge route policies: %w", err)
		}
		return policies, nil
	})
}

func (s *Store) pgGetEdgeRoutePolicy(hostname string) (model.EdgeRoutePolicy, error) {
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.EdgeRoutePolicy, error) {
		policy, err := scanEdgeRoutePolicy(s.db.QueryRowContext(ctx, `SELECT `+edgeRoutePolicySelectColumns+` FROM fugue_edge_route_policies WHERE lower(hostname) = lower($1)`, hostname))
		if err != nil {
			return model.EdgeRoutePolicy{}, mapDBErr(err)
		}
		return policy, nil
	})
}

type edgeRoutePolicyQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func pgUpsertEdgeRoutePolicy(ctx context.Context, queryer edgeRoutePolicyQueryer, policy model.EdgeRoutePolicy) (model.EdgeRoutePolicy, error) {
	if policy.ExcludedEdgeIDs == nil {
		policy.ExcludedEdgeIDs = []string{}
	}
	if policy.ExcludedEdgeGroupIDs == nil {
		policy.ExcludedEdgeGroupIDs = []string{}
	}
	excludedEdgeIDsJSON, err := marshalJSON(policy.ExcludedEdgeIDs)
	if err != nil {
		return model.EdgeRoutePolicy{}, err
	}
	excludedEdgeGroupIDsJSON, err := marshalJSON(policy.ExcludedEdgeGroupIDs)
	if err != nil {
		return model.EdgeRoutePolicy{}, err
	}
	row := queryer.QueryRowContext(ctx, `
INSERT INTO fugue_edge_route_policies (
	id, hostname, tenant_id, app_id, edge_group_id, excluded_edge_ids, excluded_edge_group_ids,
	exclusion_reason, exclusion_expires_at, exclusion_scope, exclusion_owner_digest, exclusion_created_at,
	exclusion_generation, exclusion_fence, min_healthy_edge_nodes, route_policy, enabled, created_at, updated_at
)
VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7::jsonb, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)
ON CONFLICT (hostname) DO UPDATE SET
	tenant_id = EXCLUDED.tenant_id, app_id = EXCLUDED.app_id, edge_group_id = EXCLUDED.edge_group_id,
	excluded_edge_ids = EXCLUDED.excluded_edge_ids, excluded_edge_group_ids = EXCLUDED.excluded_edge_group_ids,
	exclusion_reason = EXCLUDED.exclusion_reason, exclusion_expires_at = EXCLUDED.exclusion_expires_at,
	exclusion_scope = EXCLUDED.exclusion_scope, exclusion_owner_digest = EXCLUDED.exclusion_owner_digest,
	exclusion_created_at = EXCLUDED.exclusion_created_at, exclusion_generation = EXCLUDED.exclusion_generation,
	exclusion_fence = EXCLUDED.exclusion_fence, min_healthy_edge_nodes = EXCLUDED.min_healthy_edge_nodes,
	route_policy = EXCLUDED.route_policy, enabled = EXCLUDED.enabled, updated_at = EXCLUDED.updated_at
RETURNING `+edgeRoutePolicySelectColumns,
		policy.ID, policy.Hostname, policy.TenantID, policy.AppID, policy.EdgeGroupID,
		excludedEdgeIDsJSON, excludedEdgeGroupIDsJSON, policy.ExclusionReason, policy.ExclusionExpiresAt,
		policy.ExclusionScope, policy.ExclusionOwnerDigest, policy.ExclusionCreatedAt, policy.ExclusionGeneration,
		policy.ExclusionFence, policy.MinHealthyEdgeNodes, policy.RoutePolicy, policy.Enabled, policy.CreatedAt, policy.UpdatedAt)
	stored, err := scanEdgeRoutePolicy(row)
	if err != nil {
		return model.EdgeRoutePolicy{}, mapDBErr(err)
	}
	return stored, nil
}

func scanEdgeRoutePolicy(scanner sqlScanner) (model.EdgeRoutePolicy, error) {
	var policy model.EdgeRoutePolicy
	var edgeGroupID sql.NullString
	var excludedEdgeIDsRaw, excludedEdgeGroupIDsRaw []byte
	var exclusionExpiresAt, exclusionCreatedAt sql.NullTime
	var exclusionGeneration int64
	if err := scanner.Scan(
		&policy.ID, &policy.Hostname, &policy.TenantID, &policy.AppID, &edgeGroupID,
		&excludedEdgeIDsRaw, &excludedEdgeGroupIDsRaw, &policy.ExclusionReason, &exclusionExpiresAt,
		&policy.ExclusionScope, &policy.ExclusionOwnerDigest, &exclusionCreatedAt, &exclusionGeneration,
		&policy.ExclusionFence, &policy.MinHealthyEdgeNodes, &policy.RoutePolicy, &policy.Enabled,
		&policy.CreatedAt, &policy.UpdatedAt,
	); err != nil {
		return model.EdgeRoutePolicy{}, err
	}
	if exclusionGeneration < 0 {
		return model.EdgeRoutePolicy{}, fmt.Errorf("invalid negative edge exclusion generation")
	}
	policy.ExclusionGeneration = uint64(exclusionGeneration)
	excludedEdgeIDs, err := decodeJSONValue[[]string](excludedEdgeIDsRaw)
	if err != nil {
		return model.EdgeRoutePolicy{}, err
	}
	excludedEdgeGroupIDs, err := decodeJSONValue[[]string](excludedEdgeGroupIDsRaw)
	if err != nil {
		return model.EdgeRoutePolicy{}, err
	}
	policy.Hostname = normalizeEdgeRoutePolicyHostname(policy.Hostname)
	policy.EdgeGroupID = edgeactivation.NormalizeGroupID(edgeGroupID.String)
	policy.ExcludedEdgeIDs = normalizeEdgeRoutePolicyIDList(excludedEdgeIDs, false)
	policy.ExcludedEdgeGroupIDs = normalizeEdgeRoutePolicyIDList(excludedEdgeGroupIDs, true)
	policy.ExclusionReason = strings.TrimSpace(policy.ExclusionReason)
	policy.ExclusionScope = strings.TrimSpace(strings.ToLower(policy.ExclusionScope))
	policy.ExclusionOwnerDigest = strings.TrimSpace(strings.ToLower(policy.ExclusionOwnerDigest))
	policy.ExclusionFence = strings.TrimSpace(policy.ExclusionFence)
	if exclusionExpiresAt.Valid {
		expiresAt := exclusionExpiresAt.Time.UTC()
		policy.ExclusionExpiresAt = &expiresAt
	}
	if exclusionCreatedAt.Valid {
		createdAt := exclusionCreatedAt.Time.UTC()
		policy.ExclusionCreatedAt = &createdAt
	}
	policy.RoutePolicy = model.NormalizeEdgeRoutePolicy(policy.RoutePolicy)
	if policy.RoutePolicy == "" {
		policy.RoutePolicy = model.EdgeRoutePolicyRouteAOnly
	}
	policy.Enabled = model.EdgeRoutePolicyAllowsTraffic(policy.RoutePolicy)
	if !policy.Enabled {
		policy.EdgeGroupID = ""
		policy.ExcludedEdgeIDs = nil
		policy.ExcludedEdgeGroupIDs = nil
		clearEdgeRoutePolicyExclusionMetadata(&policy)
	}
	return policy, nil
}
