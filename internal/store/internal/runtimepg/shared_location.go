package runtimepg

import (
	"context"
	"crypto/sha1"
	"database/sql"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"time"

	"fugue/internal/edgetopology"
	"fugue/internal/model"
	runtimepkg "fugue/internal/runtime"
)

const (
	managedSharedRuntimeID                 = model.DefaultManagedRuntimeID
	managedSharedLocationRuntimeIDPrefix   = "runtime_managed_shared_loc_"
	managedSharedLocationRuntimeNamePrefix = "managed-shared-"
	managedSharedLocationKeyLabelKey       = "fugue.io/internal-cluster-location-key"
)

type managedSharedLocationRuntimeSpec struct {
	ID     string
	Name   string
	Labels map[string]string
}

// LocationRows reuses the runtime row codec and bounded writes on the domain's transaction.
type LocationRows struct {
	LockRuntime        func(context.Context, *sql.Tx, string) (model.Runtime, error)
	FindLocation       func(context.Context, *sql.Tx, string) (model.Runtime, bool, error)
	InsertRuntime      func(context.Context, *sql.Tx, model.Runtime) error
	UpdateRuntime      func(context.Context, *sql.Tx, model.Runtime) error
	DeleteAccessGrants func(context.Context, *sql.Tx, string) error
	DeleteRuntime      func(context.Context, *sql.Tx, string) error
}

func SyncManagedSharedLocations(db *sql.DB, rows LocationRows, locations []map[string]string) error {
	return applyManagedSharedLocations(db, rows, locations, true)
}

// EnsureManagedSharedLocation creates or refreshes one observed placement target.
func EnsureManagedSharedLocation(db *sql.DB, rows LocationRows, labels map[string]string) error {
	return applyManagedSharedLocations(db, rows, []map[string]string{labels}, false)
}

func applyManagedSharedLocations(db *sql.DB, rows LocationRows, locations []map[string]string, fullInventory bool) error {
	locations = normalizeManagedSharedLocationRuntimeSet(locations)
	if !fullInventory && len(locations) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin sync managed shared location runtimes transaction: %w", err)
	}
	defer tx.Rollback()

	baseRuntime, err := rows.LockRuntime(ctx, tx, managedSharedRuntimeID)
	if err != nil {
		return err
	}

	now := time.Now().UTC()
	if fullInventory && syncManagedSharedBaseRuntime(&baseRuntime, now) {
		if err := rows.UpdateRuntime(ctx, tx, baseRuntime); err != nil {
			return err
		}
	}

	existingByID := make(map[string]model.Runtime)
	if fullInventory {
		existing, err := listManagedSharedLocations(ctx, tx)
		if err != nil {
			return err
		}
		for _, runtimeObj := range existing {
			existingByID[runtimeObj.ID] = runtimeObj
		}
	}

	for _, labels := range locations {
		spec := buildManagedSharedLocationRuntimeSpec(labels)

		runtimeObj, ok := existingByID[spec.ID]
		if !fullInventory {
			var err error
			runtimeObj, ok, err = rows.FindLocation(ctx, tx, spec.ID)
			if err != nil {
				return err
			}
		}
		if ok {
			if syncManagedSharedLocationRuntime(&runtimeObj, spec, now) {
				if err := rows.UpdateRuntime(ctx, tx, runtimeObj); err != nil {
					return err
				}
			}
			delete(existingByID, spec.ID)
			continue
		}

		if err := rows.InsertRuntime(ctx, tx, model.Runtime{
			ID:         spec.ID,
			Name:       spec.Name,
			Type:       model.RuntimeTypeManagedShared,
			AccessMode: model.RuntimeAccessModePlatformShared,
			PoolMode:   model.RuntimePoolModeDedicated,
			Status:     model.RuntimeStatusActive,
			Endpoint:   "in-cluster",
			Labels:     cloneMap(spec.Labels),
			CreatedAt:  now,
			UpdatedAt:  now,
		}); err != nil {
			return err
		}
	}

	for _, runtimeObj := range existingByID {
		referenced, err := managedSharedLocationReferenced(ctx, tx, runtimeObj.ID)
		if err != nil {
			return err
		}
		if referenced {
			if runtimeObj.Status != model.RuntimeStatusOffline {
				runtimeObj.Status = model.RuntimeStatusOffline
				runtimeObj.UpdatedAt = now
				if err := rows.UpdateRuntime(ctx, tx, runtimeObj); err != nil {
					return err
				}
			}
			continue
		}
		if err := rows.DeleteAccessGrants(ctx, tx, runtimeObj.ID); err != nil {
			return err
		}
		if err := rows.DeleteRuntime(ctx, tx, runtimeObj.ID); err != nil {
			return err
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit sync managed shared location runtimes transaction: %w", err)
	}
	return nil
}

func EnsureManagedSharedLocationLabels(db *sql.DB, rows LocationRows, labels map[string]string) (model.Runtime, bool, error) {
	labels = NormalizeManagedSharedLocationLabels(labels)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return model.Runtime{}, false, fmt.Errorf("begin ensure managed shared location transaction: %w", err)
	}
	defer tx.Rollback()

	runtimeObj, err := rows.LockRuntime(ctx, tx, managedSharedRuntimeID)
	if err != nil {
		return model.Runtime{}, false, err
	}
	if len(labels) == 0 {
		return runtimeObj, false, nil
	}

	runtimeLabels := cloneMap(runtimeObj.Labels)
	if runtimeLabels == nil {
		runtimeLabels = map[string]string{}
	}
	placementLocked := len(runtimepkg.PlacementNodeSelector(runtimeObj)) > 0
	changed := false
	for key, value := range labels {
		// Explicit edge identity is orthogonal to placement metadata and
		// must remain writable even when a location selector is already set.
		if key != runtimepkg.EdgeGroupIDLabelKey && placementLocked {
			continue
		}
		if runtimeLabels[key] == value {
			continue
		}
		runtimeLabels[key] = value
		changed = true
	}
	if !changed {
		return runtimeObj, false, nil
	}
	runtimeObj.Labels = runtimeLabels
	runtimeObj.UpdatedAt = time.Now().UTC()
	if err := rows.UpdateRuntime(ctx, tx, runtimeObj); err != nil {
		return model.Runtime{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return model.Runtime{}, false, fmt.Errorf("commit ensure managed shared location transaction: %w", err)
	}
	return runtimeObj, true, nil
}

func NormalizeManagedSharedLocationLabels(labels map[string]string) map[string]string {
	normalized := map[string]string{}
	if value := strings.TrimSpace(labels[runtimepkg.LocationCountryCodeLabelKey]); value != "" {
		normalized[runtimepkg.LocationCountryCodeLabelKey] = strings.ToLower(value)
	} else if value := strings.TrimSpace(labels[runtimepkg.RegionLabelKey]); value != "" {
		normalized[runtimepkg.RegionLabelKey] = value
	}
	if value := strings.TrimSpace(labels[runtimepkg.EdgeGroupIDLabelKey]); edgetopology.ValidAuthorityID(value) {
		normalized[runtimepkg.EdgeGroupIDLabelKey] = value
	}
	if len(normalized) == 0 {
		return nil
	}
	return normalized
}

func normalizeManagedSharedLocationRuntimeSet(locations []map[string]string) []map[string]string {
	if len(locations) == 0 {
		return nil
	}

	byKey := make(map[string]map[string]string, len(locations))
	for _, labels := range locations {
		normalized := NormalizeManagedSharedLocationLabels(labels)
		key := managedSharedLocationKey(normalized)
		if key == "" {
			continue
		}
		if _, exists := byKey[key]; exists {
			continue
		}
		byKey[key] = normalized
	}
	if len(byKey) == 0 {
		return nil
	}

	keys := make([]string, 0, len(byKey))
	for key := range byKey {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	out := make([]map[string]string, 0, len(keys))
	for _, key := range keys {
		out = append(out, cloneMap(byKey[key]))
	}
	return out
}

func buildManagedSharedLocationRuntimeSpec(labels map[string]string) managedSharedLocationRuntimeSpec {
	normalized := NormalizeManagedSharedLocationLabels(labels)
	key := managedSharedLocationKey(normalized)
	return managedSharedLocationRuntimeSpec{
		ID:     managedSharedLocationRuntimeID(key),
		Name:   managedSharedLocationRuntimeName(key),
		Labels: managedSharedLocationRuntimeLabels(key, normalized),
	}
}

func managedSharedLocationRuntimeLabels(key string, labels map[string]string) map[string]string {
	out := map[string]string{
		"managed":                        "true",
		managedSharedLocationKeyLabelKey: key,
	}
	for labelKey, value := range NormalizeManagedSharedLocationLabels(labels) {
		out[labelKey] = value
	}
	return out
}

func managedSharedLocationKey(labels map[string]string) string {
	labels = NormalizeManagedSharedLocationLabels(labels)
	if value := strings.TrimSpace(labels[runtimepkg.LocationCountryCodeLabelKey]); value != "" {
		return "country:" + strings.ToLower(value)
	}
	if value := strings.TrimSpace(labels[runtimepkg.RegionLabelKey]); value != "" {
		return "region:" + strings.ToLower(value)
	}
	return ""
}

func managedSharedLocationRuntimeID(key string) string {
	key = strings.TrimSpace(key)
	if key == "" {
		return managedSharedLocationRuntimeIDPrefix + "unknown"
	}

	sum := sha1.Sum([]byte(key))
	hash := hex.EncodeToString(sum[:4])
	return managedSharedLocationRuntimeIDPrefix + slugifyManagedSharedLocationKey(key) + "-" + hash
}

func managedSharedLocationRuntimeName(key string) string {
	key = strings.TrimSpace(key)
	if key == "" {
		return managedSharedLocationRuntimeNamePrefix + "location"
	}

	sum := sha1.Sum([]byte(key))
	hash := hex.EncodeToString(sum[:2])
	return managedSharedLocationRuntimeNamePrefix + slugifyManagedSharedLocationKey(key) + "-" + hash
}

func slugifyManagedSharedLocationKey(key string) string {
	key = strings.TrimSpace(strings.ToLower(key))
	if key == "" {
		return "location"
	}

	var builder strings.Builder
	lastHyphen := false
	for _, r := range key {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			builder.WriteRune(r)
			lastHyphen = false
		default:
			if !lastHyphen {
				builder.WriteByte('-')
				lastHyphen = true
			}
		}
	}

	slug := strings.Trim(builder.String(), "-")
	if slug == "" {
		return "location"
	}
	return slug
}

func syncManagedSharedBaseRuntime(runtimeObj *model.Runtime, now time.Time) bool {
	if runtimeObj == nil {
		return false
	}

	changed := false
	if runtimeObj.Type != model.RuntimeTypeManagedShared {
		runtimeObj.Type = model.RuntimeTypeManagedShared
		changed = true
	}
	if runtimeObj.AccessMode != model.RuntimeAccessModePlatformShared {
		runtimeObj.AccessMode = model.RuntimeAccessModePlatformShared
		changed = true
	}
	if runtimeObj.PoolMode != model.RuntimePoolModeDedicated {
		runtimeObj.PoolMode = model.RuntimePoolModeDedicated
		changed = true
	}
	if runtimeObj.Status != model.RuntimeStatusActive {
		runtimeObj.Status = model.RuntimeStatusActive
		changed = true
	}
	if runtimeObj.Endpoint != "in-cluster" {
		runtimeObj.Endpoint = "in-cluster"
		changed = true
	}

	labels := stripManagedSharedPlacementLabels(runtimeObj.Labels)
	if !stringMapEqual(runtimeObj.Labels, labels) {
		runtimeObj.Labels = labels
		changed = true
	}

	if changed {
		runtimeObj.UpdatedAt = now
	}
	return changed
}

func syncManagedSharedLocationRuntime(runtimeObj *model.Runtime, spec managedSharedLocationRuntimeSpec, now time.Time) bool {
	if runtimeObj == nil {
		return false
	}

	changed := false
	if runtimeObj.Name != spec.Name {
		runtimeObj.Name = spec.Name
		changed = true
	}
	if runtimeObj.Type != model.RuntimeTypeManagedShared {
		runtimeObj.Type = model.RuntimeTypeManagedShared
		changed = true
	}
	if runtimeObj.TenantID != "" {
		runtimeObj.TenantID = ""
		changed = true
	}
	if runtimeObj.AccessMode != model.RuntimeAccessModePlatformShared {
		runtimeObj.AccessMode = model.RuntimeAccessModePlatformShared
		changed = true
	}
	if runtimeObj.PoolMode != model.RuntimePoolModeDedicated {
		runtimeObj.PoolMode = model.RuntimePoolModeDedicated
		changed = true
	}
	if runtimeObj.Status != model.RuntimeStatusActive {
		runtimeObj.Status = model.RuntimeStatusActive
		changed = true
	}
	if runtimeObj.Endpoint != "in-cluster" {
		runtimeObj.Endpoint = "in-cluster"
		changed = true
	}
	if runtimeObj.NodeKeyID != "" {
		runtimeObj.NodeKeyID = ""
		changed = true
	}
	if runtimeObj.ClusterNodeName != "" {
		runtimeObj.ClusterNodeName = ""
		changed = true
	}
	if runtimeObj.FingerprintPrefix != "" {
		runtimeObj.FingerprintPrefix = ""
		changed = true
	}
	if runtimeObj.FingerprintHash != "" {
		runtimeObj.FingerprintHash = ""
		changed = true
	}
	if runtimeObj.AgentKeyPrefix != "" {
		runtimeObj.AgentKeyPrefix = ""
		changed = true
	}
	if runtimeObj.AgentKeyHash != "" {
		runtimeObj.AgentKeyHash = ""
		changed = true
	}
	if runtimeObj.LastSeenAt != nil {
		runtimeObj.LastSeenAt = nil
		changed = true
	}
	if runtimeObj.LastHeartbeatAt != nil {
		runtimeObj.LastHeartbeatAt = nil
		changed = true
	}

	labels := cloneMap(spec.Labels)
	if !stringMapEqual(runtimeObj.Labels, labels) {
		runtimeObj.Labels = labels
		changed = true
	}

	if changed {
		runtimeObj.UpdatedAt = now
	}
	return changed
}

func stripManagedSharedPlacementLabels(labels map[string]string) map[string]string {
	if len(labels) == 0 {
		return nil
	}

	out := cloneMap(labels)
	delete(out, runtimepkg.RegionLabelKey)
	delete(out, runtimepkg.LegacyRegionLabelKey)
	delete(out, "region")
	delete(out, runtimepkg.ZoneLabelKey)
	delete(out, runtimepkg.LegacyZoneLabelKey)
	delete(out, "zone")
	delete(out, runtimepkg.LocationCountryCodeLabelKey)
	delete(out, "country_code")
	delete(out, "countryCode")
	delete(out, managedSharedLocationKeyLabelKey)
	if len(out) == 0 {
		return nil
	}
	return out
}

func listManagedSharedLocations(ctx context.Context, tx *sql.Tx) ([]model.Runtime, error) {
	rows, err := tx.QueryContext(ctx, `
SELECT id, tenant_id, name, machine_name, type, access_mode, public_offer_json, pool_mode, connection_mode, status, endpoint, labels_json, node_key_id, cluster_node_name, fingerprint_prefix, fingerprint_hash, agent_key_prefix, agent_key_hash, last_seen_at, last_heartbeat_at, created_at, updated_at
FROM fugue_runtimes
WHERE type = $1
  AND id LIKE $2
ORDER BY created_at ASC
FOR UPDATE
`, model.RuntimeTypeManagedShared, managedSharedLocationRuntimeIDPrefix+"%")
	if err != nil {
		return nil, fmt.Errorf("list managed shared location runtimes: %w", err)
	}
	defer rows.Close()

	runtimes := make([]model.Runtime, 0)
	for rows.Next() {
		runtimeObj, err := ScanRuntime(rows)
		if err != nil {
			return nil, err
		}
		runtimes = append(runtimes, runtimeObj)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate managed shared location runtimes: %w", err)
	}
	return runtimes, nil
}

func managedSharedLocationReferenced(ctx context.Context, tx *sql.Tx, runtimeID string) (bool, error) {
	runtimeID = strings.TrimSpace(runtimeID)
	if runtimeID == "" {
		return false, nil
	}

	var referenced bool
	if err := tx.QueryRowContext(ctx, `
SELECT EXISTS (
	SELECT 1
	FROM fugue_apps
	WHERE (
		COALESCE(spec_json->>'runtime_id', '') = $1
		OR COALESCE(spec_json#>>'{failover,target_runtime_id}', '') = $1
		OR COALESCE(spec_json#>>'{postgres,runtime_id}', '') = $1
		OR COALESCE(spec_json#>>'{postgres,failover_target_runtime_id}', '') = $1
		OR COALESCE(status_json->>'current_runtime_id', '') = $1
	)
	AND lower(COALESCE(status_json->>'phase', '')) <> 'deleted'
) OR EXISTS (
	SELECT 1
	FROM fugue_backing_services
	WHERE (
		COALESCE(spec_json#>>'{postgres,runtime_id}', '') = $1
		OR COALESCE(spec_json#>>'{postgres,failover_target_runtime_id}', '') = $1
	)
	AND lower(COALESCE(status, '')) <> 'deleted'
) OR EXISTS (
	SELECT 1
	FROM fugue_operations
	WHERE source_runtime_id = $1
	   OR target_runtime_id = $1
	   OR assigned_runtime_id = $1
	   OR COALESCE(desired_spec_json->>'runtime_id', '') = $1
	   OR COALESCE(desired_spec_json#>>'{failover,target_runtime_id}', '') = $1
	   OR COALESCE(desired_spec_json#>>'{postgres,runtime_id}', '') = $1
	   OR COALESCE(desired_spec_json#>>'{postgres,failover_target_runtime_id}', '') = $1
)
`, runtimeID).Scan(&referenced); err != nil {
		return false, fmt.Errorf("check runtime %s references: %w", runtimeID, err)
	}
	return referenced, nil
}

func cloneMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func stringMapEqual(left, right map[string]string) bool {
	if len(left) != len(right) {
		return false
	}
	for key, value := range left {
		if right[key] != value {
			return false
		}
	}
	return true
}
