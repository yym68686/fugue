package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"fugue/internal/model"
	"strings"
	"time"
)

func (s *Store) UpsertImageLocation(location model.ImageLocation) (model.ImageLocation, error) {
	rawStatus := strings.TrimSpace(location.Status)
	location = normalizeImageLocation(location)
	if location.Digest == "" && location.Status == model.ImageLocationStatusPresent {
		resolved, err := s.resolveImageLocationDigest(location)
		if err != nil {
			return model.ImageLocation{}, err
		}
		location.Digest = resolved
	}
	if location.ImageRef == "" && location.Digest == "" {
		return model.ImageLocation{}, ErrInvalidInput
	}
	if rawStatus != "" && location.Status == "" {
		return model.ImageLocation{}, ErrInvalidInput
	}
	if location.Status == "" {
		location.Status = model.ImageLocationStatusPresent
	}
	return withTxValue(s, 10*time.Second, func(ctx context.Context, tx *sql.Tx) (model.ImageLocation, error) {

		now := time.Now().UTC()
		existing, err := scanImageLocation(tx.QueryRowContext(ctx, `
SELECT id, tenant_id, app_id, image_ref, digest, source_operation_id, node_id, runtime_id, cluster_node_name, cache_endpoint, status, last_seen_at, size_bytes, last_error, created_at, updated_at
FROM fugue_image_locations
WHERE ($1 <> '' AND id = $1)
   OR ($1 = '' AND COALESCE(tenant_id, '') = COALESCE($2::text, '')
       AND image_ref = $3
       AND digest = $4
       AND node_id = $5
       AND runtime_id = $6
       AND cluster_node_name = $7)
FOR UPDATE
`, location.ID, nullIfEmpty(location.TenantID), location.ImageRef, location.Digest, location.NodeID, location.RuntimeID, location.ClusterNodeName))
		if err == nil {
			if location.TenantID == "" {
				location.TenantID = existing.TenantID
			}
			if location.AppID == "" {
				location.AppID = existing.AppID
			}
			if location.SourceOperationID == "" {
				location.SourceOperationID = existing.SourceOperationID
			}
			if location.NodeID == "" {
				location.NodeID = existing.NodeID
			}
			if location.RuntimeID == "" {
				location.RuntimeID = existing.RuntimeID
			}
			if location.ClusterNodeName == "" {
				location.ClusterNodeName = existing.ClusterNodeName
			}
			if location.CacheEndpoint == "" {
				location.CacheEndpoint = existing.CacheEndpoint
			}
			if location.LastSeenAt == nil {
				location.LastSeenAt = existing.LastSeenAt
			}
			location.ID = existing.ID
			location.CreatedAt = existing.CreatedAt
			location.UpdatedAt = now
			updated, updateErr := scanImageLocation(tx.QueryRowContext(ctx, `
UPDATE fugue_image_locations
SET tenant_id = $2,
	app_id = $3,
	image_ref = $4,
	digest = $5,
	source_operation_id = $6,
	node_id = $7,
	runtime_id = $8,
	cluster_node_name = $9,
	cache_endpoint = $10,
	status = $11,
	last_seen_at = $12,
	size_bytes = $13,
	last_error = $14,
	updated_at = $15
WHERE id = $1
RETURNING id, tenant_id, app_id, image_ref, digest, source_operation_id, node_id, runtime_id, cluster_node_name, cache_endpoint, status, last_seen_at, size_bytes, last_error, created_at, updated_at
`, location.ID, nullIfEmpty(location.TenantID), location.AppID, location.ImageRef, location.Digest, location.SourceOperationID, location.NodeID, location.RuntimeID, location.ClusterNodeName, location.CacheEndpoint, location.Status, location.LastSeenAt, location.SizeBytes, location.LastError, location.UpdatedAt))
			if updateErr != nil {
				return model.ImageLocation{}, mapDBErr(updateErr)
			}
			if err := tx.Commit(); err != nil {
				return model.ImageLocation{}, mapDBErr(err)
			}
			return updated, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return model.ImageLocation{}, mapDBErr(err)
		}

		location.ID = model.NewID("imgloc")
		location.CreatedAt = now
		location.UpdatedAt = now
		if location.LastSeenAt == nil {
			location.LastSeenAt = &now
		}
		inserted, err := scanImageLocation(tx.QueryRowContext(ctx, `
INSERT INTO fugue_image_locations (
	id, tenant_id, app_id, image_ref, digest, source_operation_id, node_id,
	runtime_id, cluster_node_name, cache_endpoint, status, last_seen_at,
	size_bytes, last_error, created_at, updated_at
) VALUES (
	$1, $2, $3, $4, $5, $6, $7,
	$8, $9, $10, $11, $12,
	$13, $14, $15, $16
)
RETURNING id, tenant_id, app_id, image_ref, digest, source_operation_id, node_id, runtime_id, cluster_node_name, cache_endpoint, status, last_seen_at, size_bytes, last_error, created_at, updated_at
`, location.ID, nullIfEmpty(location.TenantID), location.AppID, location.ImageRef, location.Digest, location.SourceOperationID, location.NodeID, location.RuntimeID, location.ClusterNodeName, location.CacheEndpoint, location.Status, location.LastSeenAt, location.SizeBytes, location.LastError, location.CreatedAt, location.UpdatedAt))
		if err != nil {
			return model.ImageLocation{}, mapDBErr(err)
		}
		return inserted, nil
	})
}

// DemoteLegacyImageLocationIfUnchanged marks a historical distributed
// Present row Missing without re-normalizing its identity. Legacy rows may
// have an empty digest even when ImageRef is digest-qualified; sending them
// through UpsertImageLocation would derive that digest and can collide with
// the canonical row that superseded them. The UpdatedAt predicate is the
// compare-and-swap fence against a concurrent reporter refreshing the row.
func (s *Store) DemoteLegacyImageLocationIfUnchanged(
	id string,
	expectedUpdatedAt time.Time,
	observedAt time.Time,
	lastError string,
) (model.ImageLocation, error) {
	id = strings.TrimSpace(id)
	lastError = strings.TrimSpace(lastError)
	if id == "" || expectedUpdatedAt.IsZero() || observedAt.IsZero() || lastError == "" {
		return model.ImageLocation{}, ErrInvalidInput
	}
	expectedUpdatedAt = expectedUpdatedAt.UTC()
	observedAt = observedAt.UTC()
	updatedAt := time.Now().UTC()
	if minimum := expectedUpdatedAt.Add(time.Microsecond); updatedAt.Before(minimum) {
		updatedAt = minimum
	}
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.ImageLocation, error) {

		location, err := scanImageLocation(s.db.QueryRowContext(ctx, `
UPDATE fugue_image_locations
SET status = $3,
	last_seen_at = $4,
	last_error = $5,
	updated_at = $6
WHERE id = $1
	AND updated_at = $2
	AND LOWER(BTRIM(status)) = $7
	AND BTRIM(digest) = ''
	AND (
		BTRIM(node_id) <> '' OR
		BTRIM(runtime_id) <> '' OR
		BTRIM(cluster_node_name) <> '' OR
		BTRIM(cache_endpoint) <> ''
	)
RETURNING id, tenant_id, app_id, image_ref, digest, source_operation_id, node_id, runtime_id, cluster_node_name, cache_endpoint, status, last_seen_at, size_bytes, last_error, created_at, updated_at
`,
			id,
			expectedUpdatedAt,
			model.ImageLocationStatusMissing,
			observedAt,
			lastError,
			updatedAt,
			model.ImageLocationStatusPresent,
		))
		if errors.Is(err, sql.ErrNoRows) {
			return model.ImageLocation{}, ErrConflict
		}
		if err != nil {
			return model.ImageLocation{}, mapDBErr(err)
		}
		// Preserve the historical identity in the receipt as well as in storage.
		// Normalization derives a digest from a
		// digest-qualified reference and would report a different canonical row.
		return location, nil
	})
}

// resolveImageLocationDigest bridges compatibility reports that identify an
// image by tag while still keeping distributed Present records
// content-addressed.  The lookup is intentionally conservative: a digest is
// adopted only when exactly one canonical image identity matches the report.
func (s *Store) resolveImageLocationDigest(location model.ImageLocation) (string, error) {
	if digest := CanonicalImageDigest(location.Digest); digest != "" {
		return digest, nil
	}
	if digest := imageDigestFromReference(location.ImageRef); digest != "" {
		return digest, nil
	}
	filter := model.ImageFilter{PlatformAdmin: true}
	if strings.TrimSpace(location.AppID) != "" {
		filter.AppID = strings.TrimSpace(location.AppID)
	}
	if strings.TrimSpace(location.TenantID) != "" {
		filter.TenantID = strings.TrimSpace(location.TenantID)
	}
	if strings.TrimSpace(location.ImageRef) != "" {
		filter.ImageRef = strings.TrimSpace(location.ImageRef)
	}
	images, err := s.ListImages(filter)
	if err != nil {
		return "", err
	}
	digests := map[string]struct{}{}
	for _, image := range images {
		if digest := CanonicalImageDigest(image.CanonicalDigest); digest != "" {
			digests[digest] = struct{}{}
		}
	}
	if len(digests) == 1 {
		for digest := range digests {
			return digest, nil
		}
	}
	return "", nil
}

// ResolveImageLocationDigest returns the sole canonical image identity that
// can be proven for a tag-only location report.  An empty result is
// intentionally ambiguous/missing evidence and must not be promoted to a
// distributed Present row.
func (s *Store) ResolveImageLocationDigest(location model.ImageLocation) (string, error) {
	location = normalizeImageLocation(location)
	return s.resolveImageLocationDigest(location)
}

func (s *Store) ListImageLocations(filter model.ImageLocationFilter) ([]model.ImageLocation, error) {
	filter = normalizeImageLocationFilter(filter)
	return s.pgListImageLocationsContext(context.Background(), filter)
}

// ListFreshImageLocations returns image locations matching filter whose
// observed timestamp (COALESCE(last_seen_at, updated_at)) is not before
// minObservedAt. When minObservedAt is zero, it behaves like ListImageLocations.
func (s *Store) ListFreshImageLocations(filter model.ImageLocationFilter, minObservedAt time.Time) ([]model.ImageLocation, error) {
	filter = normalizeImageLocationFilter(filter)
	return s.pgListImageLocationsObservedSince(context.Background(), filter, minObservedAt)
}

func normalizeImageLocation(location model.ImageLocation) model.ImageLocation {
	location.ID = stripImageNUL(location.ID)
	location.TenantID = stripImageNUL(location.TenantID)
	location.AppID = stripImageNUL(location.AppID)
	location.ImageRef = stripImageNUL(location.ImageRef)
	location.Digest = stripImageNUL(location.Digest)
	location.SourceOperationID = stripImageNUL(location.SourceOperationID)
	location.NodeID = stripImageNUL(location.NodeID)
	location.RuntimeID = stripImageNUL(location.RuntimeID)
	location.ClusterNodeName = stripImageNUL(location.ClusterNodeName)
	location.CacheEndpoint = stripImageNUL(location.CacheEndpoint)
	location.Status = stripImageNUL(location.Status)
	location.LastError = stripImageNUL(location.LastError)
	location.TenantID = strings.TrimSpace(location.TenantID)
	location.AppID = strings.TrimSpace(location.AppID)
	location.ImageRef = strings.TrimSpace(location.ImageRef)
	location.Digest = normalizeImageDigest(location.Digest)
	if location.Digest == "" {
		location.Digest = imageDigestFromReference(location.ImageRef)
	}
	location.SourceOperationID = strings.TrimSpace(location.SourceOperationID)
	location.NodeID = strings.TrimSpace(location.NodeID)
	location.RuntimeID = strings.TrimSpace(location.RuntimeID)
	location.ClusterNodeName = strings.TrimSpace(location.ClusterNodeName)
	location.CacheEndpoint = strings.TrimRight(strings.TrimSpace(location.CacheEndpoint), "/")
	location.Status = normalizeImageLocationStatus(location.Status)
	location.LastError = strings.TrimSpace(location.LastError)
	if location.SizeBytes < 0 {
		location.SizeBytes = 0
	}
	return location
}

func normalizeImageLocationFilter(filter model.ImageLocationFilter) model.ImageLocationFilter {
	filter.TenantID = strings.TrimSpace(filter.TenantID)
	filter.AppID = strings.TrimSpace(filter.AppID)
	filter.ImageRef = strings.TrimSpace(filter.ImageRef)
	filter.Digest = normalizeImageDigest(filter.Digest)
	filter.Status = normalizeImageLocationStatus(filter.Status)
	filter.NodeID = strings.TrimSpace(filter.NodeID)
	filter.RuntimeID = strings.TrimSpace(filter.RuntimeID)
	filter.ClusterNodeName = strings.TrimSpace(filter.ClusterNodeName)
	filter.AppIDs = sortedTrimmedStringKeys(trimmedStringSet(filter.AppIDs))
	return filter
}

func normalizeImageLocationStatus(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", model.ImageLocationStatusPresent:
		return model.ImageLocationStatusPresent
	case model.ImageLocationStatusMissing:
		return model.ImageLocationStatusMissing
	case model.ImageLocationStatusPulling:
		return model.ImageLocationStatusPulling
	case model.ImageLocationStatusFailed:
		return model.ImageLocationStatusFailed
	default:
		return ""
	}
}

func normalizeImageDigest(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if strings.HasPrefix(raw, "sha256:") {
		return raw
	}
	if strings.HasPrefix(raw, "@sha256:") {
		return strings.TrimPrefix(raw, "@")
	}
	return raw
}

func (s *Store) ListImageLocationsContext(ctx context.Context, filter model.ImageLocationFilter) ([]model.ImageLocation, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.pgListImageLocationsContext(ctx, normalizeImageLocationFilter(filter))
}

func (s *Store) pgListImageLocationsContext(ctx context.Context, filter model.ImageLocationFilter) ([]model.ImageLocation, error) {
	return s.pgListImageLocationsObservedSince(ctx, filter, time.Time{})
}

func (s *Store) pgListImageLocationsObservedSince(ctx context.Context, filter model.ImageLocationFilter, minObservedAt time.Time) ([]model.ImageLocation, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	clauses := []string{}
	args := []any{}
	if !filter.PlatformAdmin {
		args = append(args, strings.TrimSpace(filter.TenantID))
		clauses = append(clauses, fmt.Sprintf("tenant_id = $%d", len(args)))
	}
	if filter.AppID != "" {
		args = append(args, filter.AppID)
		clauses = append(clauses, fmt.Sprintf("app_id = $%d", len(args)))
	}
	if len(filter.AppIDs) > 0 {
		placeholders := sqlPlaceholderList(len(args)+1, len(filter.AppIDs))
		for _, appID := range filter.AppIDs {
			args = append(args, appID)
		}
		clauses = append(clauses, "app_id IN ("+placeholders+")")
	}
	if filter.ImageRef != "" {
		args = append(args, filter.ImageRef)
		clauses = append(clauses, fmt.Sprintf("image_ref = $%d", len(args)))
	}
	if filter.Digest != "" {
		args = append(args, filter.Digest)
		clauses = append(clauses, fmt.Sprintf("digest = $%d", len(args)))
	}
	if filter.Status != "" {
		args = append(args, filter.Status)
		clauses = append(clauses, fmt.Sprintf("status = $%d", len(args)))
	}
	if filter.NodeID != "" {
		args = append(args, filter.NodeID)
		clauses = append(clauses, fmt.Sprintf("node_id = $%d", len(args)))
	}
	if filter.RuntimeID != "" {
		args = append(args, filter.RuntimeID)
		clauses = append(clauses, fmt.Sprintf("runtime_id = $%d", len(args)))
	}
	if filter.ClusterNodeName != "" {
		args = append(args, filter.ClusterNodeName)
		clauses = append(clauses, fmt.Sprintf("cluster_node_name = $%d", len(args)))
	}
	if !minObservedAt.IsZero() {
		args = append(args, minObservedAt.UTC())
		clauses = append(clauses, fmt.Sprintf("COALESCE(last_seen_at, updated_at) >= $%d", len(args)))
	}

	query := `
SELECT id, tenant_id, app_id, image_ref, digest, source_operation_id, node_id, runtime_id, cluster_node_name, cache_endpoint, status, last_seen_at, size_bytes, last_error, created_at, updated_at
FROM fugue_image_locations`
	if len(clauses) > 0 {
		query += " WHERE " + strings.Join(clauses, " AND ")
	}
	query += " ORDER BY COALESCE(last_seen_at, updated_at) DESC, updated_at DESC"
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer rows.Close()
	return scanImageLocationRows(rows)
}

func scanImageLocationRows(rows *sql.Rows) ([]model.ImageLocation, error) {
	out := []model.ImageLocation{}
	for rows.Next() {
		location, err := scanImageLocation(rows)
		if err != nil {
			return nil, mapDBErr(err)
		}
		out = append(out, location)
	}
	if err := rows.Err(); err != nil {
		return nil, mapDBErr(err)
	}
	return out, nil
}

func scanImageLocation(scanner sqlScanner) (model.ImageLocation, error) {
	var location model.ImageLocation
	var tenantID sql.NullString
	var lastSeenAt sql.NullTime
	if err := scanner.Scan(
		&location.ID,
		&tenantID,
		&location.AppID,
		&location.ImageRef,
		&location.Digest,
		&location.SourceOperationID,
		&location.NodeID,
		&location.RuntimeID,
		&location.ClusterNodeName,
		&location.CacheEndpoint,
		&location.Status,
		&lastSeenAt,
		&location.SizeBytes,
		&location.LastError,
		&location.CreatedAt,
		&location.UpdatedAt,
	); err != nil {
		return model.ImageLocation{}, err
	}
	location.TenantID = tenantID.String
	if lastSeenAt.Valid {
		location.LastSeenAt = &lastSeenAt.Time
	}
	return location, nil
}
