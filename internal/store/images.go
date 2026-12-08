package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"fugue/internal/model"
	"strings"
	"time"
)

func (s *Store) UpsertImage(image model.Image) (model.Image, error) {
	image = normalizeImage(image)
	if image.ImageRef == "" && image.CanonicalDigest == "" {
		return model.Image{}, ErrInvalidInput
	}
	if image.LifecycleState == "" {
		return model.Image{}, ErrInvalidInput
	}
	if err := validateAvailableImage(image); err != nil {
		return model.Image{}, err
	}
	return withTxValue(s, 10*time.Second, func(ctx context.Context, tx *sql.Tx) (model.Image, error) {
		now := time.Now().UTC()
		existing, err := scanImage(tx.QueryRowContext(ctx, `
SELECT `+imageColumns()+`
FROM fugue_images
WHERE ($1 <> '' AND id = $1)
   OR ($1 = '' AND COALESCE(tenant_id, '') = COALESCE($2::text, '') AND image_ref = $3 AND canonical_digest = $4)
FOR UPDATE
`, image.ID, nullIfEmpty(image.TenantID), image.ImageRef, image.CanonicalDigest))
		if err == nil {
			if image.TenantID == "" {
				image.TenantID = existing.TenantID
			}
			if image.AppID == "" {
				image.AppID = existing.AppID
			}
			if image.SourceOperationID == "" {
				image.SourceOperationID = existing.SourceOperationID
			}
			image.ID = existing.ID
			image.CreatedAt = existing.CreatedAt
			image.UpdatedAt = now
			updated, updateErr := scanImage(tx.QueryRowContext(ctx, `
UPDATE fugue_images
SET tenant_id = $2,
	app_id = $3,
	image_ref = $4,
	canonical_digest = $5,
	media_type = $6,
	manifest_json = $7,
	manifest_size_bytes = $8,
	blob_bytes = $9,
	source_operation_id = $10,
	lifecycle_state = $11,
	required_replica_count = $12,
	min_available_replica_count = $13,
	updated_at = $14
WHERE id = $1
RETURNING `+imageColumns(), image.ID, nullIfEmpty(image.TenantID), image.AppID, image.ImageRef, image.CanonicalDigest, image.MediaType, image.ManifestJSON, image.ManifestSizeBytes, image.BlobBytes, image.SourceOperationID, image.LifecycleState, image.RequiredReplicaCount, image.MinAvailableReplicaCount, image.UpdatedAt))
			if updateErr != nil {
				return model.Image{}, mapDBErr(updateErr)
			}
			if err := tx.Commit(); err != nil {
				return model.Image{}, mapDBErr(err)
			}
			return updated, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return model.Image{}, mapDBErr(err)
		}
		image.ID = firstNonEmptyImageString(image.ID, model.NewID("img"))
		image.CreatedAt = now
		image.UpdatedAt = now
		inserted, err := scanImage(tx.QueryRowContext(ctx, `
INSERT INTO fugue_images (
	id, tenant_id, app_id, image_ref, canonical_digest, media_type, manifest_json,
	manifest_size_bytes, blob_bytes, source_operation_id, lifecycle_state,
	required_replica_count, min_available_replica_count, created_at, updated_at
) VALUES (
	$1, $2, $3, $4, $5, $6, $7,
	$8, $9, $10, $11,
	$12, $13, $14, $15
)
RETURNING `+imageColumns(), image.ID, nullIfEmpty(image.TenantID), image.AppID, image.ImageRef, image.CanonicalDigest, image.MediaType, image.ManifestJSON, image.ManifestSizeBytes, image.BlobBytes, image.SourceOperationID, image.LifecycleState, image.RequiredReplicaCount, image.MinAvailableReplicaCount, image.CreatedAt, image.UpdatedAt))
		if err != nil {
			return model.Image{}, mapDBErr(err)
		}
		return inserted, nil
	})
}

func (s *Store) DemoteLegacyImageIfAvailableCanonicalPeer(
	legacyID,
	tenantID,
	imageRef,
	canonicalDigest string,
) (model.Image, error) {
	legacyID = strings.TrimSpace(legacyID)
	tenantID = strings.TrimSpace(tenantID)
	imageRef = strings.TrimSpace(imageRef)
	canonicalDigest = CanonicalImageDigest(canonicalDigest)
	if legacyID == "" || imageRef == "" || canonicalDigest == "" {
		return model.Image{}, ErrInvalidInput
	}
	return withTxValue(s, 10*time.Second, func(ctx context.Context, tx *sql.Tx) (model.Image, error) {
		var peerID string
		if err := tx.QueryRowContext(ctx, `
SELECT id
FROM fugue_images
WHERE id <> $1
  AND COALESCE(tenant_id, '') = COALESCE($2::text, '')
  AND image_ref = $3
  AND canonical_digest = $4
  AND LOWER(BTRIM(lifecycle_state)) = $5
ORDER BY id
LIMIT 1
FOR SHARE
`, legacyID, nullIfEmpty(tenantID), imageRef, canonicalDigest, model.ImageLifecycleAvailable).Scan(&peerID); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return model.Image{}, ErrConflict
			}
			return model.Image{}, mapDBErr(err)
		}
		if strings.TrimSpace(peerID) == "" {
			return model.Image{}, ErrConflict
		}
		updated, err := scanImage(tx.QueryRowContext(ctx, `
UPDATE fugue_images
SET lifecycle_state = $5,
	updated_at = $6
WHERE id = $1
  AND COALESCE(tenant_id, '') = COALESCE($2::text, '')
  AND image_ref = $3
  AND COALESCE(canonical_digest, '') = ''
  AND LOWER(BTRIM(lifecycle_state)) = $4
RETURNING `+imageColumns(), legacyID, nullIfEmpty(tenantID), imageRef, model.ImageLifecycleAvailable, model.ImageLifecycleLost, time.Now().UTC()))
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return model.Image{}, ErrConflict
			}
			return model.Image{}, mapDBErr(err)
		}
		return updated, nil
	})
}

func (s *Store) GetImage(id, tenantID string, platformAdmin bool) (model.Image, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return model.Image{}, ErrInvalidInput
	}
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.Image, error) {
		args := []any{strings.TrimSpace(id)}
		query := `SELECT ` + imageColumns() + ` FROM fugue_images WHERE id = $1`
		if !platformAdmin {
			args = append(args, strings.TrimSpace(tenantID))
			query += fmt.Sprintf(" AND tenant_id = $%d", len(args))
		}
		image, err := scanImage(s.db.QueryRowContext(ctx, query, args...))
		if err != nil {
			return model.Image{}, mapDBErr(err)
		}
		return image, nil
	})
}

func (s *Store) ListImages(filter model.ImageFilter) ([]model.Image, error) {
	filter = normalizeImageFilter(filter)
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) ([]model.Image, error) {
		clauses, args := imageFilterClauses(filter)
		if filter.ProjectID != "" {
			args = append(args, filter.ProjectID)
			clauses = append(clauses, fmt.Sprintf("EXISTS (SELECT 1 FROM fugue_apps a WHERE a.id=fugue_images.app_id AND a.project_id=$%d)", len(args)))
		}
		query := `SELECT ` + imageColumns() + ` FROM fugue_images`
		if len(clauses) > 0 {
			query += " WHERE " + strings.Join(clauses, " AND ")
		}
		query += " ORDER BY updated_at DESC"
		return queryList(ctx, s.db, scanImage, query, args...)
	})
}

func (s *Store) UpsertImageAlias(alias model.ImageAlias) (model.ImageAlias, error) {
	alias = normalizeImageAlias(alias)
	if alias.ImageID == "" || alias.AliasRef == "" {
		return model.ImageAlias{}, ErrInvalidInput
	}
	return withTxValue(s, 10*time.Second, func(ctx context.Context, tx *sql.Tx) (model.ImageAlias, error) {
		now := time.Now().UTC()
		existing, err := scanImageAlias(tx.QueryRowContext(ctx, `
SELECT `+imageAliasColumns()+`
FROM fugue_image_aliases
WHERE ($1 <> '' AND id = $1) OR ($1 = '' AND image_id = $2 AND alias_ref = $3)
FOR UPDATE
`, alias.ID, alias.ImageID, alias.AliasRef))
		if err == nil {
			alias.ID = existing.ID
			alias.CreatedAt = existing.CreatedAt
			if alias.TenantID == "" {
				alias.TenantID = existing.TenantID
			}
			alias.UpdatedAt = now
			updated, updateErr := scanImageAlias(tx.QueryRowContext(ctx, `
UPDATE fugue_image_aliases
SET image_id = $2, tenant_id = $3, alias_ref = $4, digest = $5, updated_at = $6
WHERE id = $1
RETURNING `+imageAliasColumns(), alias.ID, alias.ImageID, nullIfEmpty(alias.TenantID), alias.AliasRef, alias.Digest, alias.UpdatedAt))
			if updateErr != nil {
				return model.ImageAlias{}, mapDBErr(updateErr)
			}
			if err := tx.Commit(); err != nil {
				return model.ImageAlias{}, mapDBErr(err)
			}
			return updated, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return model.ImageAlias{}, mapDBErr(err)
		}
		alias.ID = firstNonEmptyImageString(alias.ID, model.NewID("imgalias"))
		alias.CreatedAt = now
		alias.UpdatedAt = now
		inserted, err := scanImageAlias(tx.QueryRowContext(ctx, `
INSERT INTO fugue_image_aliases (id, image_id, tenant_id, alias_ref, digest, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7)
RETURNING `+imageAliasColumns(), alias.ID, alias.ImageID, nullIfEmpty(alias.TenantID), alias.AliasRef, alias.Digest, alias.CreatedAt, alias.UpdatedAt))
		if err != nil {
			return model.ImageAlias{}, mapDBErr(err)
		}
		return inserted, nil
	})
}

func (s *Store) ListImageAliases(filter model.ImageAliasFilter) ([]model.ImageAlias, error) {
	filter = normalizeImageAliasFilter(filter)
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) ([]model.ImageAlias, error) {
		clauses := []string{}
		args := []any{}
		if !filter.PlatformAdmin {
			args = append(args, strings.TrimSpace(filter.TenantID))
			clauses = append(clauses, fmt.Sprintf("tenant_id = $%d", len(args)))
		}
		if filter.ImageID != "" {
			args = append(args, filter.ImageID)
			clauses = append(clauses, fmt.Sprintf("image_id = $%d", len(args)))
		}
		if filter.AliasRef != "" {
			args = append(args, filter.AliasRef)
			clauses = append(clauses, fmt.Sprintf("alias_ref = $%d", len(args)))
		}
		if filter.Digest != "" {
			args = append(args, filter.Digest)
			clauses = append(clauses, fmt.Sprintf("digest = $%d", len(args)))
		}
		query := `SELECT ` + imageAliasColumns() + ` FROM fugue_image_aliases`
		if len(clauses) > 0 {
			query += " WHERE " + strings.Join(clauses, " AND ")
		}
		query += " ORDER BY updated_at DESC"
		return queryList(ctx, s.db, scanImageAlias, query, args...)
	})
}

func (s *Store) UpsertImageReplica(replica model.ImageReplica) (model.ImageReplica, error) {
	rawReplicaDigest := strings.TrimSpace(replica.Digest)
	replica = normalizeImageReplica(replica)
	if replica.ImageID == "" || replica.Status == "" {
		return model.ImageReplica{}, ErrInvalidInput
	}
	if replica.Status == model.ImageReplicaStatusPresent {
		image, err := s.GetImage(replica.ImageID, "", true)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return model.ImageReplica{}, err
		}
		if err == nil {
			wantDigest := CanonicalImageDigest(image.CanonicalDigest)
			gotDigest := CanonicalImageDigest(replica.Digest)
			if wantDigest == "" {
				return model.ImageReplica{}, errors.Join(ErrInvalidInput, ErrCanonicalDigestRequired)
			}
			if rawReplicaDigest != "" && gotDigest == "" {
				return model.ImageReplica{}, errors.Join(ErrInvalidInput, ErrCanonicalDigestRequired)
			}
			if gotDigest == "" {
				replica.Digest = wantDigest
			} else if wantDigest != "" && gotDigest != wantDigest {
				return model.ImageReplica{}, errors.Join(ErrInvalidInput, ErrImageDigestMismatch)
			}
		}
	}
	if err := validatePresentImageReplica(replica); err != nil {
		return model.ImageReplica{}, err
	}
	return withTxValue(s, 10*time.Second, func(ctx context.Context, tx *sql.Tx) (model.ImageReplica, error) {
		now := time.Now().UTC()
		existing, err := scanImageReplica(tx.QueryRowContext(ctx, `
SELECT `+imageReplicaColumns()+`
FROM fugue_image_replicas
WHERE ($1 <> '' AND id = $1)
   OR ($1 = '' AND image_id = $2 AND node_id = $3 AND runtime_id = $4 AND cluster_node_name = $5)
FOR UPDATE
`, replica.ID, replica.ImageID, replica.NodeID, replica.RuntimeID, replica.ClusterNodeName))
		if err == nil {
			replica.ID = existing.ID
			replica.CreatedAt = existing.CreatedAt
			if replica.TenantID == "" {
				replica.TenantID = existing.TenantID
			}
			if replica.AppID == "" {
				replica.AppID = existing.AppID
			}
			if replica.Digest == "" {
				replica.Digest = existing.Digest
			}
			if replica.CacheEndpoint == "" {
				replica.CacheEndpoint = existing.CacheEndpoint
			}
			replica.UpdatedAt = now
			updated, updateErr := scanImageReplica(tx.QueryRowContext(ctx, `
UPDATE fugue_image_replicas
SET image_id = $2, tenant_id = $3, app_id = $4, digest = $5, node_id = $6,
	runtime_id = $7, cluster_node_name = $8, cache_endpoint = $9,
	failure_domain = $10, status = $11, source_replica_id = $12,
	last_verified_at = $13, lease_expires_at = $14, size_bytes = $15,
	last_error = $16, updated_at = $17
WHERE id = $1
RETURNING `+imageReplicaColumns(), replica.ID, replica.ImageID, nullIfEmpty(replica.TenantID), replica.AppID, replica.Digest, replica.NodeID, replica.RuntimeID, replica.ClusterNodeName, replica.CacheEndpoint, replica.FailureDomain, replica.Status, replica.SourceReplicaID, replica.LastVerifiedAt, replica.LeaseExpiresAt, replica.SizeBytes, replica.LastError, replica.UpdatedAt))
			if updateErr != nil {
				return model.ImageReplica{}, mapDBErr(updateErr)
			}
			if err := tx.Commit(); err != nil {
				return model.ImageReplica{}, mapDBErr(err)
			}
			return updated, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return model.ImageReplica{}, mapDBErr(err)
		}
		replica.ID = firstNonEmptyImageString(replica.ID, model.NewID("imgrep"))
		replica.CreatedAt = now
		replica.UpdatedAt = now
		inserted, err := scanImageReplica(tx.QueryRowContext(ctx, `
INSERT INTO fugue_image_replicas (
	id, image_id, tenant_id, app_id, digest, node_id, runtime_id,
	cluster_node_name, cache_endpoint, failure_domain, status,
	source_replica_id, last_verified_at, lease_expires_at, size_bytes,
	last_error, created_at, updated_at
) VALUES (
	$1, $2, $3, $4, $5, $6, $7,
	$8, $9, $10, $11,
	$12, $13, $14, $15,
	$16, $17, $18
)
RETURNING `+imageReplicaColumns(), replica.ID, replica.ImageID, nullIfEmpty(replica.TenantID), replica.AppID, replica.Digest, replica.NodeID, replica.RuntimeID, replica.ClusterNodeName, replica.CacheEndpoint, replica.FailureDomain, replica.Status, replica.SourceReplicaID, replica.LastVerifiedAt, replica.LeaseExpiresAt, replica.SizeBytes, replica.LastError, replica.CreatedAt, replica.UpdatedAt))
		if err != nil {
			return model.ImageReplica{}, mapDBErr(err)
		}
		return inserted, nil
	})
}

func (s *Store) ListImageReplicas(filter model.ImageReplicaFilter) ([]model.ImageReplica, error) {
	filter = normalizeImageReplicaFilter(filter)
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) ([]model.ImageReplica, error) {
		clauses, args := imageReplicaFilterClauses(filter)
		query := `SELECT ` + imageReplicaColumns() + ` FROM fugue_image_replicas`
		if len(clauses) > 0 {
			query += " WHERE " + strings.Join(clauses, " AND ")
		}
		query += " ORDER BY COALESCE(last_verified_at, updated_at) DESC, updated_at DESC"
		return queryList(ctx, s.db, scanImageReplica, query, args...)
	})
}

// MarkStaleImageReplicas expires leased replicas only after their lease ends.
// The cutoff remains a compatibility fallback for historical replicas that do
// not have lease metadata.
func (s *Store) MarkStaleImageReplicas(now, unleasedCutoff time.Time) (int, error) {
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (int, error) {
		res, err := s.db.ExecContext(ctx, `
UPDATE fugue_image_replicas
SET status = $1, updated_at = $2
WHERE status = $3
  AND (
    (lease_expires_at IS NOT NULL AND lease_expires_at < $4)
    OR (
      lease_expires_at IS NULL
      AND COALESCE(last_verified_at, updated_at) < $5
    )
  )
`, model.ImageReplicaStatusStale, now.UTC(), model.ImageReplicaStatusPresent, now.UTC(), unleasedCutoff.UTC())
		if err != nil {
			return 0, mapDBErr(err)
		}
		count, _ := res.RowsAffected()
		return int(count), nil
	})
}

func (s *Store) UpsertImagePin(pin model.ImagePin) (model.ImagePin, error) {
	pin = normalizeImagePin(pin)
	if pin.ImageID == "" || pin.Reason == "" {
		return model.ImagePin{}, ErrInvalidInput
	}
	return withTxValue(s, 10*time.Second, func(ctx context.Context, tx *sql.Tx) (model.ImagePin, error) {
		now := time.Now().UTC()
		existing, err := scanImagePin(tx.QueryRowContext(ctx, `
SELECT `+imagePinColumns()+`
FROM fugue_image_pins
WHERE ($1 <> '' AND id = $1)
   OR ($1 = '' AND image_id = $2 AND app_id = $3 AND operation_id = $4 AND reason = $5)
FOR UPDATE
`, pin.ID, pin.ImageID, pin.AppID, pin.OperationID, pin.Reason))
		if err == nil {
			pin.ID = existing.ID
			pin.CreatedAt = existing.CreatedAt
			if pin.TenantID == "" {
				pin.TenantID = existing.TenantID
			}
			if pin.AppID == "" {
				pin.AppID = existing.AppID
			}
			pin.UpdatedAt = now
			updated, updateErr := scanImagePin(tx.QueryRowContext(ctx, `
UPDATE fugue_image_pins
SET image_id = $2, tenant_id = $3, app_id = $4, operation_id = $5,
	reason = $6, min_replicas = $7, expires_at = $8, updated_at = $9
WHERE id = $1
RETURNING `+imagePinColumns(), pin.ID, pin.ImageID, nullIfEmpty(pin.TenantID), pin.AppID, pin.OperationID, pin.Reason, pin.MinReplicas, pin.ExpiresAt, pin.UpdatedAt))
			if updateErr != nil {
				return model.ImagePin{}, mapDBErr(updateErr)
			}
			if err := tx.Commit(); err != nil {
				return model.ImagePin{}, mapDBErr(err)
			}
			return updated, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return model.ImagePin{}, mapDBErr(err)
		}
		pin.ID = firstNonEmptyImageString(pin.ID, model.NewID("imgpin"))
		pin.CreatedAt = now
		pin.UpdatedAt = now
		inserted, err := scanImagePin(tx.QueryRowContext(ctx, `
INSERT INTO fugue_image_pins (
	id, image_id, tenant_id, app_id, operation_id, reason, min_replicas,
	expires_at, created_at, updated_at
) VALUES (
	$1, $2, $3, $4, $5, $6, $7,
	$8, $9, $10
)
RETURNING `+imagePinColumns(), pin.ID, pin.ImageID, nullIfEmpty(pin.TenantID), pin.AppID, pin.OperationID, pin.Reason, pin.MinReplicas, pin.ExpiresAt, pin.CreatedAt, pin.UpdatedAt))
		if err != nil {
			return model.ImagePin{}, mapDBErr(err)
		}
		return inserted, nil
	})
}

func (s *Store) DeleteImagePin(id, tenantID string, platformAdmin bool) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return ErrInvalidInput
	}
	return s.withTimeout(10*time.Second, func(ctx context.Context) error {
		args := []any{strings.TrimSpace(id)}
		query := `DELETE FROM fugue_image_pins WHERE id = $1`
		if !platformAdmin {
			args = append(args, strings.TrimSpace(tenantID))
			query += fmt.Sprintf(" AND tenant_id = $%d", len(args))
		}
		res, err := s.db.ExecContext(ctx, query, args...)
		if err != nil {
			return mapDBErr(err)
		}
		if count, _ := res.RowsAffected(); count == 0 {
			return ErrNotFound
		}
		return nil
	})
}

func (s *Store) ListImagePins(filter model.ImagePinFilter) ([]model.ImagePin, error) {
	filter = normalizeImagePinFilter(filter)
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) ([]model.ImagePin, error) {
		clauses := []string{}
		args := []any{}
		if !filter.PlatformAdmin {
			args = append(args, strings.TrimSpace(filter.TenantID))
			clauses = append(clauses, fmt.Sprintf("tenant_id = $%d", len(args)))
		}
		if filter.ImageID != "" {
			args = append(args, filter.ImageID)
			clauses = append(clauses, fmt.Sprintf("image_id = $%d", len(args)))
		}
		if filter.AppID != "" {
			args = append(args, filter.AppID)
			clauses = append(clauses, fmt.Sprintf("app_id = $%d", len(args)))
		}
		if filter.OperationID != "" {
			args = append(args, filter.OperationID)
			clauses = append(clauses, fmt.Sprintf("operation_id = $%d", len(args)))
		}
		if filter.Reason != "" {
			args = append(args, filter.Reason)
			clauses = append(clauses, fmt.Sprintf("reason = $%d", len(args)))
		}
		query := `SELECT ` + imagePinColumns() + ` FROM fugue_image_pins`
		if len(clauses) > 0 {
			query += " WHERE " + strings.Join(clauses, " AND ")
		}
		query += " ORDER BY updated_at DESC"
		return queryList(ctx, s.db, scanImagePin, query, args...)
	})
}

func (s *Store) UpsertImageReplicationTask(task model.ImageReplicationTask) (model.ImageReplicationTask, error) {
	task = normalizeImageReplicationTask(task)
	if task.ImageID == "" || task.Status == "" || task.Priority == "" {
		return model.ImageReplicationTask{}, ErrInvalidInput
	}
	return withTxValue(s, 10*time.Second, func(ctx context.Context, tx *sql.Tx) (model.ImageReplicationTask, error) {
		// Serialize the read-then-upsert identity check across controller replicas.
		// Without this transaction-scoped lock, concurrent schedulers can both see
		// no active task and insert duplicate replication work.
		identity, err := imageReplicationTaskAdvisoryLockIdentity(task)
		if err != nil {
			return model.ImageReplicationTask{}, err
		}
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, identity); err != nil {
			return model.ImageReplicationTask{}, mapDBErr(err)
		}
		now := time.Now().UTC()
		existing, err := scanImageReplicationTask(tx.QueryRowContext(ctx, `
SELECT `+imageReplicationTaskColumns()+`
FROM fugue_image_replication_tasks
WHERE ($1 <> '' AND id = $1)
   OR ($1 = '' AND image_id = $2 AND source_replica_id = $3
       AND target_node_id = $4 AND target_runtime_id = $5
       AND target_cluster_node_name = $6 AND priority = $7
       AND status IN ($8, $9))
FOR UPDATE
`, task.ID, task.ImageID, task.SourceReplicaID, task.TargetNodeID, task.TargetRuntimeID, task.TargetClusterNodeName, task.Priority, model.ImageReplicationTaskStatusPending, model.ImageReplicationTaskStatusRunning))
		if err == nil {
			task.ID = existing.ID
			task.CreatedAt = existing.CreatedAt
			if task.TenantID == "" {
				task.TenantID = existing.TenantID
			}
			if task.AppID == "" {
				task.AppID = existing.AppID
			}
			task.UpdatedAt = now
			updated, updateErr := scanImageReplicationTask(tx.QueryRowContext(ctx, `
UPDATE fugue_image_replication_tasks
SET image_id = $2, tenant_id = $3, app_id = $4, source_replica_id = $5,
	source_cache_endpoint = $6, target_node_id = $7, target_runtime_id = $8,
	target_cluster_node_name = $9, priority = $10, status = $11,
	attempts = $12, last_error = $13, updated_at = $14,
	started_at = $15, completed_at = $16
WHERE id = $1
RETURNING `+imageReplicationTaskColumns(), task.ID, task.ImageID, nullIfEmpty(task.TenantID), task.AppID, task.SourceReplicaID, task.SourceCacheEndpoint, task.TargetNodeID, task.TargetRuntimeID, task.TargetClusterNodeName, task.Priority, task.Status, task.Attempts, task.LastError, task.UpdatedAt, task.StartedAt, task.CompletedAt))
			if updateErr != nil {
				return model.ImageReplicationTask{}, mapDBErr(updateErr)
			}
			if err := tx.Commit(); err != nil {
				return model.ImageReplicationTask{}, mapDBErr(err)
			}
			return updated, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return model.ImageReplicationTask{}, mapDBErr(err)
		}
		task.ID = firstNonEmptyImageString(task.ID, model.NewID("imgtask"))
		task.CreatedAt = now
		task.UpdatedAt = now
		inserted, err := scanImageReplicationTask(tx.QueryRowContext(ctx, `
INSERT INTO fugue_image_replication_tasks (
	id, image_id, tenant_id, app_id, source_replica_id, source_cache_endpoint,
	target_node_id, target_runtime_id, target_cluster_node_name, priority,
	status, attempts, last_error, created_at, updated_at, started_at,
	completed_at
) VALUES (
	$1, $2, $3, $4, $5, $6,
	$7, $8, $9, $10,
	$11, $12, $13, $14, $15, $16,
	$17
)
RETURNING `+imageReplicationTaskColumns(), task.ID, task.ImageID, nullIfEmpty(task.TenantID), task.AppID, task.SourceReplicaID, task.SourceCacheEndpoint, task.TargetNodeID, task.TargetRuntimeID, task.TargetClusterNodeName, task.Priority, task.Status, task.Attempts, task.LastError, task.CreatedAt, task.UpdatedAt, task.StartedAt, task.CompletedAt))
		if err != nil {
			return model.ImageReplicationTask{}, mapDBErr(err)
		}
		return inserted, nil
	})
}

func (s *Store) ListImageReplicationTasks(filter model.ImageReplicationTaskFilter) ([]model.ImageReplicationTask, error) {
	filter = normalizeImageReplicationTaskFilter(filter)
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) ([]model.ImageReplicationTask, error) {
		clauses := []string{}
		args := []any{}
		if filter.ProjectID != "" {
			args = append(args, filter.ProjectID)
			clauses = append(clauses, fmt.Sprintf("EXISTS (SELECT 1 FROM fugue_apps a WHERE a.id=fugue_image_replication_tasks.app_id AND a.project_id=$%d)", len(args)))
		}
		if !filter.PlatformAdmin {
			args = append(args, strings.TrimSpace(filter.TenantID))
			clauses = append(clauses, fmt.Sprintf("tenant_id = $%d", len(args)))
		}
		if filter.ImageID != "" {
			args = append(args, filter.ImageID)
			clauses = append(clauses, fmt.Sprintf("image_id = $%d", len(args)))
		}
		if filter.AppID != "" {
			args = append(args, filter.AppID)
			clauses = append(clauses, fmt.Sprintf("app_id = $%d", len(args)))
		}
		if filter.SourceReplicaID != "" {
			args = append(args, filter.SourceReplicaID)
			clauses = append(clauses, fmt.Sprintf("source_replica_id = $%d", len(args)))
		}
		if filter.TargetNodeID != "" {
			args = append(args, filter.TargetNodeID)
			clauses = append(clauses, fmt.Sprintf("target_node_id = $%d", len(args)))
		}
		if filter.TargetRuntimeID != "" {
			args = append(args, filter.TargetRuntimeID)
			clauses = append(clauses, fmt.Sprintf("target_runtime_id = $%d", len(args)))
		}
		if filter.TargetClusterNodeName != "" {
			args = append(args, filter.TargetClusterNodeName)
			clauses = append(clauses, fmt.Sprintf("target_cluster_node_name = $%d", len(args)))
		}
		if filter.Priority != "" {
			args = append(args, filter.Priority)
			clauses = append(clauses, fmt.Sprintf("priority = $%d", len(args)))
		}
		if filter.Status != "" {
			args = append(args, filter.Status)
			clauses = append(clauses, fmt.Sprintf("status = $%d", len(args)))
		}
		query := `SELECT ` + imageReplicationTaskColumns() + ` FROM fugue_image_replication_tasks`
		if len(clauses) > 0 {
			query += " WHERE " + strings.Join(clauses, " AND ")
		}
		query += " ORDER BY updated_at DESC"
		return queryList(ctx, s.db, scanImageReplicationTask, query, args...)
	})
}

func normalizeImage(image model.Image) model.Image {
	sanitizeImageMetadata(&image)
	rawLifecycle := strings.TrimSpace(image.LifecycleState)
	image.TenantID = strings.TrimSpace(image.TenantID)
	image.AppID = strings.TrimSpace(image.AppID)
	image.ImageRef = strings.TrimSpace(image.ImageRef)
	image.CanonicalDigest = normalizeImageDigest(image.CanonicalDigest)
	if image.CanonicalDigest == "" {
		image.CanonicalDigest = imageDigestFromReference(image.ImageRef)
	}
	image.MediaType = strings.TrimSpace(image.MediaType)
	image.ManifestJSON = strings.TrimSpace(image.ManifestJSON)
	image.SourceOperationID = strings.TrimSpace(image.SourceOperationID)
	image.LifecycleState = normalizeImageLifecycleState(image.LifecycleState)
	if rawLifecycle == "" {
		// An image without a verified content identity is still being imported
		// or repaired.  It must never silently enter Available merely because a
		// caller omitted the lifecycle field.
		if image.CanonicalDigest == "" {
			image.LifecycleState = model.ImageLifecycleImporting
		} else {
			image.LifecycleState = model.ImageLifecycleAvailable
		}
	}
	if image.ManifestSizeBytes < 0 {
		image.ManifestSizeBytes = 0
	}
	if image.BlobBytes < 0 {
		image.BlobBytes = 0
	}
	if image.RequiredReplicaCount < 0 {
		image.RequiredReplicaCount = 0
	}
	if image.MinAvailableReplicaCount < 0 {
		image.MinAvailableReplicaCount = 0
	}
	return image
}

func sanitizeImageMetadata(image *model.Image) {
	if image == nil {
		return
	}
	image.ID = stripImageNUL(image.ID)
	image.TenantID = stripImageNUL(image.TenantID)
	image.AppID = stripImageNUL(image.AppID)
	image.ImageRef = stripImageNUL(image.ImageRef)
	image.CanonicalDigest = stripImageNUL(image.CanonicalDigest)
	image.MediaType = stripImageNUL(image.MediaType)
	image.ManifestJSON = stripImageNUL(image.ManifestJSON)
	image.SourceOperationID = stripImageNUL(image.SourceOperationID)
	image.LifecycleState = stripImageNUL(image.LifecycleState)
}

func stripImageNUL(value string) string {
	return strings.ReplaceAll(value, "\x00", "")
}

func normalizeImageFilter(filter model.ImageFilter) model.ImageFilter {
	filter.TenantID = strings.TrimSpace(filter.TenantID)
	filter.AppID = strings.TrimSpace(filter.AppID)
	filter.ImageRef = strings.TrimSpace(filter.ImageRef)
	filter.CanonicalDigest = normalizeImageDigest(filter.CanonicalDigest)
	filter.LifecycleState = normalizeImageLifecycleStateFilter(filter.LifecycleState)
	filter.AppIDs = sortedTrimmedStringKeys(trimmedStringSet(filter.AppIDs))
	return filter
}

func normalizeImageLifecycleState(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", model.ImageLifecycleAvailable:
		return model.ImageLifecycleAvailable
	case model.ImageLifecycleImporting:
		return model.ImageLifecycleImporting
	case model.ImageLifecycleDeleting:
		return model.ImageLifecycleDeleting
	case model.ImageLifecycleDeleted:
		return model.ImageLifecycleDeleted
	case model.ImageLifecycleLost:
		return model.ImageLifecycleLost
	default:
		return ""
	}
}

func normalizeImageLifecycleStateFilter(raw string) string {
	if strings.TrimSpace(raw) == "" {
		return ""
	}
	return normalizeImageLifecycleState(raw)
}

func normalizeImageAlias(alias model.ImageAlias) model.ImageAlias {
	alias.ID = stripImageNUL(alias.ID)
	alias.ImageID = stripImageNUL(alias.ImageID)
	alias.TenantID = stripImageNUL(alias.TenantID)
	alias.AliasRef = stripImageNUL(alias.AliasRef)
	alias.Digest = stripImageNUL(alias.Digest)
	alias.ImageID = strings.TrimSpace(alias.ImageID)
	alias.TenantID = strings.TrimSpace(alias.TenantID)
	alias.AliasRef = strings.TrimSpace(alias.AliasRef)
	alias.Digest = normalizeImageDigest(alias.Digest)
	return alias
}

func normalizeImageAliasFilter(filter model.ImageAliasFilter) model.ImageAliasFilter {
	filter.ImageID = strings.TrimSpace(filter.ImageID)
	filter.TenantID = strings.TrimSpace(filter.TenantID)
	filter.AliasRef = strings.TrimSpace(filter.AliasRef)
	filter.Digest = normalizeImageDigest(filter.Digest)
	return filter
}

func normalizeImageReplica(replica model.ImageReplica) model.ImageReplica {
	replica.ID = stripImageNUL(replica.ID)
	replica.ImageID = stripImageNUL(replica.ImageID)
	replica.TenantID = stripImageNUL(replica.TenantID)
	replica.AppID = stripImageNUL(replica.AppID)
	replica.Digest = stripImageNUL(replica.Digest)
	replica.NodeID = stripImageNUL(replica.NodeID)
	replica.RuntimeID = stripImageNUL(replica.RuntimeID)
	replica.ClusterNodeName = stripImageNUL(replica.ClusterNodeName)
	replica.CacheEndpoint = stripImageNUL(replica.CacheEndpoint)
	replica.FailureDomain = stripImageNUL(replica.FailureDomain)
	replica.Status = stripImageNUL(replica.Status)
	replica.SourceReplicaID = stripImageNUL(replica.SourceReplicaID)
	replica.LastError = stripImageNUL(replica.LastError)
	replica.ImageID = strings.TrimSpace(replica.ImageID)
	replica.TenantID = strings.TrimSpace(replica.TenantID)
	replica.AppID = strings.TrimSpace(replica.AppID)
	replica.Digest = normalizeImageDigest(replica.Digest)
	replica.NodeID = strings.TrimSpace(replica.NodeID)
	replica.RuntimeID = strings.TrimSpace(replica.RuntimeID)
	replica.ClusterNodeName = strings.TrimSpace(replica.ClusterNodeName)
	replica.CacheEndpoint = strings.TrimRight(strings.TrimSpace(replica.CacheEndpoint), "/")
	replica.FailureDomain = strings.TrimSpace(replica.FailureDomain)
	replica.Status = normalizeImageReplicaStatus(replica.Status)
	if replica.Status == "" {
		replica.Status = model.ImageReplicaStatusPresent
	}
	replica.SourceReplicaID = strings.TrimSpace(replica.SourceReplicaID)
	replica.LastError = strings.TrimSpace(replica.LastError)
	if replica.SizeBytes < 0 {
		replica.SizeBytes = 0
	}
	return replica
}

func normalizeImageReplicaFilter(filter model.ImageReplicaFilter) model.ImageReplicaFilter {
	filter.ImageID = strings.TrimSpace(filter.ImageID)
	filter.TenantID = strings.TrimSpace(filter.TenantID)
	filter.AppID = strings.TrimSpace(filter.AppID)
	filter.Digest = normalizeImageDigest(filter.Digest)
	filter.NodeID = strings.TrimSpace(filter.NodeID)
	filter.RuntimeID = strings.TrimSpace(filter.RuntimeID)
	filter.ClusterNodeName = strings.TrimSpace(filter.ClusterNodeName)
	filter.Status = normalizeImageReplicaStatusFilter(filter.Status)
	return filter
}

func normalizeImageReplicaStatus(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", model.ImageReplicaStatusPresent:
		return model.ImageReplicaStatusPresent
	case model.ImageReplicaStatusPlanned:
		return model.ImageReplicaStatusPlanned
	case model.ImageReplicaStatusCopying:
		return model.ImageReplicaStatusCopying
	case model.ImageReplicaStatusVerifying:
		return model.ImageReplicaStatusVerifying
	case model.ImageReplicaStatusStale:
		return model.ImageReplicaStatusStale
	case model.ImageReplicaStatusDraining:
		return model.ImageReplicaStatusDraining
	case model.ImageReplicaStatusDeleting:
		return model.ImageReplicaStatusDeleting
	case model.ImageReplicaStatusMissing:
		return model.ImageReplicaStatusMissing
	case model.ImageReplicaStatusFailed:
		return model.ImageReplicaStatusFailed
	default:
		return ""
	}
}

func normalizeImageReplicaStatusFilter(raw string) string {
	if strings.TrimSpace(raw) == "" {
		return ""
	}
	return normalizeImageReplicaStatus(raw)
}

func normalizeImagePin(pin model.ImagePin) model.ImagePin {
	pin.ID = stripImageNUL(pin.ID)
	pin.ImageID = stripImageNUL(pin.ImageID)
	pin.TenantID = stripImageNUL(pin.TenantID)
	pin.AppID = stripImageNUL(pin.AppID)
	pin.OperationID = stripImageNUL(pin.OperationID)
	pin.Reason = stripImageNUL(pin.Reason)
	pin.ImageID = strings.TrimSpace(pin.ImageID)
	pin.TenantID = strings.TrimSpace(pin.TenantID)
	pin.AppID = strings.TrimSpace(pin.AppID)
	pin.OperationID = strings.TrimSpace(pin.OperationID)
	pin.Reason = normalizeImagePinReason(pin.Reason)
	if pin.Reason == "" {
		pin.Reason = model.ImagePinReasonUserPin
	}
	if pin.MinReplicas < 0 {
		pin.MinReplicas = 0
	}
	return pin
}

func normalizeImagePinFilter(filter model.ImagePinFilter) model.ImagePinFilter {
	filter.ImageID = strings.TrimSpace(filter.ImageID)
	filter.TenantID = strings.TrimSpace(filter.TenantID)
	filter.AppID = strings.TrimSpace(filter.AppID)
	filter.OperationID = strings.TrimSpace(filter.OperationID)
	filter.Reason = normalizeImagePinReasonFilter(filter.Reason)
	return filter
}

func normalizeImagePinReason(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", model.ImagePinReasonUserPin:
		return model.ImagePinReasonUserPin
	case model.ImagePinReasonCurrentDeploy:
		return model.ImagePinReasonCurrentDeploy
	case model.ImagePinReasonRollbackWindow:
		return model.ImagePinReasonRollbackWindow
	case model.ImagePinReasonImportResult:
		return model.ImagePinReasonImportResult
	case model.ImagePinReasonRetention:
		return model.ImagePinReasonRetention
	case model.ImagePinReasonReplicationSeed:
		return model.ImagePinReasonReplicationSeed
	default:
		return ""
	}
}

func normalizeImagePinReasonFilter(raw string) string {
	if strings.TrimSpace(raw) == "" {
		return ""
	}
	return normalizeImagePinReason(raw)
}

func normalizeImageReplicationTask(task model.ImageReplicationTask) model.ImageReplicationTask {
	task.ID = stripImageNUL(task.ID)
	task.ImageID = stripImageNUL(task.ImageID)
	task.TenantID = stripImageNUL(task.TenantID)
	task.AppID = stripImageNUL(task.AppID)
	task.SourceReplicaID = stripImageNUL(task.SourceReplicaID)
	task.SourceCacheEndpoint = stripImageNUL(task.SourceCacheEndpoint)
	task.TargetNodeID = stripImageNUL(task.TargetNodeID)
	task.TargetRuntimeID = stripImageNUL(task.TargetRuntimeID)
	task.TargetClusterNodeName = stripImageNUL(task.TargetClusterNodeName)
	task.Priority = stripImageNUL(task.Priority)
	task.Status = stripImageNUL(task.Status)
	task.LastError = stripImageNUL(task.LastError)
	task.ImageID = strings.TrimSpace(task.ImageID)
	task.TenantID = strings.TrimSpace(task.TenantID)
	task.AppID = strings.TrimSpace(task.AppID)
	task.SourceReplicaID = strings.TrimSpace(task.SourceReplicaID)
	task.SourceCacheEndpoint = strings.TrimRight(strings.TrimSpace(task.SourceCacheEndpoint), "/")
	task.TargetNodeID = strings.TrimSpace(task.TargetNodeID)
	task.TargetRuntimeID = strings.TrimSpace(task.TargetRuntimeID)
	task.TargetClusterNodeName = strings.TrimSpace(task.TargetClusterNodeName)
	task.Priority = normalizeImageReplicationPriority(task.Priority)
	if task.Priority == "" {
		task.Priority = model.ImageReplicationPriorityRepair
	}
	task.Status = normalizeImageReplicationTaskStatus(task.Status)
	if task.Status == "" {
		task.Status = model.ImageReplicationTaskStatusPending
	}
	task.LastError = strings.TrimSpace(task.LastError)
	if task.Attempts < 0 {
		task.Attempts = 0
	}
	return task
}

func normalizeImageReplicationTaskFilter(filter model.ImageReplicationTaskFilter) model.ImageReplicationTaskFilter {
	filter.ImageID = strings.TrimSpace(filter.ImageID)
	filter.TenantID = strings.TrimSpace(filter.TenantID)
	filter.AppID = strings.TrimSpace(filter.AppID)
	filter.SourceReplicaID = strings.TrimSpace(filter.SourceReplicaID)
	filter.TargetNodeID = strings.TrimSpace(filter.TargetNodeID)
	filter.TargetRuntimeID = strings.TrimSpace(filter.TargetRuntimeID)
	filter.TargetClusterNodeName = strings.TrimSpace(filter.TargetClusterNodeName)
	filter.Priority = normalizeImageReplicationPriorityFilter(filter.Priority)
	filter.Status = normalizeImageReplicationTaskStatusFilter(filter.Status)
	return filter
}

func normalizeImageReplicationTaskStatus(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", model.ImageReplicationTaskStatusPending:
		return model.ImageReplicationTaskStatusPending
	case model.ImageReplicationTaskStatusRunning:
		return model.ImageReplicationTaskStatusRunning
	case model.ImageReplicationTaskStatusCompleted:
		return model.ImageReplicationTaskStatusCompleted
	case model.ImageReplicationTaskStatusFailed:
		return model.ImageReplicationTaskStatusFailed
	case model.ImageReplicationTaskStatusCanceled:
		return model.ImageReplicationTaskStatusCanceled
	default:
		return ""
	}
}

func normalizeImageReplicationTaskStatusFilter(raw string) string {
	if strings.TrimSpace(raw) == "" {
		return ""
	}
	return normalizeImageReplicationTaskStatus(raw)
}

func normalizeImageReplicationPriority(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", model.ImageReplicationPriorityRepair:
		return model.ImageReplicationPriorityRepair
	case model.ImageReplicationPriorityDeployBlocking:
		return model.ImageReplicationPriorityDeployBlocking
	case model.ImageReplicationPriorityWarmup:
		return model.ImageReplicationPriorityWarmup
	case model.ImageReplicationPriorityRebalance:
		return model.ImageReplicationPriorityRebalance
	default:
		return ""
	}
}

func normalizeImageReplicationPriorityFilter(raw string) string {
	if strings.TrimSpace(raw) == "" {
		return ""
	}
	return normalizeImageReplicationPriority(raw)
}

func firstNonEmptyImageString(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func imageColumns() string {
	return `id, tenant_id, app_id, image_ref, canonical_digest, media_type, manifest_json, manifest_size_bytes, blob_bytes, source_operation_id, lifecycle_state, required_replica_count, min_available_replica_count, created_at, updated_at`
}

func imageAliasColumns() string {
	return `id, image_id, tenant_id, alias_ref, digest, created_at, updated_at`
}

func imageReplicaColumns() string {
	return `id, image_id, tenant_id, app_id, digest, node_id, runtime_id, cluster_node_name, cache_endpoint, failure_domain, status, source_replica_id, last_verified_at, lease_expires_at, size_bytes, last_error, created_at, updated_at`
}

func imagePinColumns() string {
	return `id, image_id, tenant_id, app_id, operation_id, reason, min_replicas, expires_at, created_at, updated_at`
}

func imageReplicationTaskColumns() string {
	return `id, image_id, tenant_id, app_id, source_replica_id, source_cache_endpoint, target_node_id, target_runtime_id, target_cluster_node_name, priority, status, attempts, last_error, created_at, updated_at, started_at, completed_at`
}

func imageReplicationTaskAdvisoryLockIdentity(task model.ImageReplicationTask) (string, error) {
	identityParts := []string{
		task.ImageID,
		task.SourceReplicaID,
		task.TargetNodeID,
		task.TargetRuntimeID,
		task.TargetClusterNodeName,
		task.Priority,
	}
	if id := strings.TrimSpace(task.ID); id != "" {
		identityParts = []string{"id", id}
	}
	encoded, err := json.Marshal(identityParts)
	if err != nil {
		return "", fmt.Errorf("encode image replication task advisory lock identity: %w", err)
	}
	return "image-replication-task:" + string(encoded), nil
}

func imageFilterClauses(filter model.ImageFilter) ([]string, []any) {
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
	if filter.CanonicalDigest != "" {
		args = append(args, filter.CanonicalDigest)
		clauses = append(clauses, fmt.Sprintf("canonical_digest = $%d", len(args)))
	}
	if filter.LifecycleState != "" {
		args = append(args, filter.LifecycleState)
		clauses = append(clauses, fmt.Sprintf("lifecycle_state = $%d", len(args)))
	}
	return clauses, args
}

func imageReplicaFilterClauses(filter model.ImageReplicaFilter) ([]string, []any) {
	clauses := []string{}
	args := []any{}
	if !filter.PlatformAdmin {
		args = append(args, strings.TrimSpace(filter.TenantID))
		clauses = append(clauses, fmt.Sprintf("tenant_id = $%d", len(args)))
	}
	if filter.ImageID != "" {
		args = append(args, filter.ImageID)
		clauses = append(clauses, fmt.Sprintf("image_id = $%d", len(args)))
	}
	if filter.AppID != "" {
		args = append(args, filter.AppID)
		clauses = append(clauses, fmt.Sprintf("app_id = $%d", len(args)))
	}
	if filter.Digest != "" {
		args = append(args, filter.Digest)
		clauses = append(clauses, fmt.Sprintf("digest = $%d", len(args)))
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
	if filter.Status != "" {
		args = append(args, filter.Status)
		clauses = append(clauses, fmt.Sprintf("status = $%d", len(args)))
	}
	return clauses, args
}

func scanImage(scanner sqlScanner) (model.Image, error) {
	var image model.Image
	var tenantID sql.NullString
	if err := scanner.Scan(
		&image.ID,
		&tenantID,
		&image.AppID,
		&image.ImageRef,
		&image.CanonicalDigest,
		&image.MediaType,
		&image.ManifestJSON,
		&image.ManifestSizeBytes,
		&image.BlobBytes,
		&image.SourceOperationID,
		&image.LifecycleState,
		&image.RequiredReplicaCount,
		&image.MinAvailableReplicaCount,
		&image.CreatedAt,
		&image.UpdatedAt,
	); err != nil {
		return model.Image{}, err
	}
	image.TenantID = tenantID.String
	sanitizeImageMetadata(&image)
	return image, nil
}

func scanImageAlias(scanner sqlScanner) (model.ImageAlias, error) {
	var alias model.ImageAlias
	var tenantID sql.NullString
	if err := scanner.Scan(
		&alias.ID,
		&alias.ImageID,
		&tenantID,
		&alias.AliasRef,
		&alias.Digest,
		&alias.CreatedAt,
		&alias.UpdatedAt,
	); err != nil {
		return model.ImageAlias{}, err
	}
	alias.TenantID = tenantID.String
	return normalizeImageAlias(alias), nil
}

func scanImageReplica(scanner sqlScanner) (model.ImageReplica, error) {
	var replica model.ImageReplica
	var tenantID sql.NullString
	var lastVerifiedAt, leaseExpiresAt sql.NullTime
	if err := scanner.Scan(
		&replica.ID,
		&replica.ImageID,
		&tenantID,
		&replica.AppID,
		&replica.Digest,
		&replica.NodeID,
		&replica.RuntimeID,
		&replica.ClusterNodeName,
		&replica.CacheEndpoint,
		&replica.FailureDomain,
		&replica.Status,
		&replica.SourceReplicaID,
		&lastVerifiedAt,
		&leaseExpiresAt,
		&replica.SizeBytes,
		&replica.LastError,
		&replica.CreatedAt,
		&replica.UpdatedAt,
	); err != nil {
		return model.ImageReplica{}, err
	}
	replica.TenantID = tenantID.String
	if lastVerifiedAt.Valid {
		replica.LastVerifiedAt = &lastVerifiedAt.Time
	}
	if leaseExpiresAt.Valid {
		replica.LeaseExpiresAt = &leaseExpiresAt.Time
	}
	return normalizeImageReplica(replica), nil
}

func scanImagePin(scanner sqlScanner) (model.ImagePin, error) {
	var pin model.ImagePin
	var tenantID sql.NullString
	var expiresAt sql.NullTime
	if err := scanner.Scan(
		&pin.ID,
		&pin.ImageID,
		&tenantID,
		&pin.AppID,
		&pin.OperationID,
		&pin.Reason,
		&pin.MinReplicas,
		&expiresAt,
		&pin.CreatedAt,
		&pin.UpdatedAt,
	); err != nil {
		return model.ImagePin{}, err
	}
	pin.TenantID = tenantID.String
	if expiresAt.Valid {
		pin.ExpiresAt = &expiresAt.Time
	}
	return normalizeImagePin(pin), nil
}

func scanImageReplicationTask(scanner sqlScanner) (model.ImageReplicationTask, error) {
	var task model.ImageReplicationTask
	var tenantID sql.NullString
	var startedAt, completedAt sql.NullTime
	if err := scanner.Scan(
		&task.ID,
		&task.ImageID,
		&tenantID,
		&task.AppID,
		&task.SourceReplicaID,
		&task.SourceCacheEndpoint,
		&task.TargetNodeID,
		&task.TargetRuntimeID,
		&task.TargetClusterNodeName,
		&task.Priority,
		&task.Status,
		&task.Attempts,
		&task.LastError,
		&task.CreatedAt,
		&task.UpdatedAt,
		&startedAt,
		&completedAt,
	); err != nil {
		return model.ImageReplicationTask{}, err
	}
	task.TenantID = tenantID.String
	if startedAt.Valid {
		task.StartedAt = &startedAt.Time
	}
	if completedAt.Valid {
		task.CompletedAt = &completedAt.Time
	}
	return normalizeImageReplicationTask(task), nil
}
