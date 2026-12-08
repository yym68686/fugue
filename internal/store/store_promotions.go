package store

import (
	"context"
	"fugue/internal/model"
	"strings"
	"time"
)

func (s *Store) AppendStorePromotion(promotion model.StorePromotion) (model.StorePromotion, error) {
	promotion = normalizeStorePromotion(promotion)
	if promotion.SourceKind == "" || promotion.TargetStore == "" || promotion.Generation == "" {
		return model.StorePromotion{}, ErrInvalidInput
	}
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.StorePromotion, error) {

		metadataJSON, err := marshalNullableJSON(promotion.Metadata)
		if err != nil {
			return model.StorePromotion{}, err
		}
		_, err = s.db.ExecContext(ctx, `
INSERT INTO fugue_store_promotions (
	id, source_kind, source_fingerprint, target_store, generation,
	operator_type, operator_id, status, dry_run, backup_ref, rollback_ref,
	restore_manifest_ref, permission_verification_status, invariant_status,
	message, metadata_json, started_at, completed_at, created_at, updated_at
) VALUES (
	$1, $2, $3, $4, $5,
	$6, $7, $8, $9, $10, $11,
	$12, $13, $14,
	$15, $16, $17, $18, $19, $20
)`, promotion.ID, promotion.SourceKind, promotion.SourceFingerprint, promotion.TargetStore, promotion.Generation,
			promotion.OperatorType, promotion.OperatorID, promotion.Status, promotion.DryRun, promotion.BackupRef, promotion.RollbackRef,
			promotion.RestoreManifestRef, promotion.PermissionVerificationStatus, promotion.InvariantStatus,
			promotion.Message, metadataJSON, promotion.StartedAt, promotion.CompletedAt, promotion.CreatedAt, promotion.UpdatedAt)
		if err != nil {
			return model.StorePromotion{}, mapDBErr(err)
		}
		return promotion, nil
	})
}

func (s *Store) ListStorePromotions(limit int) ([]model.StorePromotion, error) {
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) ([]model.StorePromotion, error) {
		if limit <= 0 {
			limit = 50
		}
		return queryList(ctx, s.db, scanStorePromotion, `
SELECT id, source_kind, source_fingerprint, target_store, generation,
	operator_type, operator_id, status, dry_run, backup_ref, rollback_ref,
	restore_manifest_ref, permission_verification_status, invariant_status,
	message, metadata_json, started_at, completed_at, created_at, updated_at
FROM fugue_store_promotions
ORDER BY updated_at DESC, id ASC
LIMIT $1`, limit)
	})
}

func normalizeStorePromotion(promotion model.StorePromotion) model.StorePromotion {
	now := time.Now().UTC()
	promotion.ID = strings.TrimSpace(promotion.ID)
	if promotion.ID == "" {
		promotion.ID = model.NewID("storepromotion")
	}
	promotion.SourceKind = strings.TrimSpace(promotion.SourceKind)
	promotion.SourceFingerprint = strings.TrimSpace(promotion.SourceFingerprint)
	promotion.TargetStore = strings.TrimSpace(promotion.TargetStore)
	promotion.Generation = strings.TrimSpace(promotion.Generation)
	promotion.OperatorType = strings.TrimSpace(promotion.OperatorType)
	promotion.OperatorID = strings.TrimSpace(promotion.OperatorID)
	promotion.Status = strings.TrimSpace(promotion.Status)
	if promotion.Status == "" {
		promotion.Status = "pending"
	}
	promotion.BackupRef = strings.TrimSpace(promotion.BackupRef)
	promotion.RollbackRef = strings.TrimSpace(promotion.RollbackRef)
	promotion.RestoreManifestRef = strings.TrimSpace(promotion.RestoreManifestRef)
	promotion.PermissionVerificationStatus = strings.TrimSpace(promotion.PermissionVerificationStatus)
	promotion.InvariantStatus = strings.TrimSpace(promotion.InvariantStatus)
	promotion.Message = strings.TrimSpace(promotion.Message)
	if promotion.StartedAt.IsZero() {
		promotion.StartedAt = now
	}
	if promotion.CreatedAt.IsZero() {
		promotion.CreatedAt = now
	}
	promotion.UpdatedAt = now
	if promotion.Metadata == nil {
		promotion.Metadata = map[string]string{}
	}
	return promotion
}

func scanStorePromotion(scanner sqlScanner) (model.StorePromotion, error) {
	var promotion model.StorePromotion
	var metadataRaw []byte
	if err := scanner.Scan(
		&promotion.ID,
		&promotion.SourceKind,
		&promotion.SourceFingerprint,
		&promotion.TargetStore,
		&promotion.Generation,
		&promotion.OperatorType,
		&promotion.OperatorID,
		&promotion.Status,
		&promotion.DryRun,
		&promotion.BackupRef,
		&promotion.RollbackRef,
		&promotion.RestoreManifestRef,
		&promotion.PermissionVerificationStatus,
		&promotion.InvariantStatus,
		&promotion.Message,
		&metadataRaw,
		&promotion.StartedAt,
		&promotion.CompletedAt,
		&promotion.CreatedAt,
		&promotion.UpdatedAt,
	); err != nil {
		return model.StorePromotion{}, mapDBErr(err)
	}
	metadata, err := decodeJSONValue[map[string]string](metadataRaw)
	if err != nil {
		return model.StorePromotion{}, err
	}
	promotion.Metadata = metadata
	return promotion, nil
}
