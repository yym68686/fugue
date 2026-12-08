package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/internal/edgeactivation"
	"fugue/internal/store/internal/edgeactivationpg"
)

const edgeInstanceFencingMetaKey = "edge_instance_fencing_schema"

const (
	edgeInstanceFencingReceiptKey    = "edge_instance_fencing_receipt"
	edgeInstanceFencingReceiptSchema = "edge-instance-fencing/migration-receipt/v1"
	edgeInstanceUIDAlgorithm         = "sha256(normalized-edge-id)-first-12-bytes"
)

func (s *Store) pgVerifyEdgeInstanceFencing() error {
	return s.withTimeout(30*time.Second, func(ctx context.Context) error {
		tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
		if err != nil {
			return fmt.Errorf("begin edge instance migration verification: %w", err)
		}
		defer tx.Rollback()
		if err := verifyEdgeInstanceMigrationReceipt(ctx, tx); err != nil {
			return err
		}
		if err := edgeactivationpg.VerifySnapshot(ctx, tx); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit edge instance migration verification: %w", err)
		}
		return nil
	})
}

type edgeInstanceMigrationReceipt struct {
	Schema               string    `json:"schema"`
	Marker               string    `json:"marker"`
	LegacyRowCount       int64     `json:"legacy_row_count"`
	MigratedRowCount     int64     `json:"migrated_row_count"`
	ActiveEpochCount     int64     `json:"active_epoch_count"`
	ActivationPhase      string    `json:"activation_phase"`
	ActivationGeneration int64     `json:"activation_generation"`
	InstanceUIDAlgorithm string    `json:"instance_uid_algorithm"`
	RecordedAt           time.Time `json:"recorded_at"`
}

func verifyEdgeInstanceMigrationReceipt(ctx context.Context, queryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}) error {
	var marker string
	if err := queryer.QueryRowContext(ctx, `SELECT value FROM fugue_meta WHERE key=$1`, edgeInstanceFencingMetaKey).Scan(&marker); err != nil {
		return fmt.Errorf("read edge instance schema marker: %w", err)
	}
	if marker != model.EdgeInstanceFencingSchemaV1 {
		return fmt.Errorf("%w: unsupported postgres schema %q", ErrEdgeInstanceFencingNotReady, marker)
	}
	var rawReceipt string
	if err := queryer.QueryRowContext(ctx, `SELECT value FROM fugue_meta WHERE key=$1`, edgeInstanceFencingReceiptKey).Scan(&rawReceipt); err != nil {
		return fmt.Errorf("read edge instance migration receipt: %w", err)
	}
	var receipt edgeInstanceMigrationReceipt
	if err := json.Unmarshal([]byte(rawReceipt), &receipt); err != nil {
		return fmt.Errorf("decode edge instance migration receipt: %w", err)
	}
	if receipt.Schema != edgeInstanceFencingReceiptSchema || receipt.Marker != model.EdgeInstanceFencingSchemaV1 ||
		receipt.LegacyRowCount < 0 || receipt.MigratedRowCount < receipt.LegacyRowCount ||
		receipt.ActiveEpochCount < 0 || receipt.ActivationGeneration <= 0 ||
		receipt.InstanceUIDAlgorithm != edgeInstanceUIDAlgorithm || receipt.RecordedAt.IsZero() {
		return fmt.Errorf("%w: invalid edge instance migration receipt", ErrEdgeInstanceFencingNotReady)
	}
	var missing int64
	// The immutable receipt covers the migration-time inventory. A control
	// identity registered afterwards has no legacy process to migrate.
	if err := queryer.QueryRowContext(ctx, `
SELECT count(*) FROM fugue_edge_nodes AS n
LEFT JOIN fugue_edge_node_instances AS i
  ON i.edge_id=n.id AND i.edge_group_id=n.edge_group_id AND i.slot=$1 AND i.release_epoch=$2
WHERE i.edge_id IS NULL AND n.created_at <= $3`, edgeactivation.LegacySlot, edgeactivation.LegacyEpoch, receipt.RecordedAt).Scan(&missing); err != nil {
		return fmt.Errorf("verify legacy edge instance mapping: %w", err)
	}
	if missing != 0 {
		return fmt.Errorf("%w: current legacy rows missing instance mapping=%d", ErrEdgeInstanceFencingNotReady, missing)
	}
	return nil
}

func (s *Store) pgListEdgeNodeInstances(edgeGroupID string) ([]model.EdgeNodeInstance, []model.EdgeActiveEpoch, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return edgeactivationpg.ListNodeInstances(ctx, s.db, edgeGroupID)
}

func (s *Store) pgUpdateEdgeInstanceHeartbeatAt(instance model.EdgeNodeInstance, _ time.Time) (model.EdgeNodeInstance, error) {
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.EdgeNodeInstance, error) {
		return edgeactivationpg.UpdateHeartbeat(ctx, s.db, instance)
	})
}
