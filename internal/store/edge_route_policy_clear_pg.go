package store

import (
	"context"
	"database/sql"
	"fmt"
	"fugue/internal/store/internal/edgeactivationpg"
	"time"
)

func (s *Store) pgCheckEdgeRoutePolicyClearEvidence(hostname string, edgeIDs, edgeGroupIDs []string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return fmt.Errorf("begin edge exclusion evidence snapshot: %w", err)
	}
	defer tx.Rollback()
	if _, err := scanEdgeRoutePolicy(tx.QueryRowContext(ctx, `SELECT `+edgeRoutePolicySelectColumns+` FROM fugue_edge_route_policies WHERE lower(hostname)=lower($1)`, hostname)); err != nil {
		return mapDBErr(err)
	}
	if err := s.pgValidateEdgeExclusionClearTx(ctx, tx, edgeIDs, edgeGroupIDs, false); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit edge exclusion evidence snapshot: %w", err)
	}
	return nil
}

func (s *Store) pgValidateEdgeExclusionClearTx(ctx context.Context, tx *sql.Tx, edgeIDs, edgeGroupIDs []string, lock bool) error {
	evidence, err := edgeactivationpg.ReadExclusionEvidence(ctx, tx, lock)
	if err != nil {
		return err
	}
	return validateEdgeExclusionClearMaterial(evidence.Activation, evidence.Instances, evidence.Epochs, edgeIDs, edgeGroupIDs, evidence.ObservedAt)
}
