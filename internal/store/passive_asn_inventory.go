package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"fugue/internal/model"
	"fugue/internal/passiveasn/evidence"
	"fugue/internal/store/internal/edgeactivationpg"
)

// RefreshPassiveASNRouteInventory projects a verified inventory for the
// observer. It does not change Edge activation or routing state. Only the
// inventory publisher gets this write port, not the observation executor.
func (s *Store) RefreshPassiveASNRouteInventory(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var observed time.Time
	if err := tx.QueryRowContext(ctx, `SELECT statement_timestamp()`).Scan(&observed); err != nil {
		return err
	}
	nodes, activation, err := edgeactivationpg.ListObservedRouteNodes(ctx, tx)
	if err != nil {
		return err
	}
	if len(nodes) > 32 {
		return errors.New("passive ASN edge inventory exceeds observation bound")
	}
	projected := make([]evidence.RouteNode, 0, len(nodes))
	for _, node := range nodes {
		projected = append(projected, evidence.ProjectRouteNode(node))
	}
	raw, err := json.Marshal(projected)
	if err != nil {
		return err
	}
	// The table name is one of two literals, never input from the database.
	// A stale publisher cannot overwrite the other authority's projection.
	var table string
	switch activation.RouteAuthority {
	case model.EdgeRouteAuthorityLegacy:
		table = "fugue_passive_asn.legacy_route_inventory"
	case model.EdgeRouteAuthorityActiveEpoch:
		table = "fugue_passive_asn.route_inventory"
	default:
		return errors.New("unknown passive ASN route inventory authority")
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO `+table+` AS current
		(singleton, activation_generation, observed_at, nodes) VALUES (true,$1,$2,$3::jsonb)
		ON CONFLICT (singleton) DO UPDATE SET activation_generation=EXCLUDED.activation_generation,
			observed_at=EXCLUDED.observed_at, nodes=EXCLUDED.nodes
		WHERE (current.activation_generation,current.observed_at) < (EXCLUDED.activation_generation,EXCLUDED.observed_at)`,
		activation.Generation, observed, string(raw)); err != nil {
		return err
	}
	return tx.Commit()
}
