package schemamigrate

import "context"

// This additive table is deliberately independent of invoices and app
// lifecycle. A deleted app cannot erase an unresolved transfer.
func MigrateEdgeTransfers(ctx context.Context, databaseURL string) error {
	dsn, err := normalizeDatabaseURL(databaseURL)
	if err != nil {
		return err
	}
	ctx, cancel := boundedContext(ctx)
	defer cancel()
	db, err := openDatabase(dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	_, err = db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS fugue_edge_transfer_receipts (
 edge_id text NOT NULL,
 transaction_id text NOT NULL,
 edge_group_id text NOT NULL,
 receipt jsonb NOT NULL,
 recorded_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY (edge_id, transaction_id),
 CHECK (edge_id = receipt->>'node' AND transaction_id = receipt->>'transaction')
 )`)
	return err
}
