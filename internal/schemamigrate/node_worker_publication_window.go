package schemamigrate

import (
	"context"
	"errors"
)

const nodeWorkerPublicationWindowDDL = `CREATE TABLE fugue_node_worker_publication_windows (
	boundary_key text PRIMARY KEY CHECK (length(boundary_key) BETWEEN 1 AND 512),
	operation_digest text NOT NULL CHECK (operation_digest ~ '^sha256:[0-9a-f]{64}$'),
	decision_digest text NOT NULL CHECK (decision_digest ~ '^sha256:[0-9a-f]{64}$'),
	commit_until timestamptz NOT NULL CHECK (isfinite(commit_until))
)`

const nodeWorkerPublicationWindowIndex = `CREATE INDEX idx_fugue_node_worker_publication_operation
	ON fugue_node_worker_publication_windows (operation_digest)`

const nodeWorkerPublicationSettlementDDL = `CREATE TABLE fugue_node_worker_publication_settlements (
	operation_digest text PRIMARY KEY CHECK (operation_digest ~ '^sha256:[0-9a-f]{64}$'),
	boundary_digest text NOT NULL CHECK (boundary_digest ~ '^sha256:[0-9a-f]{64}$'),
	decision_digest text NOT NULL CHECK (decision_digest ~ '^sha256:[0-9a-f]{64}$'),
	commit_until timestamptz NOT NULL CHECK (isfinite(commit_until)),
	observation jsonb NOT NULL CHECK (jsonb_typeof(observation) = 'object' AND octet_length(observation::text) <= 16384)
)`

// MigrateNodeWorkerPublicationWindow creates empty coordination tables. It
// does not enroll a Front, reserve a write, or grant anyone a new capability.
func MigrateNodeWorkerPublicationWindow(ctx context.Context, databaseURL string) error {
	dsn, err := normalizeDatabaseURL(databaseURL)
	if err != nil {
		return err
	}
	db, err := openDatabase(dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	ctx, cancel := boundedContext(ctx)
	defer cancel()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, query := range []string{
		`SET LOCAL lock_timeout='250ms'`,
		`SET LOCAL statement_timeout='5s'`,
		`SELECT pg_advisory_xact_lock(hashtextextended('fugue/node-worker-publication-schema/v1',0))`,
	} {
		if _, err := tx.ExecContext(ctx, query); err != nil {
			return err
		}
	}
	var installed int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM pg_class
	WHERE relnamespace = to_regnamespace(current_schema()) AND relname IN (
		'fugue_node_worker_publication_windows','fugue_node_worker_publication_settlements',
		'idx_fugue_node_worker_publication_operation')`).Scan(&installed); err != nil {
		return err
	}
	if installed == 0 {
		for _, ddl := range []string{nodeWorkerPublicationWindowDDL, nodeWorkerPublicationWindowIndex, nodeWorkerPublicationSettlementDDL} {
			if _, err := tx.ExecContext(ctx, ddl); err != nil {
				return err
			}
		}
	} else if installed != 3 {
		return errors.New("incomplete node Worker publication schema")
	}
	var verified bool
	if err := tx.QueryRowContext(ctx, `WITH relation AS (
		SELECT oid,relname::text AS name,relowner FROM pg_class
		WHERE relnamespace=to_regnamespace(current_schema()) AND relkind='r'
		AND relname IN ('fugue_node_worker_publication_windows','fugue_node_worker_publication_settlements')
	), signature AS (
		SELECT name, array_agg(a.attname::text||':'||format_type(a.atttypid,a.atttypmod) ORDER BY a.attnum) AS columns,
			bool_and(a.attnotnull) AS not_null
		FROM relation r JOIN pg_attribute a ON a.attrelid=r.oid
		WHERE a.attnum>0 AND NOT a.attisdropped GROUP BY name
	), constraints AS (
		SELECT r.name, count(*) FILTER (WHERE c.contype='c' AND c.convalidated) AS checks,
			max(a.attname::text) FILTER (WHERE c.contype='p' AND cardinality(c.conkey)=1) AS primary_key
		FROM relation r JOIN pg_constraint c ON c.conrelid=r.oid
		LEFT JOIN pg_attribute a ON a.attrelid=r.oid AND a.attnum=c.conkey[1] GROUP BY r.name
	)
	SELECT (SELECT count(*) FROM relation WHERE relowner=(current_user::regrole)::oid)=2
	AND EXISTS (SELECT FROM signature JOIN constraints USING (name)
		WHERE name='fugue_node_worker_publication_windows' AND not_null AND checks=4 AND primary_key='boundary_key'
		AND columns=ARRAY['boundary_key:text','operation_digest:text','decision_digest:text','commit_until:timestamp with time zone'])
	AND EXISTS (SELECT FROM signature JOIN constraints USING (name)
		WHERE name='fugue_node_worker_publication_settlements' AND not_null AND checks=5 AND primary_key='operation_digest'
		AND columns=ARRAY['operation_digest:text','boundary_digest:text','decision_digest:text','commit_until:timestamp with time zone','observation:jsonb'])
	AND EXISTS (SELECT FROM pg_index i JOIN pg_class idx ON idx.oid=i.indexrelid
		JOIN relation r ON r.oid=i.indrelid JOIN pg_attribute a ON a.attrelid=r.oid AND a.attnum=i.indkey[0]
		WHERE r.name='fugue_node_worker_publication_windows' AND idx.relname='idx_fugue_node_worker_publication_operation'
		AND i.indisvalid AND i.indisready AND i.indnatts=1 AND i.indpred IS NULL AND a.attname='operation_digest')`).Scan(&verified); err != nil {
		return err
	}
	if !verified {
		return errors.New("unexpected node Worker publication schema or ownership")
	}
	return tx.Commit()
}
