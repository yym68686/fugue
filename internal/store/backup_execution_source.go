package store

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/internal/edgeactivationpg"
	"fugue/internal/store/internal/recoverygrant"

	"github.com/jackc/pgx/v5"
)

const backupExecutionSourceRole = "fugue_backup_execution_source"

// OpenBackupExecutionSource opens the dedicated read-only login. The worker
// still uses the restricted execution connection for all queue mutations.
func OpenBackupExecutionSource(ctx context.Context, dsn string) (*sql.DB, error) {
	config, err := pgx.ParseConfig(dsn)
	if err != nil || config.User != backupExecutionSourceRole {
		return nil, errors.New("control-plane export requires the dedicated source login")
	}
	db, err := openPostgresDatabase(dsn)
	if err != nil {
		return nil, errors.New("control-plane export database configuration is invalid")
	}
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(1)
	var allowed bool
	err = db.QueryRowContext(ctx, `SELECT session_user=$1 AND current_user=session_user
AND current_setting('default_transaction_read_only')='on'
AND EXISTS (SELECT FROM pg_roles r WHERE r.rolname=current_user AND r.rolcanlogin
    AND NOT (r.rolinherit OR r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolbypassrls OR r.rolreplication)
    AND NOT EXISTS (SELECT FROM pg_auth_members m WHERE r.oid IN (m.roleid,m.member)))
AND NOT has_database_privilege(current_database(),'CREATE')
AND NOT EXISTS (SELECT FROM pg_namespace n WHERE n.nspname NOT LIKE 'pg_temp_%'
    AND n.nspname NOT LIKE 'pg_toast_temp_%' AND has_schema_privilege(n.oid,'CREATE'))
AND NOT EXISTS (SELECT FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
    WHERE n.nspname NOT IN ('pg_catalog','information_schema','pg_toast')
    AND n.nspname NOT LIKE 'pg_temp_%' AND n.nspname NOT LIKE 'pg_toast_temp_%'
    AND ((c.relkind IN ('r','p','m','f') AND (c.relrowsecurity OR NOT has_table_privilege(c.oid,'SELECT')))
        OR (c.relkind IN ('r','p','v','m','f') AND (has_any_column_privilege(c.oid,'INSERT,UPDATE,REFERENCES')
            OR has_table_privilege(c.oid,'DELETE,TRUNCATE,TRIGGER')))
        OR (c.relkind='S' AND (NOT has_sequence_privilege(c.oid,'SELECT') OR has_sequence_privilege(c.oid,'USAGE,UPDATE')))))`, backupExecutionSourceRole).Scan(&allowed)
	if err != nil || !allowed {
		db.Close()
		return nil, errors.New("control-plane export source is unavailable or has unexpected privileges")
	}
	return db, nil
}

// BackupSourceInvariants reads only the counts used in the existing manifest
// fingerprint. Permission checks describe the platform database owner that a
// restored control plane runs as.
func BackupSourceInvariants(parent context.Context, db *sql.DB) ([]model.StoreInvariantCheck, error) {
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var counts [6]int
	err = tx.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM fugue_tenants),
 (SELECT count(*) FROM fugue_projects p JOIN fugue_tenants t ON t.id=p.tenant_id),
 (SELECT count(*) FROM fugue_apps WHERE `+appVisiblePhasePredicate+`),
 (SELECT count(*) FROM fugue_runtimes), (SELECT count(*) FROM fugue_edge_nodes),
 (SELECT count(*) FROM fugue_dns_nodes)`).Scan(&counts[0], &counts[1], &counts[2], &counts[3], &counts[4], &counts[5])
	if err != nil {
		return nil, err
	}
	checks := []model.StoreInvariantCheck{
		{Name: "tenants", Pass: counts[0] > 0, Count: counts[0], Message: "tenant rows must be present before promotion"},
		{Name: "projects", Pass: true, Count: counts[1]},
		{Name: "apps", Pass: true, Count: counts[2]},
		{Name: "runtimes", Pass: true, Count: counts[3]},
		{Name: "edge_nodes", Pass: true, Count: counts[4]},
		{Name: "dns_nodes", Pass: true, Count: counts[5]},
	}
	if err := edgeactivationpg.VerifySnapshot(ctx, tx); err != nil {
		checks = append(checks, model.StoreInvariantCheck{Name: "permission_verification", Message: err.Error()})
		return checks, nil
	}
	for _, grant := range recoverygrant.Defaults() {
		table, privilege, _ := recoverygrant.Parse(grant)
		var pass bool
		err := tx.QueryRowContext(ctx, `SELECT has_table_privilege(datdba,$1,$2) FROM pg_database WHERE datname=current_database()`, table, privilege).Scan(&pass)
		if err != nil {
			return nil, err
		}
		checks = append(checks, model.StoreInvariantCheck{
			Name: "grant_" + table + "_" + privilege, Pass: pass,
			Message: "current service account " + privilege + " on " + table,
		})
	}
	sequence := model.StoreInvariantCheck{Name: "grant_sequences_usage", Pass: true, Message: "no database sequences require nextval grants"}
	err = tx.QueryRowContext(ctx, `SELECT count(*) FILTER (WHERE has_sequence_privilege(d.datdba,c.oid,'USAGE')),
 COALESCE(bool_and(has_sequence_privilege(d.datdba,c.oid,'USAGE')),true)
 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
 CROSS JOIN pg_database d WHERE n.nspname='public' AND c.relkind='S' AND d.datname=current_database()`).Scan(&sequence.Count, &sequence.Pass)
	if err != nil {
		return nil, err
	}
	if !sequence.Pass {
		sequence.Message = "current service account lacks nextval usage on a public sequence"
	} else if sequence.Count > 0 {
		sequence.Message = "current service account can use sequences for nextval"
	}
	return append(checks, sequence), tx.Commit()
}
