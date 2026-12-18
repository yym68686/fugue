package schemamigrate

import (
	"context"
	_ "embed"
	"errors"

	"fugue/internal/schemamigrate/backupacl"
)

//go:embed workspace_maintenance_queue.sql
var workspaceMaintenanceQueueSQL string

// MigrateWorkspaceMaintenanceQueue prepares an inert capability. It does not
// install a login, initialize ownership or grant access to an existing role.
func MigrateWorkspaceMaintenanceQueue(ctx context.Context, databaseURL string) error {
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
		`SELECT pg_advisory_xact_lock(hashtextextended('fugue/workspace-maintenance-standby-schema/v1',0))`,
	} {
		if _, err := tx.ExecContext(ctx, query); err != nil {
			return err
		}
	}
	var exists bool
	if err := tx.QueryRowContext(ctx, `SELECT to_regnamespace('fugue_workspace_maintenance') IS NOT NULL`).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		if _, err := tx.ExecContext(ctx, workspaceMaintenanceQueueSQL); err != nil {
			return err
		}
	}
	var confined bool
	if err := tx.QueryRowContext(ctx, `
WITH `+backupacl.Source+`, scope AS (
    SELECT n.* FROM pg_namespace n WHERE nspname='fugue_workspace_maintenance' AND nspowner=(current_user::regrole)::oid
), expected(signature, definer) AS (
    VALUES ('owner_v1()',true),('admitted_v1()',false),('next_transfer_expiry_v1(text)',true),
           ('finish_transfer_expiry_v1(text,timestamptz,uuid,text,text,jsonb)',true)
), routines AS (
    SELECT p.*, n.nspowner FROM pg_proc p JOIN scope n ON p.pronamespace=n.oid
)
SELECT EXISTS(SELECT FROM scope)
    AND (SELECT count(*) FROM routines)=4
    AND NOT EXISTS (
        SELECT FROM expected e
        LEFT JOIN routines r ON r.oid=to_regprocedure('fugue_workspace_maintenance.'||e.signature)
        WHERE r.oid IS NULL OR r.proowner<>r.nspowner OR r.prosecdef<>e.definer
           OR r.proconfig IS DISTINCT FROM ARRAY['search_path=pg_catalog'])
    AND NOT EXISTS (SELECT FROM pg_class c JOIN scope n ON c.relnamespace=n.oid)
    AND NOT EXISTS (
        SELECT FROM scope n
        CROSS JOIN LATERAL aclexplode(COALESCE(n.nspacl,acldefault('n',n.nspowner))) acl
        WHERE `+backupacl.UnexpectedNamespaceGrant+`
        UNION ALL
        SELECT FROM routines r
        CROSS JOIN LATERAL aclexplode(COALESCE(r.proacl,acldefault('f',r.proowner))) acl
        WHERE acl.grantee<>r.proowner
    )`).Scan(&confined); err != nil {
		return err
	}
	if !confined {
		return errors.New("unexpected workspace maintenance standby objects or privileges")
	}
	return tx.Commit()
}
