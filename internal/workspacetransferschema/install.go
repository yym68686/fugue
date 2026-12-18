// Package workspacetransferschema installs the workspace transfer capability.
// It is linked only by schema initialization commands, never by the API.
package workspacetransferschema

import (
	"context"
	_ "embed"
	"errors"
	"strings"
	"time"

	"fugue/internal/schemamigrate/backupacl"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

//go:embed workspace_transfer_expiry.sql
var workspaceTransferExpirySQL string

//go:embed workspace_upload_origin.sql
var workspaceUploadOriginSQL string

// Install installs separate inert capabilities without
// changing the queue schema already deployed or granting any new privileges.
func Install(ctx context.Context, databaseURL string) error {
	dsn := strings.TrimSpace(databaseURL)
	if dsn == "" || ctx == nil {
		return errors.New("workspace transfer schema requires a database URL and context")
	}
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		return errors.New("workspace transfer schema requires a valid PostgreSQL database URL")
	}
	db := stdlib.OpenDB(*config)
	defer db.Close()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, stmt := range []string{
		`SET LOCAL lock_timeout='250ms'`,
		`SET LOCAL statement_timeout='5s'`,
		`SELECT pg_advisory_xact_lock(hashtextextended('fugue/workspace-transfer-expiry-schema/v1',0))`,
	} {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	var exists bool
	if err := tx.QueryRowContext(ctx, `SELECT to_regnamespace('fugue_workspace_transfer_expiry') IS NOT NULL`).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		if _, err := tx.ExecContext(ctx, workspaceTransferExpirySQL); err != nil {
			return err
		}
	}
	var confined bool
	if err := tx.QueryRowContext(ctx, `
WITH `+backupacl.Source+`, scope AS (
    SELECT n.* FROM pg_namespace n WHERE nspname='fugue_workspace_transfer_expiry' AND nspowner=(current_user::regrole)::oid
), expected(signature, definer) AS (
    VALUES ('claim_v1(text,timestamptz,uuid,boolean)',false),('list_v1(text,timestamptz,uuid)',true),
           ('prepare_v1(text,timestamptz,uuid,text,timestamptz)',true),('clear_v1(text,timestamptz,uuid,text,timestamptz)',true)
), routines AS (
    SELECT p.*, n.nspowner FROM pg_proc p JOIN scope n ON p.pronamespace=n.oid
)
SELECT EXISTS(SELECT FROM scope)
    AND (SELECT count(*) FROM routines)=(SELECT count(*) FROM expected)
    AND NOT EXISTS (
        SELECT FROM expected e
        LEFT JOIN routines r ON r.oid=to_regprocedure('fugue_workspace_transfer_expiry.'||e.signature)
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
		return errors.New("unexpected workspace transfer-expiry objects or privileges")
	}
	if err := installUploadOrigin(ctx, tx); err != nil {
		return err
	}
	return tx.Commit()
}
