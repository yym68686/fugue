package workspacetransferschema

import (
	"context"
	"database/sql"
	"errors"

	"fugue/internal/schemamigrate/backupacl"
)

func installUploadOrigin(ctx context.Context, tx *sql.Tx) error {
	var exists bool
	if err := tx.QueryRowContext(ctx, `SELECT to_regnamespace('fugue_workspace_upload_origin') IS NOT NULL`).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		if _, err := tx.ExecContext(ctx, workspaceUploadOriginSQL); err != nil {
			return err
		}
	}
	var confined bool
	if err := tx.QueryRowContext(ctx, `
WITH `+backupacl.Source+`, scope AS (
    SELECT n.* FROM pg_namespace n WHERE nspname='fugue_workspace_upload_origin' AND nspowner=(current_user::regrole)::oid
), expected(signature, definer) AS (
    VALUES ('record_v1(text,timestamptz,jsonb)',false),
           ('resolve_v1(text,timestamptz,uuid,text,timestamptz,text,text)',true)
), routines AS (
    SELECT p.*, n.nspowner FROM pg_proc p JOIN scope n ON p.pronamespace=n.oid
), relations AS (
    SELECT c.*, n.nspowner FROM pg_class c JOIN scope n ON c.relnamespace=n.oid
)
SELECT EXISTS(SELECT FROM scope)
    AND (SELECT count(*) FROM routines)=(SELECT count(*) FROM expected)
    AND NOT EXISTS (
        SELECT FROM expected e
        LEFT JOIN routines r ON r.oid=to_regprocedure('fugue_workspace_upload_origin.'||e.signature)
        WHERE r.oid IS NULL OR r.proowner<>r.nspowner OR r.prosecdef<>e.definer
           OR r.proconfig IS DISTINCT FROM ARRAY['search_path=pg_catalog'])
    AND (SELECT count(*) FROM relations)=2
    AND EXISTS (SELECT FROM relations WHERE relname='uploads' AND relkind='r' AND relowner=nspowner)
    AND EXISTS (SELECT FROM relations WHERE relname='uploads_pkey' AND relkind='i' AND relowner=nspowner)
    AND NOT EXISTS (
        SELECT FROM scope n
        CROSS JOIN LATERAL aclexplode(COALESCE(n.nspacl,acldefault('n',n.nspowner))) acl
        WHERE `+backupacl.UnexpectedNamespaceGrant+`
        UNION ALL
        SELECT FROM routines r
        CROSS JOIN LATERAL aclexplode(COALESCE(r.proacl,acldefault('f',r.proowner))) acl
        WHERE acl.grantee<>r.proowner
        UNION ALL
        SELECT FROM relations c
        CROSS JOIN LATERAL aclexplode(COALESCE(c.relacl,acldefault('r',c.relowner))) acl
        WHERE c.relkind='r' AND `+backupacl.UnexpectedTableGrant+`
        UNION ALL
        SELECT FROM relations r JOIN pg_attribute a ON a.attrelid=r.oid
        CROSS JOIN LATERAL aclexplode(a.attacl) acl
        WHERE a.attnum>0 AND NOT a.attisdropped AND acl.grantee<>r.relowner
    )`).Scan(&confined); err != nil {
		return err
	}
	if !confined {
		return errors.New("unexpected workspace upload origin objects or privileges")
	}
	return nil
}
