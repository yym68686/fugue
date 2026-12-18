package schemamigrate

import (
	"context"
	_ "embed"
	"errors"

	"fugue/internal/schemamigrate/backupacl"
)

//go:embed platform_route_projection_install.sql
var routeProjectionInstallSQL string

// MigrateRouteProjectionInstaller installs the capability but grants it to
// nobody. A separate release authorizes one envelope and provisions the login.
func MigrateRouteProjectionInstaller(ctx context.Context, databaseURL string) error {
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
	for _, statement := range []string{
		`SET LOCAL lock_timeout='250ms'`,
		`SET LOCAL statement_timeout='5s'`,
		`SELECT pg_advisory_xact_lock(hashtextextended('fugue/platform-recovery-standby-schema/v1',0))`,
	} {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	var source, install, intent bool
	if err := tx.QueryRowContext(ctx, `SELECT
		to_regprocedure('fugue_platform_ownership.route_projection_install_source_v1(text,bigint,bigint)') IS NOT NULL,
		to_regprocedure('fugue_platform_ownership.install_route_projection_v1(bytea,bytea)') IS NOT NULL,
		to_regclass('fugue_platform_ownership.route_projection_install_intent') IS NOT NULL`).Scan(&source, &install, &intent); err != nil {
		return err
	}
	existing := source && install && intent
	if !existing && (source || install || intent) {
		return errors.New("incomplete route projection installer migration")
	}
	if !existing {
		if _, err := tx.ExecContext(ctx, routeProjectionInstallSQL); err != nil {
			return err
		}
	}
	// Respect explicitly provisioned installer logins on later schema
	// rollouts, but do not adopt objects with a different ownership boundary.
	var expectedObjects bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (
	    SELECT FROM pg_class i
	    JOIN pg_class p ON p.oid='fugue_platform_ownership.route_projection'::regclass
	    JOIN pg_proc s ON s.oid='fugue_platform_ownership.route_projection_install_source_v1(text,bigint,bigint)'::regprocedure
	    JOIN pg_proc f ON f.oid='fugue_platform_ownership.install_route_projection_v1(bytea,bytea)'::regprocedure
	    WHERE i.oid='fugue_platform_ownership.route_projection_install_intent'::regclass
	      AND i.relkind='r' AND i.relowner=p.relowner AND s.proowner=p.relowner AND f.proowner=p.relowner
	      AND NOT s.prosecdef AND f.prosecdef AND s.provolatile='v' AND f.provolatile='v'
	      AND s.proconfig=ARRAY['search_path=pg_catalog'] AND f.proconfig=ARRAY['search_path=pg_catalog']
	)`).Scan(&expectedObjects); err != nil {
		return err
	}
	if !expectedObjects {
		return errors.New("unexpected route projection installer objects or ownership")
	}
	var unexpectedGrant bool
	if err := tx.QueryRowContext(ctx, `WITH `+backupacl.Source+` SELECT EXISTS (
	    SELECT FROM pg_class c
	    CROSS JOIN LATERAL aclexplode(COALESCE(c.relacl,acldefault('r',c.relowner))) acl
	    WHERE c.oid='fugue_platform_ownership.route_projection_install_intent'::regclass
	        AND `+backupacl.UnexpectedTableGrant+`
	    UNION ALL
	    SELECT FROM pg_proc p
	    CROSS JOIN LATERAL aclexplode(COALESCE(p.proacl,acldefault('f',p.proowner))) acl
	    WHERE p.oid IN ('fugue_platform_ownership.install_route_projection_v1(bytea,bytea)'::regprocedure,
	        'fugue_platform_ownership.route_projection_install_source_v1(text,bigint,bigint)'::regprocedure)
	        AND acl.grantee<>p.proowner
	        AND (NOT $1 OR acl.grantee=0 OR acl.grantee IN (SELECT oid FROM backup_reader)
	             OR p.oid='fugue_platform_ownership.route_projection_install_source_v1(text,bigint,bigint)'::regprocedure
	             OR acl.is_grantable)
	)`, existing).Scan(&unexpectedGrant); err != nil {
		return err
	}
	if unexpectedGrant {
		return errors.New("unexpected database privileges would broaden route projection installation access")
	}
	return tx.Commit()
}
