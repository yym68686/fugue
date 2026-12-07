package schemamigrate

import (
	"context"
	_ "embed"
	"errors"
)

//go:embed platform_route_projection_authorization.sql
var routeProjectionAuthorizationSQL string

// MigrateRouteProjectionAuthorization installs a capability for an isolated
// release-authority login. It grants no access or writer ownership.
func MigrateRouteProjectionAuthorization(ctx context.Context, databaseURL string) error {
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
		`SELECT pg_advisory_xact_lock(hashtextextended('fugue/platform-recovery-standby-schema/v1',0))`,
	} {
		if _, err := tx.ExecContext(ctx, query); err != nil {
			return err
		}
	}
	const signatures = `ARRAY[
		to_regprocedure('fugue_platform_ownership.read_route_projection_authorization_v1(text,bigint,bigint)'),
		to_regprocedure('fugue_platform_ownership.authorize_route_projection_v1(text,bigint,bigint,bytea,bytea,bytea)')
	]`
	var installed int
	if err := tx.QueryRowContext(ctx, `SELECT count(oid) FROM unnest(`+signatures+`) AS f(oid)`).Scan(&installed); err != nil {
		return err
	}
	switch installed {
	case 0:
		if _, err := tx.ExecContext(ctx, routeProjectionAuthorizationSQL); err != nil {
			return err
		}
	case 2:
	default:
		return errors.New("incomplete route projection authorization migration")
	}
	var verified bool
	if err := tx.QueryRowContext(ctx, `SELECT count(*)=2 FROM pg_proc p
		JOIN pg_namespace n ON n.oid=p.pronamespace
		WHERE p.oid=ANY(`+signatures+`) AND p.proowner=n.nspowner AND p.prosecdef AND p.provolatile='v'
		  AND p.proconfig=ARRAY['search_path=pg_catalog']
		  AND NOT EXISTS (
		    SELECT FROM aclexplode(COALESCE(p.proacl,acldefault('f',p.proowner))) acl
		    WHERE acl.grantee<>p.proowner AND ($1=0 OR acl.grantee=0 OR acl.is_grantable)
		  )`, installed).Scan(&verified); err != nil {
		return err
	}
	if !verified {
		return errors.New("unexpected route projection authorization ownership or access")
	}
	return tx.Commit()
}
