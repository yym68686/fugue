package schemamigrate

import (
	"context"
	"fmt"
)

const platformRecoveryStandbyMarker = `
CREATE TABLE fugue_platform_ownership.standby_installation (
    version integer PRIMARY KEY CHECK (version = 1)
);
REVOKE ALL ON fugue_platform_ownership.standby_installation FROM PUBLIC;
INSERT INTO fugue_platform_ownership.standby_installation (version) VALUES (1);`

// MigratePlatformRecoveryStandby installs the contract atomically. It leaves
// writer lanes and projections empty and grants neither a login nor runtime
// privileges. Refuse adoption of a schema not installed by this migration.
func MigratePlatformRecoveryStandby(ctx context.Context, databaseURL string) error {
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
	for _, command := range []string{
		`SET LOCAL lock_timeout='250ms'`,
		`SET LOCAL statement_timeout='5s'`,
		`SELECT pg_advisory_xact_lock(hashtextextended('fugue/platform-recovery-standby-schema/v1',0))`,
	} {
		if _, err := tx.ExecContext(ctx, command); err != nil {
			return err
		}
	}
	var hasSchema, hasMarker bool
	if err := tx.QueryRowContext(ctx, `SELECT
	    to_regnamespace('fugue_platform_ownership') IS NOT NULL,
	    to_regclass('fugue_platform_ownership.standby_installation') IS NOT NULL`).
		Scan(&hasSchema, &hasMarker); err != nil {
		return err
	}
	if hasMarker {
		var installed bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(
		    SELECT FROM fugue_platform_ownership.standby_installation WHERE version=1)
		    AND to_regclass('fugue_platform_ownership.writer') IS NOT NULL
		    AND to_regclass('fugue_platform_ownership.recovery_checkpoint') IS NOT NULL
		    AND to_regclass('fugue_platform_ownership.route_projection') IS NOT NULL
		    AND to_regprocedure('fugue_platform_ownership.preview_route_last_attempt_v1(text)') IS NOT NULL`).
			Scan(&installed); err != nil {
			return err
		}
		if !installed {
			return fmt.Errorf("incomplete platform recovery standby installation")
		}
		return tx.Commit()
	}
	if hasSchema {
		return fmt.Errorf("unrecognized platform recovery ownership schema")
	}
	for _, command := range []string{
		PlatformProducerWriterSQL, PlatformRecoveryCheckpointSQL, PlatformRecoveryProjectionSQL, platformRecoveryStandbyMarker,
	} {
		if _, err := tx.ExecContext(ctx, command); err != nil {
			return err
		}
	}
	// Explicit PUBLIC revocations are not enough when the migration login
	// has custom ALTER DEFAULT PRIVILEGES for other runtime roles.
	var unexpectedGrant bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (
	    SELECT FROM pg_namespace n
	    CROSS JOIN LATERAL aclexplode(COALESCE(n.nspacl,acldefault('n',n.nspowner))) acl
	    WHERE n.nspname='fugue_platform_ownership' AND acl.grantee<>n.nspowner
	    UNION ALL
	    SELECT FROM pg_class c
	    CROSS JOIN LATERAL aclexplode(COALESCE(c.relacl,acldefault('r',c.relowner))) acl
	    WHERE c.relnamespace=to_regnamespace('fugue_platform_ownership') AND c.relkind='r' AND acl.grantee<>c.relowner
	    UNION ALL
	    SELECT FROM pg_proc p
	    CROSS JOIN LATERAL aclexplode(COALESCE(p.proacl,acldefault('f',p.proowner))) acl
	    WHERE p.pronamespace=to_regnamespace('fugue_platform_ownership') AND acl.grantee<>p.proowner
	)`).Scan(&unexpectedGrant); err != nil {
		return err
	}
	if unexpectedGrant {
		return fmt.Errorf("default database privileges would grant platform recovery standby access")
	}
	return tx.Commit()
}
