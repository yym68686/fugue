package main

import (
	"database/sql"
	"strings"
	"testing"

	"fugue/internal/testkit"
	"fugue/internal/testpostgres"
)

// Cover the entire migration sequence after provisioning a read-only export
// source. No other test or production database is a valid target.
func TestSchemaReplayWithBackupSource(t *testing.T) {
	dsn := testpostgres.Database(t, "")
	db := testkit.Must(sql.Open("pgx", dsn))(t)
	defer db.Close()
	ctx := t.Context()
	exec := func(statement string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	const reader = "fugue_backup_execution_source"
	const marker = "COMMENT ON ROLE " + reader + " IS 'fugue.backup-execution-source/v1:11111111-2222-4333-8444-555555555555'"
	exec("CREATE ROLE " + reader + " LOGIN NOINHERIT CONNECTION LIMIT 4")
	defer func() {
		if _, err := db.Exec("DROP OWNED BY " + reader + "; DROP ROLE " + reader); err != nil {
			t.Error(err)
		}
	}()
	var database string
	testkit.NoErr(t, db.QueryRow("SELECT quote_ident(current_database())").Scan(&database))
	exec("ALTER ROLE " + reader + " IN DATABASE " + database + " SET default_transaction_read_only=on")
	exec("GRANT USAGE ON SCHEMA fugue_workspace_maintenance, fugue_workspace_transfer_expiry, fugue_workspace_upload_origin, fugue_platform_ownership TO " + reader)
	exec("GRANT SELECT ON fugue_workspace_upload_origin.uploads, fugue_platform_ownership.route_projection_install_intent TO " + reader)
	if err := migrateSchema(ctx, dsn); err == nil || !strings.Contains(err.Error(), "unexpected workspace maintenance standby") {
		t.Fatalf("unbound login with a matching name accepted or wrong refusal: %v", err)
	}
	exec(marker)
	testkit.NoErr(t, migrateSchema(ctx, dsn), "registered backup source blocked an upgrade")
	for _, tc := range []struct{ name, grant, revoke, want string }{
		{"namespace create", "CREATE ON SCHEMA fugue_workspace_maintenance", "", "unexpected workspace maintenance standby"},
		{"execute", "EXECUTE ON FUNCTION fugue_workspace_transfer_expiry.list_v1(text,timestamptz,uuid)", "", "unexpected workspace transfer-expiry"},
		{"upload write", "UPDATE ON fugue_workspace_upload_origin.uploads", "", "unexpected workspace upload origin"},
		{"installer execute", "EXECUTE ON FUNCTION fugue_platform_ownership.install_route_projection_v1(bytea,bytea)", "", "unexpected database privileges"},
		{"installer write", "UPDATE ON fugue_platform_ownership.route_projection_install_intent", "", "unexpected database privileges"},
		{"grant option", "SELECT ON fugue_workspace_upload_origin.uploads", "GRANT OPTION FOR ", "unexpected workspace upload origin"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sql := "GRANT " + tc.grant + " TO " + reader
			if tc.revoke != "" {
				sql += " WITH GRANT OPTION"
			}
			exec(sql)
			err := migrateSchema(ctx, dsn)
			exec("REVOKE " + tc.revoke + tc.grant + " FROM " + reader)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("excess privilege was accepted or blocked at the wrong step: %v", err)
			}
		})
	}
	testkit.NoErr(t, migrateSchema(ctx, dsn), "replay after revocation")
}
