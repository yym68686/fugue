package schemamigrate

import (
	"context"
	"database/sql"
	"fmt"
	"fugue/internal/testkit"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
)

func TestHostedProposalStorageRejectsLegacyPublish(t *testing.T) {
	dsn := os.Getenv("FUGUE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires disposable local PostgreSQL")
	}
	u, err := url.Parse(dsn)
	testkit.Require(t, !(err != nil || u.Hostname() != "127.0.0.1" || !strings.HasPrefix(u.Path, "/fugue_test")), "disposable local PostgreSQL required")
	db, err := sql.Open("pgx", dsn)
	testkit.NoErr(t, err)
	defer db.Close()
	schema := fmt.Sprintf("proposal_guard_%d", time.Now().UnixNano())
	testkit.NoErr(t, testkit.Err(db.Exec("CREATE SCHEMA "+schema)))
	defer db.Exec("DROP SCHEMA " + schema + " CASCADE")
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	local, err := sql.Open("pgx", u.String())
	testkit.NoErr(t, err)
	defer local.Close()
	for _, sql := range []string{"CREATE TABLE fugue_platform_artifacts(artifact_kind text NOT NULL,status text NOT NULL)", "CREATE TABLE fugue_platform_artifact_releases(artifact_kind text NOT NULL)"} {
		testkit.NoErr(t, testkit.Err(local.Exec(sql)))
	}
	busy, err := local.Begin()
	testkit.NoErr(t, err)
	defer busy.Rollback()
	testkit.NoErr(t, testkit.Err(busy.Exec("SELECT * FROM fugue_platform_artifact_releases")))
	testkit.Require(t, MigrateHostedProposalGuards(context.Background(), u.String()) != nil, "waited for or ignored busy publication table")
	busy.Rollback()
	for i := 0; i < 2; i++ {
		testkit.NoErr(t, MigrateHostedProposalGuards(context.Background(), u.String()))
	}
	// Installing the continuation journal twice must not mint even one
	// hostname decision or receipt for a legacy writer. The lookup is by
	// hostname, not a rewrite of a global release or member roster.
	var ready bool
	if err = local.QueryRow(`SELECT EXISTS (
 SELECT 1 FROM pg_index WHERE indexrelid=to_regclass('fugue_hosted_directory_by_host')
 AND indrelid=to_regclass('fugue_hosted_member_directory') AND indisready AND indisvalid
 AND pg_get_indexdef(indexrelid, 1, true)='hostname')
 AND NOT EXISTS (SELECT 1 FROM fugue_hosted_membership_rebinds)
 AND NOT EXISTS (SELECT 1 FROM fugue_worker_reporter_heads)
 AND NOT EXISTS (SELECT 1 FROM fugue_hosted_selections)
 AND NOT EXISTS (SELECT 1 FROM fugue_hosted_selection_receipts)`).Scan(&ready); err != nil || !ready {
		t.Fatalf("continuation migration: ready=%v err=%v", ready, err)
	}
	for _, sql := range []string{"INSERT INTO fugue_platform_artifacts VALUES ('hosted_path_proposal','draft')", "INSERT INTO fugue_platform_artifacts VALUES ('edge_route_bundle','validated')", "INSERT INTO fugue_platform_artifact_releases VALUES ('edge_route_bundle')"} {
		testkit.NoErr(t, testkit.Err(local.Exec(sql)))
	}
	for _, sql := range []string{"UPDATE fugue_platform_artifacts SET status='validated' WHERE artifact_kind='hosted_path_proposal'", "INSERT INTO fugue_platform_artifact_releases VALUES ('hosted_path_proposal')"} {
		testkit.WantErr(t, testkit.Err(local.Exec(sql)), "legacy publication path admitted proposal")
	}
}
