package store

import (
	"context"
	"database/sql"
	"net/url"
	"os"
	"strings"
	"testing"

	"fugue/internal/schemamigrate"
	"fugue/internal/testkit"
)

func TestBootstrapBatchPostgresIntegration(t *testing.T) {
	address := os.Getenv("FUGUE_TEST_DATABASE_URL")
	if address == "" {
		t.Skip("set FUGUE_TEST_DATABASE_URL for disposable PostgreSQL integration")
	}
	u, err := url.Parse(address)
	testkit.Require(t, !(err != nil || u.Hostname() != "127.0.0.1" || !strings.Contains(u.Path, "fugue_test")), "requires a disposable loopback fugue_test database")
	db := testkit.Must(sql.Open("pgx", address))(t)
	defer db.Close()
	s := &Store{db: db, databaseURL: address}
	ctx := context.Background()
	tx := testkit.Must(db.BeginTx(ctx, nil))(t)
	defer tx.Rollback()
	testkit.NoErr(t, testkit.Err(s.applyPostgresSchemaTx(ctx, tx)))
	testkit.NoErr(t, tx.Commit())
	for _, migrate := range []func(context.Context, string) error{
		schemamigrate.MigratePlatformState,
		schemamigrate.MigrateImageCacheManifestGraph,
		schemamigrate.MigrateEdgeInstanceFencing,
		schemamigrate.MigrateSourceUploadSessions,
	} {
		testkit.NoErr(t, migrate(ctx, address))
	}
	testkit.NoErr(t, s.Init())
}
