package schemamigrate

import (
	"context"
	"database/sql"
	"net/url"
	"strings"
	"testing"

	"fugue/internal/testkit"
	"fugue/internal/testpostgres"
)

func TestNodeWorkerPublicationWindowMigration(t *testing.T) {
	t.Run("empty and idempotent", func(t *testing.T) {
		ctx := context.Background()
		dsn := testpostgres.Database(t, "")
		db := testkit.Must(sql.Open("pgx", dsn))(t)
		defer db.Close()
		testkit.NoErr(t, MigrateNodeWorkerPublicationWindow(ctx, dsn))
		var entries int
		if err := db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM fugue_node_worker_publication_windows) +
			(SELECT count(*) FROM fugue_node_worker_publication_settlements)`).Scan(&entries); err != nil || entries != 0 {
			t.Fatalf("an inert migration must create empty tables: entries=%d, err=%v", entries, err)
		}
		digest := "sha256:" + strings.Repeat("a", 64)
		testkit.NoErr(t, testkit.Err(db.ExecContext(ctx, `INSERT INTO fugue_node_worker_publication_windows VALUES ('global',$1,$1,now())`, digest)))
		testkit.NoErr(t, testkit.Err(db.ExecContext(ctx, `INSERT INTO fugue_node_worker_publication_settlements VALUES ($1,$1,$1,now(),'{}')`, digest)))
		testkit.NoErr(t, MigrateNodeWorkerPublicationWindow(ctx, dsn), "rerun")
		if err := db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM fugue_node_worker_publication_windows) +
			(SELECT count(*) FROM fugue_node_worker_publication_settlements)`).Scan(&entries); err != nil || entries != 2 {
			t.Fatalf("migration discarded stored evidence: entries=%d, err=%v", entries, err)
		}
	})
	t.Run("does not adopt a partial schema", func(t *testing.T) {
		ctx := context.Background()
		dsn := testpostgres.Database(t, "")
		db := testkit.Must(sql.Open("pgx", dsn))(t)
		defer db.Close()
		// The CI template is already initialized by MigrateAll. Isolate the
		// cold/partial schema cases from its correctly installed public tables.
		const schema = "node_worker_publication_partial"
		testkit.NoErr(t, testkit.Err(db.ExecContext(ctx, `CREATE SCHEMA node_worker_publication_partial`)))
		testkit.NoErr(t, testkit.Err(db.ExecContext(ctx, `CREATE TABLE node_worker_publication_partial.fugue_node_worker_publication_windows (unexpected text)`)))
		scoped := testkit.Must(url.Parse(dsn))(t)
		params := scoped.Query()
		params.Set("search_path", schema)
		scoped.RawQuery = params.Encode()
		if err := MigrateNodeWorkerPublicationWindow(ctx, scoped.String()); err == nil || !strings.Contains(err.Error(), "incomplete") {
			t.Fatalf("partial schema was adopted: %v", err)
		}
		var absent bool
		if err := db.QueryRowContext(ctx, `SELECT to_regclass('node_worker_publication_partial.fugue_node_worker_publication_settlements') IS NULL`).Scan(&absent); err != nil || !absent {
			t.Fatalf("migration should leave partial schema untouched: absent=%v, err=%v", absent, err)
		}
	})
}
