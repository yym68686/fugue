package schemamigrate

import (
	"context"
	"fugue/internal/testkit"
	"net/url"
	"os"
	"strings"
	"testing"
)

func TestCompilerInputCodecSchemaIsIdempotentAndRollbackCompatible(t *testing.T) {
	dsn := os.Getenv("FUGUE_MEMORY_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires disposable PostgreSQL")
	}
	u, err := url.Parse(dsn)
	testkit.Require(t, !(err != nil || u.Hostname() != "127.0.0.1" || !strings.Contains(u.Path, "fugue_test")), "disposable loopback only")
	ctx := context.Background()
	testkit.NoErr(t, MigrateBoundedContent(ctx, dsn))
	for i := 0; i < 2; i++ {
		testkit.NoErr(t, MigrateCompilerInputCodec(ctx, dsn))
	}
	// The previous schema release's migration does not contract v2 admission.
	testkit.NoErr(t, MigrateBoundedContent(ctx, dsn))
	db, err := openDatabase(dsn)
	testkit.NoErr(t, err)
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	testkit.NoErr(t, err)
	defer tx.Rollback()
	if _, err = tx.Exec(`INSERT INTO fugue_platform_input_manifests VALUES('sha256:'||repeat('a',64),'runtime-snapshot-json-chunk-codec-v2',100,100,1,now())`); err != nil {
		t.Fatal(err)
	}
	// Unknown formats remain rejected; rollback removes the synthetic row.
	if _, err = tx.Exec(`INSERT INTO fugue_platform_input_manifests VALUES('sha256:'||repeat('b',64),'unknown',100,100,1,now())`); err == nil {
		t.Fatal("unknown format accepted")
	}
	testkit.NoErr(t, tx.Rollback())
	var validated bool
	if err = db.QueryRow(`SELECT convalidated FROM pg_constraint WHERE conrelid='fugue_platform_input_manifests'::regclass AND conname='fugue_platform_input_manifests_format_check'`).Scan(&validated); err != nil || !validated {
		t.Fatal("constraint not validated", err)
	}
}
