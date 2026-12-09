package schemamigrate

import (
	"context"
	"fugue/internal/testkit"
	"net/url"
	"os"
	"strings"
	"testing"
)

func TestCompilerInputSeparatedSchemaIdempotenceAndCompatibility(t *testing.T) {
	dsn := os.Getenv("FUGUE_MEMORY_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires disposable PostgreSQL")
	}
	u, err := url.Parse(dsn)
	testkit.Require(t, !(err != nil || u.Hostname() != "127.0.0.1" || !strings.Contains(u.Path, "fugue_test")), "disposable loopback only")
	for _, migrate := range []func(context.Context, string) error{MigrateBoundedContent, MigrateCompilerInputCodec, MigrateCompilerInputShared, MigrateCompilerInputSeparated, MigrateCompilerInputSeparated, MigrateCompilerInputCodec, MigrateCompilerInputShared, MigrateBoundedContent, MigrateCompilerInputSeparated} {
		testkit.NoErr(t, migrate(t.Context(), dsn))
	}
	db, err := openDatabase(dsn)
	testkit.NoErr(t, err)
	defer db.Close()
	tx, err := db.BeginTx(t.Context(), nil)
	testkit.NoErr(t, err)
	defer tx.Rollback()
	testkit.NoErr(t, VerifyCompilerInputSeparated(t.Context(), tx))
	if _, err = tx.Exec(`ALTER TABLE fugue_platform_input_component_refs DROP CONSTRAINT fugue_platform_input_component_refs_pack_id_fkey`); err != nil {
		t.Fatal(err)
	}
	if err := VerifyCompilerInputSeparated(t.Context(), tx); err == nil {
		t.Fatal("missing barrier accepted")
	}
}
