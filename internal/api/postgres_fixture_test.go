package api

import (
	"database/sql"
	"path/filepath"
	"testing"

	"fugue/internal/store"
	"fugue/internal/testkit"
	"fugue/internal/testpostgres"
)

func openStoreTestSQL(t testing.TB, fixture string) *sql.DB {
	t.Helper()
	testkit.Require(t, fixture != "", "SQL access requires a named store fixture")
	db := testkit.Must(sql.Open("pgx", testpostgres.Database(t, fixture)))(t)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func newStoreTestDatabase(t testing.TB, fixture string) *store.Store {
	t.Helper()
	s := store.New(testpostgres.Database(t, fixture))
	t.Cleanup(func() { _ = s.Close() })
	if !filepath.IsAbs(fixture) {
		s.ConfigureDataBlobDir(t.TempDir())
	} else {
		s.ConfigureDataBlobDir(filepath.Join(filepath.Dir(fixture), "data-blobs"))
	}
	testkit.NoErr(t, s.Init(), "init isolated PostgreSQL store")
	s.ConfigureDatabasePool(0, 0)
	return s
}
