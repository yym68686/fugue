package controller

import (
	"database/sql"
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

func seedControllerStoreTenant(t testing.TB, fixture, tenantID string) {
	t.Helper()
	db := openStoreTestSQL(t, fixture)
	testkit.NoErr(t, testkit.Err(db.Exec(`INSERT INTO fugue_tenants(id,name,slug,status,created_at,updated_at)
VALUES ($1,$1,$1,'active',now(),now())`, tenantID)), "seed tenant for synthetic identity")
}

func newStoreTestDatabase(t testing.TB, fixture string) *store.Store {
	t.Helper()
	s := store.New(testpostgres.Database(t, fixture))
	t.Cleanup(func() { _ = s.Close() })
	s.ConfigureDataBlobDir(t.TempDir())
	testkit.NoErr(t, s.Init(), "init isolated PostgreSQL store")
	s.ConfigureDatabasePool(0, 0)
	return s
}
