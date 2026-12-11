package datacontract

import (
	"fugue/internal/store"
	"fugue/internal/testkit"
	"fugue/internal/testpostgres"
	"testing"
)

func newStoreTestDatabase(t testing.TB, fixture string) *store.Store {
	t.Helper()
	s := store.New(testpostgres.Database(t, fixture))
	t.Cleanup(func() { _ = s.Close() })
	s.ConfigureDataBlobDir(t.TempDir())
	testkit.NoErr(t, s.Init(), "init isolated PostgreSQL store")
	return s
}
