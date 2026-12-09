package datacontract

import (
	"fugue/internal/testkit"
	"testing"

	"fugue/internal/store"
	"fugue/internal/testpostgres"
)

func newStoreTestDatabase(t testing.TB, fixture string) *store.Store {
	t.Helper()
	s := store.New(testpostgres.Database(t, fixture))
	t.Cleanup(func() { _ = s.Close() })
	s.ConfigureDataBlobDir(t.TempDir())
	testkit.NoErr(t, s.Init(), "init isolated PostgreSQL store")
	return s
}
