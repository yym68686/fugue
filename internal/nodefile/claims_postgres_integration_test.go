package nodefile

import (
	"database/sql"
	_ "embed"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

//go:embed testdata/mutation_claims.sql
var mutationClaimFixtureSchema string

func TestPostgresMutationClaimAcrossIndependentExecutors(t *testing.T) {
	if os.Getenv("FUGUE_NODE_FILE_DISPOSABLE_PG") != "1" {
		t.Skip("requires a fresh local fixture PostgreSQL")
	}
	// No externally supplied DSN. The runner must share only the fixture's
	// Unix socket with this test, and the database is deliberately nonstandard.
	const dsn = "host=/fixture-pg port=5432 dbname=fugue_node_file_fixture user=fixture sslmode=disable"
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(t.Context(), mutationClaimFixtureSchema); err != nil {
		t.Fatal(err)
	}
	second, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	defer db.Close()
	a, _, _ := dispatchFixture(Remove)
	binding := a.binding
	var wg sync.WaitGroup
	var accepted atomic.Int32
	for i := range 24 {
		executor := db
		if i%2 == 1 {
			executor = second
		}
		wg.Go(func() {
			claimed, err := (PostgresMutationClaims{DB: executor}).ClaimMutation(t.Context(), binding)
			if err != nil {
				t.Errorf("could not establish claim: %v", err)
			}
			if claimed {
				accepted.Add(1)
			}
		})
	}
	wg.Wait()
	if accepted.Load() != 1 {
		t.Fatalf("claimed one grant %d times", accepted.Load())
	}
	_ = db.Close()
	replacement, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer replacement.Close()
	if got, err := (PostgresMutationClaims{DB: replacement}).ClaimMutation(t.Context(), binding); got || err != nil {
		t.Fatalf("a replacement accepted an already claimed grant: %v, %v", got, err)
	}
	binding.GrantID = "never-claimed-expired"
	binding.IssuedAt = time.Now().Add(-10 * time.Second)
	binding.ExpiresAt = binding.IssuedAt.Add(time.Second)
	if got, err := (PostgresMutationClaims{DB: replacement}).ClaimMutation(t.Context(), binding); got || err != nil {
		t.Fatalf("storage accepted an expired grant: %v, %v", got, err)
	}
}
