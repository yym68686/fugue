package artifactcontent

import (
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testpostgres"
)

func TestPlatformArtifactContentPostgresDoesNotRewriteExistingBytes(t *testing.T) {
	conflict := errors.New("conflict")
	repository := NewRepository(func(err error) error { return err }, conflict)
	db, err := sql.Open("pgx", testpostgres.Database(t, "artifact-content"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tx, err := db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var waiterPID int
	if err := tx.QueryRow(`SELECT pg_backend_pid()`).Scan(&waiterPID); err != nil {
		t.Fatal(err)
	}
	// An incompressible payload exercises TOAST, not just small inline rows.
	var payload strings.Builder
	for range 2048 {
		payload.WriteString(model.NewID("content"))
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	content := model.PlatformArtifact{Content: map[string]any{"payload": payload.String()}, CreatedAt: now, UpdatedAt: now}
	content.ContentHash, err = Hash(content.Content)
	if err != nil {
		t.Fatal(err)
	}
	first, err := repository.Put(t.Context(), tx, content, false)
	if err != nil {
		t.Fatal(err)
	}
	var originalTuple, originalVersion string
	if err := tx.QueryRow(`SELECT ctid::text,xmin::text FROM fugue_platform_artifact_contents WHERE content_hash=$1`, content.ContentHash).Scan(&originalTuple, &originalVersion); err != nil {
		t.Fatal(err)
	}
	content.UpdatedAt = now.Add(time.Hour)
	content.CreatedAt = now.Add(time.Minute)
	for range 8 {
		got, err := repository.Put(t.Context(), tx, content, false)
		if err != nil || !got.CreatedAt.Equal(first.CreatedAt) || !got.UpdatedAt.Equal(first.UpdatedAt) {
			t.Fatal("duplicate content changed original timestamps", err)
		}
	}
	var currentTuple, currentVersion string
	if err := tx.QueryRow(`SELECT ctid::text,xmin::text FROM fugue_platform_artifact_contents WHERE content_hash=$1`, content.ContentHash).Scan(&currentTuple, &currentVersion); err != nil {
		t.Fatal(err)
	}
	if currentTuple != originalTuple || currentVersion != originalVersion {
		t.Fatal("duplicate immutable content allocated a replacement heap tuple")
	}
	// A competing insert may commit after ON CONFLICT's statement snapshot.
	// The waiter must read that winner without replacing its bytes or times.
	concurrent, err := db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer concurrent.Rollback()
	other := content
	other.Content = map[string]any{"concurrent": model.NewID("content")}
	other.ContentHash, err = Hash(other.Content)
	if err != nil {
		t.Fatal(err)
	}
	other.CreatedAt, other.UpdatedAt = now, now
	if _, err := repository.Put(t.Context(), concurrent, other, false); err != nil {
		t.Fatal(err)
	}
	type result struct {
		content model.PlatformArtifactContent
		err     error
	}
	complete := make(chan result, 1)
	other.UpdatedAt = now.Add(time.Hour)
	go func() {
		got, err := repository.Put(t.Context(), tx, other, false)
		complete <- result{got, err}
	}()
	waiting := false
	for until := time.Now().Add(200 * time.Millisecond); time.Now().Before(until); {
		if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM pg_locks WHERE pid=$1 AND locktype='transactionid' AND NOT granted)`, waiterPID).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if !waiting {
		_ = concurrent.Rollback()
		<-complete
		t.Fatal("competing insert did not wait for the original transaction")
	}
	if err := concurrent.Commit(); err != nil {
		t.Fatal(err)
	}
	got := <-complete
	if got.err != nil || got.content.ContentHash != other.ContentHash || !got.content.CreatedAt.Equal(now) || !got.content.UpdatedAt.Equal(now) {
		t.Fatal("concurrent committed original was not reused", got.err)
	}
	for _, corrupt := range []string{"payload", "size"} {
		if _, err := tx.Exec(`SAVEPOINT content_corruption`); err != nil {
			t.Fatal(err)
		}
		statement := `UPDATE fugue_platform_artifact_contents SET content_json='{"corrupt":true}' WHERE content_hash=$1`
		if corrupt == "size" {
			statement = `UPDATE fugue_platform_artifact_contents SET size_bytes=size_bytes+1 WHERE content_hash=$1`
		}
		if _, err := tx.Exec(statement, content.ContentHash); err != nil {
			t.Fatal(err)
		}
		if _, err := repository.Put(t.Context(), tx, content, true); !errors.Is(err, conflict) {
			t.Fatal("corrupt existing "+corrupt+" was overwritten", err)
		}
		if _, err := tx.Exec(`ROLLBACK TO SAVEPOINT content_corruption`); err != nil {
			t.Fatal(err)
		}
	}
}
