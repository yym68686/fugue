package store

import (
	"context"
	"database/sql"
	"fugue/internal/model"
	"fugue/internal/schemamigrate"
	"fugue/internal/testkit"
	"os"
	"strings"
	"testing"
)

func TestImageRetirementPostgresArchive(t *testing.T) {
	dsn := os.Getenv("FUGUE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("isolated PostgreSQL required")
	}
	testkit.Require(t, strings.Contains(dsn, "fugue_test"), "test database required")

	db, err := sql.Open("pgx", dsn)
	mustNoErr(t, err)
	defer db.Close()
	s := &Store{db: db, databaseURL: dsn}
	tx, err := db.BeginTx(context.Background(), nil)
	mustNoErr(t, err)
	if _, err = s.applyPostgresSchemaTx(context.Background(), tx); err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	testkit.NoErr(t, tx.Commit())
	for i := 0; i < 2; i++ {
		mustNoErr(t, schemamigrate.MigrateImageRetirement(context.Background(), dsn))
	}
	digest := "sha256:" + strings.Repeat("c", 64)
	im, err := s.UpsertImage(model.Image{ImageRef: "registry.example/archive@" + digest, CanonicalDigest: digest, LifecycleState: model.ImageLifecycleDeleting})
	mustNoErr(t, err)
	defer s.db.Exec(`DELETE FROM fugue_image_retirements WHERE image_id=$1`, im.ID)
	if _, err = s.db.Exec(`DELETE FROM fugue_images WHERE id=$1`, im.ID); err != nil {
		t.Fatal(err)
	}
	rows, err := s.ListImagesWithRetirementAuthority()
	mustNoErr(t, err)
	found := false
	for _, row := range rows {
		if row.ID == im.ID && row.CanonicalDigest == digest {
			found = true
		}
	}
	testkit.Require(t, found, "retirement authority disappeared with metadata")
}
