package backupworker

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"fugue/internal/model"
)

func TestLegacyFileArchiveRequiresAnApplicationBinding(t *testing.T) {
	dir := t.TempDir()
	app := model.App{ID: "a", Name: "same-name"}
	t.Setenv("FUGUE_BACKUP_PERSISTENT_STORAGE_ROOT", dir)
	t.Setenv("FUGUE_BACKUP_PERSISTENT_STORAGE_APP_ID", "")
	if _, ok := PersistentStorageSourceRoot(app); ok {
		t.Fatal("shared mount authorized by configuration alone")
	}
	t.Setenv("FUGUE_BACKUP_PERSISTENT_STORAGE_APP_ID", app.ID)
	if got, ok := PersistentStorageSourceRoot(app); !ok || got != dir {
		t.Fatal(got)
	}
	app.ID = "b"
	if _, ok := PersistentStorageSourceRoot(app); ok {
		t.Fatal("another service was authorized")
	}
	t.Setenv("FUGUE_BACKUP_PERSISTENT_STORAGE_ROOT", filepath.Join(dir, "{app_id}"))
	if got, ok := PersistentStorageSourceRoot(app); !ok || got != filepath.Join(dir, app.ID) {
		t.Fatal(got)
	}
}

func TestServiceFileArchiveLimitsAndFinalization(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"file", "neighbor"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("data"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, limit := range []string{"entries", "file", "total", "manifest", "gzip-close"} {
		t.Run(limit, func(t *testing.T) {
			caps := serviceArchiveLimits
			switch limit {
			case "entries":
				caps.entries = 1
			case "file":
				caps.fileBytes = 3
			case "total":
				caps.logicalBytes = 7
			case "manifest":
				caps.manifestBytes = 40
			case "gzip-close":
				caps.scratchBytes = 10
			}
			if _, _, err := writeFileArchive(t.Context(), dir, filepath.Join(t.TempDir(), "archive"), caps); !errors.Is(err, errArchiveLimit) {
				t.Fatal("limit was not enforced", err)
			}
		})
	}
	if err := os.Symlink("../other-service", filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := writeFileArchive(t.Context(), dir, filepath.Join(t.TempDir(), "archive"), serviceArchiveLimits); err == nil {
		t.Fatal("escaped source root")
	}
}
