package store

import (
	"reflect"
	"strings"
	"testing"

	"fugue/internal/model"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestPlatformArtifactScanDoesNotCacheAuthorityOrClaimedHash(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	artifact := model.PlatformArtifact{ID: "artifact-a", ScopeKey: "global", Status: model.PlatformArtifactStatusValidated, ContentHash: "same-claimed-hash", Content: map[string]any{"payload": strings.Repeat("a", 2048)}, Metadata: map[string]string{"policy_digest": "original"}}
	for i := 0; i < 3; i++ {
		if i == 1 {
			artifact.Status = model.PlatformArtifactStatusDraft
			artifact.Metadata["policy_digest"] = "changed"
		}
		if i == 2 {
			artifact.Content["payload"] = strings.Repeat("b", 2048)
		}
		mock.ExpectQuery("SELECT artifact").WillReturnRows(platformArtifactEnsureRows(t, artifact))
		got, err := scanPlatformArtifact(db.QueryRow("SELECT artifact"))
		if err != nil || got.Status != artifact.Status || !reflect.DeepEqual(got.Metadata, artifact.Metadata) || !reflect.DeepEqual(got.Content, artifact.Content) {
			t.Fatal("database observation replaced by stale cached authority/content", err)
		}
		got.Content["payload"] = "caller mutation"
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
