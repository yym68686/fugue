package artifactcontent

import (
	"encoding/json"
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
	repository := NewRepository(func(err error) error { return err }, nil)
	artifact := model.PlatformArtifact{ID: "artifact-a", ScopeKey: "global", Status: model.PlatformArtifactStatusValidated, ContentHash: "same-claimed-hash", Content: map[string]any{"payload": strings.Repeat("a", 2048)}, Metadata: map[string]string{"policy_digest": "original"}}
	for i := 0; i < 3; i++ {
		if i == 1 {
			artifact.Status = model.PlatformArtifactStatusDraft
			artifact.Metadata["policy_digest"] = "changed"
		}
		if i == 2 {
			artifact.Content["payload"] = strings.Repeat("b", 2048)
		}
		body, err := json.Marshal(artifact.Content)
		if err != nil {
			t.Fatal(err)
		}
		metadata, err := json.Marshal(artifact.Metadata)
		if err != nil {
			t.Fatal(err)
		}
		row := sqlmock.NewRows([]string{
			"id", "artifact_kind", "scope_key", "scope_json", "schema_version", "generation", "generation_sequence", "status", "content_hash",
			"content_json", "validation_results_json", "compatibility_floor", "metadata_json",
			"created_by_type", "created_by_id", "provenance_json", "created_at", "updated_at",
		}).AddRow(artifact.ID, "", artifact.ScopeKey, []byte("{}"), "", "", 0, artifact.Status, artifact.ContentHash,
			body, []byte("[]"), "", metadata, "", "", []byte("{}"), artifact.CreatedAt, artifact.UpdatedAt)
		mock.ExpectQuery("SELECT artifact").WillReturnRows(row)
		got, err := repository.ScanArtifact(db.QueryRow("SELECT artifact"), Decode)
		if err != nil || got.Status != artifact.Status || !reflect.DeepEqual(got.Metadata, artifact.Metadata) || !reflect.DeepEqual(got.Content, artifact.Content) {
			t.Fatal("database observation replaced by stale cached authority/content", err)
		}
		got.Content["payload"] = "caller mutation"
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
