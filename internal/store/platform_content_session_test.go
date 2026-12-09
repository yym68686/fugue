package store

import (
	"encoding/json"
	"fugue/internal/testkit"
	"reflect"
	"strings"
	"testing"
)

func TestPlatformReadSessionPostgresFreshAuthorityAndActualBody(t *testing.T) {
	s := artifactReadTestStore(t)
	raw, _ := json.Marshal(map[string]any{"payload": strings.Repeat("original", 2048)})
	if _, err := s.db.Exec(`INSERT INTO fugue_platform_artifacts(id,generation,content_json) VALUES('session-artifact','session-generation',$1)`, raw); err != nil {
		t.Fatal(err)
	}
	read := s.NewPlatformArtifactReadSession()
	if _, err := read("  "); err != ErrInvalidInput {
		t.Fatal("blank ID semantics changed", err)
	}
	first, err := read(" session-artifact ")
	mustNoErr(t, err)
	second, err := read("session-artifact")
	mustNoErr(t, err)
	testkit.Require(t, reflect.ValueOf(first.Content).Pointer() == reflect.ValueOf(second.Content).Pointer(), "body not reused")
	if _, err := s.db.Exec(`UPDATE fugue_platform_artifacts SET status='draft',metadata_json='{"binding":"changed"}',provenance_json='{"signature":"revoked"}' WHERE id='session-artifact'`); err != nil {
		t.Fatal(err)
	}
	fresh, err := read("session-artifact")
	testkit.Require(t, !(err != nil || fresh.Status != "draft" || fresh.Metadata["binding"] != "changed" || fresh.Provenance.Signature != "revoked"), "authority cached", err)
	first.Content["payload"] = "caller mutation"
	fresh, err = read("session-artifact")
	testkit.Require(t, !(err != nil || fresh.Content["payload"] == "caller mutation"), "mutation accepted", err)
	if _, err := s.db.Exec(`UPDATE fugue_platform_artifacts SET content_json='{"payload":"changed"}' WHERE id='session-artifact'`); err != nil {
		t.Fatal(err)
	}
	fresh, err = read("session-artifact")
	testkit.Require(t, !(err != nil || fresh.Content["payload"] != "changed" || fresh.ContentHash != first.ContentHash), "claimed hash hid actual content change", err)
	if _, err := s.db.Exec(`DELETE FROM fugue_platform_artifacts WHERE id='session-artifact'`); err != nil {
		t.Fatal(err)
	}
	if _, err = read("session-artifact"); err != ErrNotFound {
		t.Fatal("deleted artifact cached", err)
	}
}
