package livediagnostics

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"
)

func TestEnvironmentCatalogMatchesRunnerProtocol(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/environments/production/diagnostics/catalog.json")
	if err != nil {
		t.Fatal(err)
	}
	var envelope struct {
		Catalog json.RawMessage `json:"catalog"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		t.Fatal(err)
	}
	resolved := bytes.ReplaceAll(envelope.Catalog, []byte(`"$runner"`), []byte(`"registry.example/diagnostics@sha256:`+strings.Repeat("a", 64)+`"`))
	var catalog Catalog
	if err := DecodeStrict(resolved, &catalog); err != nil {
		t.Fatal(err)
	}
	if err := catalog.Validate(); err != nil {
		t.Fatal(err)
	}
}
