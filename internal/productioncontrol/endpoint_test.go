package productioncontrol

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestJournalIntakeDoesNotEnrollAnApprover(t *testing.T) {
	path := filepath.Join(t.TempDir(), "intake.json")
	writeProfile := func(mode string) {
		t.Helper()
		raw := `{"cluster":"fixture","database":"postgresql://intake@db.example.test/fugue?sslmode=` + mode + `"}`
		if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
	}
	writeProfile("verify-full")
	cfg, cluster, err := LoadJournalIntakeEndpoint(path)
	if err != nil || cluster != "fixture" || cfg.TLSConfig.ServerName != "db.example.test" {
		t.Fatalf("unexpected intake config: %s %v", cluster, err)
	}
	if _, _, _, err := LoadJournalEndpoint(path); err == nil || !strings.Contains(err.Error(), "owner public keys") {
		t.Fatalf("approval and execution loader accepted intake config: %v", err)
	}
	writeProfile("disable")
	if _, _, err := LoadJournalIntakeEndpoint(path); err == nil {
		t.Fatal("intent intake accepted plaintext PostgreSQL")
	}
}
