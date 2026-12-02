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

func TestJournalTunnelDoesNotReplaceTLSIdentity(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.json")
	const dns = "db.fixture.invalid"
	for _, tc := range []struct {
		host, mode, loopback string
		perm                 os.FileMode
		allowed              bool
	}{
		{dns, "verify-full", "127.0.0.1", 0600, true},
		{dns, "verify-full", "::1", 0600, true},
		{dns, "verify-full", "192.0.2.10", 0600, false},
		{dns, "verify-full", "localhost", 0600, false},
		{"127.0.0.1", "verify-full", "127.0.0.1", 0600, false},
		{dns, "require", "127.0.0.1", 0600, false},
		{dns, "verify-full", "127.0.0.1", 0644, false},
	} {
		raw := `{"cluster":"fixture","database":"postgresql://intake@` + tc.host +
			`:15432/fixture?sslmode=` + tc.mode + `","loopbackAddress":"` + tc.loopback + `"}`
		if err := os.WriteFile(path, []byte(raw), tc.perm); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(path, tc.perm); err != nil {
			t.Fatal(err)
		}
		cfg, _, err := LoadJournalIntakeEndpoint(path)
		if !tc.allowed {
			if err == nil {
				t.Errorf("accepted an invalid journal tunnel: %+v", tc)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Host != dns || cfg.TLSConfig.ServerName != dns || cfg.TLSConfig.InsecureSkipVerify || cfg.Port != 15432 {
			t.Fatal("tunnel changed the verified identity or destination port")
		}
		if found, err := cfg.LookupFunc(t.Context(), dns); err != nil || len(found) != 1 || found[0] != tc.loopback {
			t.Fatalf("tunnel lookup: %v %v", found, err)
		}
		if _, err := cfg.LookupFunc(t.Context(), "other.fixture.invalid"); err == nil {
			t.Fatal("tunnel accepted an unrelated endpoint")
		}
	}
}
