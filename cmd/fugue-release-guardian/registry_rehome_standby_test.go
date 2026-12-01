package main

import (
	"context"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"fugue/internal/productioncontrol"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

func TestRegistryRehomeStandbyRejectsActiveInputs(t *testing.T) {
	profile := filepath.Join(t.TempDir(), "standby.json")
	digest := "sha256:" + strings.Repeat("a", 64)
	if err := runRegistryRehomeAdmissionStandby(t.Context(), []string{profile, digest, digest}, io.Discard); err == nil ||
		!strings.Contains(err.Error(), "usage:") {
		t.Fatalf("standby accepted active invocation: %v", err)
	}
	const base = `{"journalFile":"/private/journal.json","admissionCABundleFile":"/private/ca.crt","tlsCertificateFile":"/private/tls.crt","tlsPrivateKeyFile":"/private/tls.key","listenAddress":"0.0.0.0:8443","admissionEndpoint":"https://standby.example.test/registry-rehome-admission"`
	for _, extra := range []string{`,"cutover":{}`, `,"permissions":{}`, `,"observerPublicKey":null`, `,"intentDigest":"fixture"`, `,"listenAddress":"127.0.0.1:8443"`} {
		if err := os.WriteFile(profile, []byte(base+extra+"}"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := runRegistryRehomeAdmissionStandby(t.Context(), []string{profile}, io.Discard); err == nil ||
			!strings.Contains(err.Error(), "invalid registry rehome standby profile") {
			t.Fatalf("standby profile %s reached listener setup: %v", extra, err)
		}
	}
}

func TestRegistryRehomeStandbyFailsClosedOverTLS(t *testing.T) {
	h := registryRehomeStandbyHandler(func(ctx context.Context) error {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("readiness database verification has no deadline")
		}
		return errors.New("private connection failure")
	})
	server := httptest.NewTLSServer(h)
	t.Cleanup(server.Close)
	cert := server.Certificate()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})
	chain := [][]byte{cert.Raw}
	if err := verifyRegistryRehomeAdmissionCertificate(chain, ca, server.URL+"/registry-rehome-admission"); err != nil {
		t.Fatalf("TLS with pinned identity failed: %v", err)
	}
	if err := verifyRegistryRehomeAdmissionCertificate(chain, ca, "https://wrong.example.test/registry-rehome-admission"); err == nil {
		t.Fatal("standby accepted an unrelated certificate identity")
	}
	if err := verifyRegistryRehomeAdmissionCertificate(chain, nil, server.URL); err == nil {
		t.Fatal("standby accepted a missing CA")
	}
	for _, tc := range []struct {
		method, path string
		code         int
	}{
		{http.MethodGet, "/standbyz", http.StatusServiceUnavailable},
		{http.MethodPost, "/standbyz", http.StatusMethodNotAllowed},
		{http.MethodGet, "/healthz", http.StatusNotFound},
		{http.MethodPost, "/registry-rehome-admission", http.StatusNotFound},
	} {
		req, err := http.NewRequestWithContext(t.Context(), tc.method, server.URL+tc.path, strings.NewReader(`{"request":{"uid":"fixture"}}`))
		if err != nil {
			t.Fatal(err)
		}
		res, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil || res.StatusCode != tc.code || strings.Contains(string(body), "private connection failure") {
			t.Fatalf("%s %s returned %d, %q, %v", tc.method, tc.path, res.StatusCode, body, err)
		}
	}
	res := httptest.NewRecorder()
	registryRehomeStandbyHandler(func(context.Context) error { return nil }).ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/standbyz", nil))
	if res.Code != http.StatusOK || res.Body.String() != "standby: no admission authority\n" {
		t.Fatalf("healthy standby probe returned %d, %q", res.Code, res.Body.String())
	}
}

func TestRegistryRehomeStandbyPostgresReader(t *testing.T) {
	dsn := os.Getenv("FUGUE_TEST_REHOME_STANDBY_DATABASE_URL")
	if dsn == "" {
		t.Skip("set FUGUE_TEST_REHOME_STANDBY_DATABASE_URL to an empty disposable database")
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal("invalid standby test database configuration")
	}
	admin := stdlib.OpenDB(*cfg)
	t.Cleanup(func() { _ = admin.Close() })
	var occupied bool
	if err := admin.QueryRowContext(t.Context(), `SELECT to_regnamespace('fugue_control') IS NOT NULL`).Scan(&occupied); err != nil || occupied {
		t.Fatalf("standby fixture requires an empty disposable database: %v", err)
	}
	if err := productioncontrol.ApplySchema(t.Context(), admin); err != nil {
		t.Fatal(err)
	}
	const login = "fugue_fixture_standby_reader"
	exec := func(statement string) {
		t.Helper()
		if _, err := admin.ExecContext(t.Context(), statement); err != nil {
			t.Fatal(err)
		}
	}
	exec(`CREATE ROLE fugue_fixture_standby_reader LOGIN PASSWORD 'fugue-fixture-standby';
		CREATE ROLE fugue_fixture_standby_member NOLOGIN;
		GRANT USAGE ON SCHEMA fugue_control TO fugue_fixture_standby_reader;
		GRANT SELECT ON fugue_control.intents, fugue_control.approvals, fugue_control.resource_baselines,
			fugue_control.execution_claims, fugue_control.execution_results TO fugue_fixture_standby_reader`)
	cfg.User, cfg.Password = login, "fugue-fixture-standby"
	db := openRegistryRehomeJournalReader(cfg)
	t.Cleanup(func() { _ = db.Close() })
	if err := verifyRegistryRehomeStandbyReader(t.Context(), db, login); err != nil {
		t.Fatal(err)
	}
	if err := verifyRegistryRehomeStandbyReader(t.Context(), db, "different_login"); err == nil {
		t.Fatal("readiness accepted a different login")
	}
	for _, tc := range []struct{ name, grant, revoke string }{
		{"missing_required_select", `REVOKE SELECT ON fugue_control.execution_results FROM fugue_fixture_standby_reader`, `GRANT SELECT ON fugue_control.execution_results TO fugue_fixture_standby_reader`},
		{"column_level_writer", `GRANT INSERT (envelope) ON fugue_control.approvals TO fugue_fixture_standby_reader`, `REVOKE INSERT (envelope) ON fugue_control.approvals FROM fugue_fixture_standby_reader`},
		{"table_level_writer", `GRANT INSERT ON fugue_control.execution_claims TO fugue_fixture_standby_reader`, `REVOKE INSERT ON fugue_control.execution_claims FROM fugue_fixture_standby_reader`},
		{"can_create_objects", `GRANT CREATE ON SCHEMA fugue_control TO fugue_fixture_standby_reader`, `REVOKE CREATE ON SCHEMA fugue_control FROM fugue_fixture_standby_reader`},
		{"role_membership", `GRANT fugue_fixture_standby_member TO fugue_fixture_standby_reader`, `REVOKE fugue_fixture_standby_member FROM fugue_fixture_standby_reader`},
		{"login_revoked", `ALTER ROLE fugue_fixture_standby_reader NOLOGIN`, `ALTER ROLE fugue_fixture_standby_reader LOGIN`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec(tc.grant)
			defer exec(tc.revoke)
			if err := verifyRegistryRehomeStandbyReader(t.Context(), db, login); err == nil {
				t.Fatal("unsafe journal login was marked ready")
			}
		})
	}
	if err := verifyRegistryRehomeStandbyReader(t.Context(), db, login); err != nil {
		t.Fatalf("restored read-only login did not become ready: %v", err)
	}
}
