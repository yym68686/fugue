package main

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"net/http"
	"time"

	"fugue/internal/productioncontrol"
	kubejson "sigs.k8s.io/json"
)

type registryRehomeStandbySettings struct {
	JournalFile           string `json:"journalFile"`
	AdmissionCABundleFile string `json:"admissionCABundleFile"`
	TLSCertificateFile    string `json:"tlsCertificateFile"`
	TLSPrivateKeyFile     string `json:"tlsPrivateKeyFile"`
	ListenAddress         string `json:"listenAddress"`
	AdmissionEndpoint     string `json:"admissionEndpoint"`
}

func runRegistryRehomeAdmissionStandby(ctx context.Context, args []string, out io.Writer) error {
	if len(args) != 1 || out == nil {
		return errors.New("usage: fugue-release-guardian registry-rehome-admission-standby CONFIG")
	}
	profile, err := readOfflineDispatchInput(args[0], 32<<10, true)
	if err != nil {
		return err
	}
	var s registryRehomeStandbySettings
	strict, err := kubejson.UnmarshalStrict(profile, &s)
	if err != nil || len(strict) != 0 || validateRegistryRehomeListener(s.ListenAddress, s.AdmissionEndpoint,
		[]string{s.JournalFile, s.AdmissionCABundleFile, s.TLSCertificateFile, s.TLSPrivateKeyFile}) != nil {
		return errors.New("invalid registry rehome standby profile")
	}
	if err := readPrivateJournalProfile(s.JournalFile); err != nil {
		return err
	}
	certificate, ca, err := loadRegistryRehomeAdmissionTLS(s.AdmissionCABundleFile,
		s.TLSCertificateFile, s.TLSPrivateKeyFile, s.AdmissionEndpoint)
	if err != nil {
		return err
	}
	defer clear(ca)
	dbConfig, _, err := productioncontrol.LoadJournalProbeEndpoint(s.JournalFile)
	if err != nil {
		return err
	}
	db := openRegistryRehomeJournalReader(dbConfig)
	defer db.Close()
	// Open a fresh authenticated TLS connection on every readiness probe.
	// A pooled connection could conceal revoked login, TLS or network access.
	db.SetMaxIdleConns(0)
	check := func(ctx context.Context) error {
		if err := verifyRegistryRehomeAdmissionCertificate(certificate.Certificate, ca, s.AdmissionEndpoint); err != nil {
			return err
		}
		return verifyRegistryRehomeStandbyReader(ctx, db, dbConfig.User)
	}
	startup, cancel := context.WithTimeout(ctx, 10*time.Second)
	err = check(startup)
	cancel()
	if err != nil {
		return err
	}
	return serveRegistryRehomeHTTPS(ctx, s.ListenAddress, certificate, registryRehomeStandbyHandler(check), out,
		map[string]string{"status": "standby", "authority": "none"})
}

func registryRehomeStandbyHandler(check func(context.Context) error) http.Handler {
	// No webhook handler, approval lookup, or active /healthz in this mode.
	mux := http.NewServeMux()
	mux.HandleFunc("GET /standbyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, stop := context.WithTimeout(r.Context(), 2*time.Second)
		defer stop()
		if err := check(ctx); err != nil {
			http.Error(w, "standby verification unavailable", http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(w, "standby: no admission authority\n")
	})
	return mux
}

// Check the server-side grants as well as the read-only transaction setting.
// Otherwise even a journal owner would pass after SET transaction_read_only.
func verifyRegistryRehomeStandbyReader(ctx context.Context, db *sql.DB, login string) error {
	var ok bool
	err := db.QueryRowContext(ctx, `SELECT
		current_user = $1 AND session_user = $1
		AND pg_catalog.current_setting('transaction_read_only') = 'on'
		AND pg_catalog.current_setting('default_transaction_read_only') = 'on'
		AND r.rolcanlogin AND NOT (r.rolsuper OR r.rolcreaterole OR r.rolcreatedb OR r.rolreplication OR r.rolbypassrls)
		AND NOT EXISTS (SELECT FROM pg_catalog.pg_auth_members m WHERE m.member = r.oid)
		AND pg_catalog.has_schema_privilege('fugue_control','USAGE')
		AND NOT pg_catalog.has_schema_privilege('fugue_control','CREATE')
		AND NOT EXISTS (
			SELECT FROM (VALUES ('intents'), ('approvals'), ('resource_baselines'),
				('execution_claims'), ('execution_results')) AS required(table_name)
			WHERE pg_catalog.has_table_privilege(pg_catalog.to_regclass('fugue_control.' || table_name), 'SELECT') IS NOT TRUE
		)
		AND NOT EXISTS (
			SELECT FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = 'fugue_control' AND CASE
				WHEN c.relkind = 'S' THEN pg_catalog.has_sequence_privilege(c.oid, 'USAGE,UPDATE')
				WHEN c.relkind IN ('r','p','v','m','f') THEN
					pg_catalog.has_table_privilege(c.oid, 'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
					OR pg_catalog.has_any_column_privilege(c.oid, 'INSERT,UPDATE,REFERENCES')
				ELSE false END
		)
		AND NOT EXISTS (
			SELECT FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
			WHERE n.nspname = 'fugue_control' AND p.prosecdef AND pg_catalog.has_function_privilege(p.oid, 'EXECUTE')
		)
		FROM pg_catalog.pg_roles r WHERE r.rolname = current_user`, login).Scan(&ok)
	if err != nil || !ok {
		return errors.New("registry rehome standby requires an available, dedicated read-only journal login")
	}
	return nil
}
