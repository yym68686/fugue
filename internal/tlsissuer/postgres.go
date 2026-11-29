package tlsissuer

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/tlsissuance"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

const postgresWorkerRole = "fugue_tls_issuer_worker"

type PostgresWorker struct{ db *sql.DB }

var _ Store = (*PostgresWorker)(nil)

// OpenPostgresWorker validates the dedicated login without bootstrapping the
// schema or requiring access to the application's PostgreSQL tables.
func OpenPostgresWorker(ctx context.Context, dsn string) (*PostgresWorker, error) {
	config, err := pgx.ParseConfig(dsn)
	if err != nil || config.User != postgresWorkerRole {
		return nil, errors.New("TLS issuer requires its dedicated PostgreSQL login")
	}
	db := stdlib.OpenDB(*config)
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(2)
	db.SetConnMaxIdleTime(time.Minute)
	w := &PostgresWorker{db: db}
	if _, err := w.ReadTLSIssuanceWriter(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return w, nil
}

func (w *PostgresWorker) Close() error { return w.db.Close() }

func (w *PostgresWorker) ReadTLSIssuanceWriter(ctx context.Context) (store.TLSIssuanceWriter, error) {
	var owner store.TLSIssuanceWriter
	err := w.db.QueryRowContext(ctx, `
SELECT fugue_tls_issuer.writer_v1()
WHERE session_user = 'fugue_tls_issuer_worker' AND current_user = session_user
  AND current_setting('transaction_isolation') = 'read committed'
  AND current_setting('transaction_read_only') = 'off'
  AND NOT has_schema_privilege('public', 'CREATE')
  AND NOT has_schema_privilege('fugue_tls_issuer', 'CREATE')
  AND NOT EXISTS (SELECT FROM pg_roles r WHERE r.rolname = current_user AND
       (NOT r.rolcanlogin OR r.rolinherit OR r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolbypassrls OR r.rolreplication))
  AND NOT EXISTS (SELECT FROM pg_auth_members m JOIN pg_roles r ON r.oid IN (m.roleid,m.member) WHERE r.rolname = current_user)
  AND NOT EXISTS (SELECT FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
    WHERE n.nspname='public' AND c.relkind IN ('r','p','v','m','f')
      AND (has_any_column_privilege(c.oid,'SELECT,INSERT,UPDATE,REFERENCES') OR has_table_privilege(c.oid,'DELETE,TRUNCATE,TRIGGER')))
  AND NOT EXISTS (SELECT FROM unnest(ARRAY[
      'policy_v1()', 'state_v1(text,text,boolean)', 'save_state_v1(text,text,text,text)', 'domain_v1(text,text,text)',
	      'publish_v1(text,bigint,text,text,text,text,text,text,text,text,text,text,text,text,timestamptz)',
      'proof_v1(text,bigint,text,text,text,text,text,text,text,timestamptz,timestamptz)'
    ]) AS capability(signature)
    WHERE NOT COALESCE(has_function_privilege(to_regprocedure('fugue_tls_issuer.' || capability.signature), 'EXECUTE'), false))`).Scan(&owner)
	if err != nil || owner != store.TLSIssuanceAPIWriter && owner != store.TLSIssuanceWorkerWriter {
		return "", errors.New("TLS issuer PostgreSQL ownership or grants unavailable")
	}
	return owner, nil
}

func (w *PostgresWorker) ReadTLSIssuancePolicy(ctx context.Context) (tlsissuance.Policy, error) {
	var p tlsissuance.Policy
	var raw []byte
	if err := w.db.QueryRowContext(ctx, `SELECT fugue_tls_issuer.policy_v1()`).Scan(&raw); err != nil || len(raw) == 0 {
		return p, err
	}
	if err := json.Unmarshal(raw, &p); err != nil {
		return tlsissuance.Policy{}, err
	}
	return p, p.Validate()
}

func (w *PostgresWorker) ReadTLSIssuanceState(ctx context.Context, _ string, directory, host string) (tlsissuance.State, error) {
	return decodeState(readState(ctx, w.db, directory, host, false))
}

func (w *PostgresWorker) UpdateTLSIssuanceStateForWriter(ctx context.Context, writer store.TLSIssuanceWriter, _ string, directory, host string, update func(*tlsissuance.State) error) error {
	if writer != store.TLSIssuanceWorkerWriter {
		return tlsissuance.ErrDeferred
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tx, err := w.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	before, err := readState(ctx, tx, directory, host, true)
	state, err := decodeState(before, err)
	if err != nil {
		return err
	}
	if err := update(&state); err != nil {
		return err
	}
	after, err := json.Marshal(state)
	if err != nil {
		return err
	}
	var saved bool
	if err := tx.QueryRowContext(ctx, `SELECT fugue_tls_issuer.save_state_v1($1,$2,$3,$4)`, directory, host, before, string(after)).Scan(&saved); err != nil {
		return err
	}
	if !saved {
		return tlsissuance.ErrDeferred
	}
	return tx.Commit()
}

func readState(ctx context.Context, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, directory, host string, lock bool) (sql.NullString, error) {
	var admitted bool
	var raw sql.NullString
	err := db.QueryRowContext(ctx, `SELECT admitted, state FROM fugue_tls_issuer.state_v1($1,$2,$3)`, directory, host, lock).Scan(&admitted, &raw)
	if err == nil && !admitted {
		err = tlsissuance.ErrDeferred
	}
	return raw, err
}

func decodeState(raw sql.NullString, err error) (tlsissuance.State, error) {
	var state tlsissuance.State
	if err == nil && raw.Valid {
		err = json.Unmarshal([]byte(raw.String), &state)
	}
	return state, err
}

func (w *PostgresWorker) ReadTLSIssuanceCertificate(ctx context.Context, d tlsissuance.DomainPolicy) (model.EdgeTLSCertificate, error) {
	var app, tenant, certificate, key, sha sql.NullString
	err := w.db.QueryRowContext(ctx, `SELECT cert_app, cert_tenant, certificate_pem, private_key_pem, sha
FROM fugue_tls_issuer.domain_v1($1,$2,$3)`, d.Hostname, d.AppID, d.TenantID).Scan(&app, &tenant, &certificate, &key, &sha)
	if errors.Is(err, sql.ErrNoRows) {
		return model.EdgeTLSCertificate{}, tlsissuance.ErrLeaseLost
	}
	if err != nil || !app.Valid && !tenant.Valid && !sha.Valid {
		return model.EdgeTLSCertificate{}, err
	}
	return model.EdgeTLSCertificate{Hostname: d.Hostname, AppID: app.String, TenantID: tenant.String,
		CertificatePEM: certificate.String, PrivateKeyPEM: key.String, CertificateSHA256: sha.String}, nil
}

func (w *PostgresWorker) ReadTLSIssuanceProject(ctx context.Context, d tlsissuance.DomainPolicy) (string, error) {
	var project string
	err := w.db.QueryRowContext(ctx, `SELECT project_id FROM fugue_tls_issuer.domain_v1($1,$2,$3)`,
		d.Hostname, d.AppID, d.TenantID).Scan(&project)
	if errors.Is(err, sql.ErrNoRows) {
		err = tlsissuance.ErrLeaseLost
	}
	return project, err
}

func (w *PostgresWorker) PublishIssuedAppDomainCertificate(ctx context.Context, cert model.EdgeTLSCertificate, project, expected string, e store.TLSIssuanceEffect) (model.EdgeTLSCertificate, error) {
	if e.Writer != store.TLSIssuanceWorkerWriter || cert.Hostname != e.Domain.Hostname || cert.AppID != e.Domain.AppID || cert.TenantID != e.Domain.TenantID || project == "" || cert.NotAfter == nil {
		return model.EdgeTLSCertificate{}, store.ErrInvalidInput
	}
	var saved bool
	err := w.db.QueryRowContext(ctx, `SELECT fugue_tls_issuer.publish_v1($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)`,
		e.Policy.DirectoryURL, e.Policy.Generation, e.Policy.IssuerID, e.Domain.Hostname, e.Domain.AppID,
		e.Domain.TenantID, e.Domain.Mode, e.Domain.DNSZone, e.Attempt, project, strings.TrimSpace(expected),
		strings.TrimSpace(cert.CertificatePEM), strings.TrimSpace(cert.PrivateKeyPEM), strings.ToLower(strings.TrimSpace(cert.CertificateSHA256)), cert.NotAfter).Scan(&saved)
	if err == nil && !saved {
		err = store.ErrConflict
	}
	return cert, err
}

func (w *PostgresWorker) PresentIssuerDNSChallenge(ctx context.Context, challenge model.DNSACMEChallenge, e store.TLSIssuanceEffect) (model.DNSACMEChallenge, error) {
	return w.changeProof(ctx, challenge, e, nil)
}

func (w *PostgresWorker) RemoveIssuerDNSChallenge(ctx context.Context, challenge model.DNSACMEChallenge, e store.TLSIssuanceEffect) (model.DNSACMEChallenge, error) {
	if challenge.UpdatedAt.IsZero() {
		return model.DNSACMEChallenge{}, store.ErrInvalidInput
	}
	return w.changeProof(ctx, challenge, e, &challenge.UpdatedAt)
}

func (w *PostgresWorker) changeProof(ctx context.Context, challenge model.DNSACMEChallenge, e store.TLSIssuanceEffect, previous *time.Time) (model.DNSACMEChallenge, error) {
	if e.Writer != store.TLSIssuanceWorkerWriter || e.Domain.Mode != "dns-01" || challenge.Zone != e.Domain.DNSZone ||
		challenge.Name != "_acme-challenge."+e.Domain.Hostname || challenge.Owner != e.Policy.IssuerID || challenge.CreatedBy != "tls-issuer" || challenge.TTL != 30 {
		return model.DNSACMEChallenge{}, store.ErrInvalidInput
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	err := w.db.QueryRowContext(ctx, `SELECT challenge_id, challenge_created_at, challenge_updated_at FROM fugue_tls_issuer.proof_v1($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`,
		e.Policy.DirectoryURL, e.Policy.Generation, e.Policy.IssuerID, e.Domain.Hostname, e.Domain.AppID, e.Domain.TenantID,
		e.Domain.DNSZone, e.Attempt, challenge.Value, challenge.ExpiresAt, previous).Scan(&challenge.ID, &challenge.CreatedAt, &challenge.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		err = tlsissuance.ErrLeaseLost
	}
	return challenge, err
}
