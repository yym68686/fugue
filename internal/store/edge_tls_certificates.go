package store

import (
	"context"
	"database/sql"
	"fugue/internal/model"
	"fugue/internal/store/internal/edgeactivation"
	"fugue/internal/tlscertificate"
	"strings"
	"time"
)

func (s *Store) GetEdgeTLSCertificate(hostname string) (model.EdgeTLSCertificate, error) {
	hostname = normalizeAppDomainHostname(hostname)
	if hostname == "" {
		return model.EdgeTLSCertificate{}, ErrInvalidInput
	}
	return s.pgGetEdgeTLSCertificate(hostname)
}

func (s *Store) PutEdgeTLSCertificate(cert model.EdgeTLSCertificate) (model.EdgeTLSCertificate, error) {
	cert, err := normalizeEdgeTLSCertificateForStore(cert)
	if err != nil {
		return model.EdgeTLSCertificate{}, err
	}
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.EdgeTLSCertificate, error) {

		now := time.Now().UTC()
		if cert.CreatedAt.IsZero() {
			cert.CreatedAt = now
		}
		cert.UpdatedAt = now

		row := s.db.QueryRowContext(ctx, `
INSERT INTO fugue_edge_tls_certificates (hostname, tenant_id, app_id, certificate_pem, private_key_pem, metadata_json, issuer_storage, certificate_sha256, not_after, uploaded_by_edge_id, uploaded_by_edge_group_id, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
ON CONFLICT (hostname) DO UPDATE SET
	tenant_id = EXCLUDED.tenant_id,
	app_id = EXCLUDED.app_id,
	certificate_pem = EXCLUDED.certificate_pem,
	private_key_pem = EXCLUDED.private_key_pem,
	metadata_json = EXCLUDED.metadata_json,
	issuer_storage = EXCLUDED.issuer_storage,
	certificate_sha256 = EXCLUDED.certificate_sha256,
	not_after = EXCLUDED.not_after,
	uploaded_by_edge_id = EXCLUDED.uploaded_by_edge_id,
	uploaded_by_edge_group_id = EXCLUDED.uploaded_by_edge_group_id,
	updated_at = EXCLUDED.updated_at
WHERE (fugue_edge_tls_certificates.issuer_storage IS DISTINCT FROM $15 OR fugue_edge_tls_certificates.not_after IS NULL OR fugue_edge_tls_certificates.not_after <= $14)
	AND (fugue_edge_tls_certificates.not_after IS NULL
	OR fugue_edge_tls_certificates.not_after <= $14
	OR (EXCLUDED.certificate_sha256 <> '' AND EXCLUDED.certificate_sha256 = fugue_edge_tls_certificates.certificate_sha256)
	OR EXCLUDED.not_after > fugue_edge_tls_certificates.not_after)
RETURNING hostname, tenant_id, app_id, certificate_pem, private_key_pem, metadata_json, issuer_storage, certificate_sha256, not_after, uploaded_by_edge_id, uploaded_by_edge_group_id, created_at, updated_at
`, cert.Hostname, cert.TenantID, cert.AppID, cert.CertificatePEM, cert.PrivateKeyPEM, cert.MetadataJSON, cert.IssuerStorage, cert.CertificateSHA256, cert.NotAfter, cert.UploadedByEdgeID, cert.UploadedByEdgeGroupID, cert.CreatedAt, cert.UpdatedAt, now, tlscertificate.ImportedIssuerStorage)
		stored, err := scanEdgeTLSCertificate(row)
		if err == sql.ErrNoRows {
			return s.pgGetEdgeTLSCertificate(cert.Hostname)
		}
		if err != nil {
			return model.EdgeTLSCertificate{}, mapDBErr(err)
		}
		return stored, nil
	})
}

func normalizeEdgeTLSCertificateForStore(cert model.EdgeTLSCertificate) (model.EdgeTLSCertificate, error) {
	cert.Hostname = normalizeAppDomainHostname(cert.Hostname)
	cert.TenantID = strings.TrimSpace(cert.TenantID)
	cert.AppID = strings.TrimSpace(cert.AppID)
	cert.CertificatePEM = strings.TrimSpace(cert.CertificatePEM)
	cert.PrivateKeyPEM = strings.TrimSpace(cert.PrivateKeyPEM)
	cert.MetadataJSON = strings.TrimSpace(cert.MetadataJSON)
	cert.IssuerStorage = strings.Trim(strings.TrimSpace(cert.IssuerStorage), "/")
	cert.CertificateSHA256 = strings.TrimSpace(strings.ToLower(cert.CertificateSHA256))
	cert.UploadedByEdgeID = strings.TrimSpace(cert.UploadedByEdgeID)
	cert.UploadedByEdgeGroupID = edgeactivation.NormalizeGroupID(cert.UploadedByEdgeGroupID)
	if cert.Hostname == "" || cert.CertificatePEM == "" || cert.PrivateKeyPEM == "" {
		return model.EdgeTLSCertificate{}, ErrInvalidInput
	}
	if cert.NotAfter != nil {
		notAfter := cert.NotAfter.UTC()
		cert.NotAfter = &notAfter
	}
	return cert, nil
}

func cloneEdgeTLSCertificate(in model.EdgeTLSCertificate) model.EdgeTLSCertificate {
	out := in
	out.Hostname = normalizeAppDomainHostname(out.Hostname)
	out.TenantID = strings.TrimSpace(out.TenantID)
	out.AppID = strings.TrimSpace(out.AppID)
	out.IssuerStorage = strings.Trim(strings.TrimSpace(out.IssuerStorage), "/")
	out.CertificateSHA256 = strings.TrimSpace(strings.ToLower(out.CertificateSHA256))
	out.UploadedByEdgeGroupID = edgeactivation.NormalizeGroupID(out.UploadedByEdgeGroupID)
	if in.NotAfter != nil {
		notAfter := in.NotAfter.UTC()
		out.NotAfter = &notAfter
	}
	return out
}

func (s *Store) pgGetEdgeTLSCertificate(hostname string) (model.EdgeTLSCertificate, error) {
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.EdgeTLSCertificate, error) {

		cert, err := scanEdgeTLSCertificate(s.db.QueryRowContext(ctx, `
SELECT hostname, tenant_id, app_id, certificate_pem, private_key_pem, metadata_json, issuer_storage, certificate_sha256, not_after, uploaded_by_edge_id, uploaded_by_edge_group_id, created_at, updated_at
FROM fugue_edge_tls_certificates
WHERE lower(hostname) = lower($1)
`, hostname))
		if err != nil {
			return model.EdgeTLSCertificate{}, mapDBErr(err)
		}
		return cert, nil
	})
}

func scanEdgeTLSCertificate(scanner sqlScanner) (model.EdgeTLSCertificate, error) {
	var cert model.EdgeTLSCertificate
	var tenantID sql.NullString
	var appID sql.NullString
	var metadataJSON sql.NullString
	var issuerStorage sql.NullString
	var certificateSHA256 sql.NullString
	var notAfter sql.NullTime
	var uploadedByEdgeID sql.NullString
	var uploadedByEdgeGroupID sql.NullString
	if err := scanner.Scan(
		&cert.Hostname,
		&tenantID,
		&appID,
		&cert.CertificatePEM,
		&cert.PrivateKeyPEM,
		&metadataJSON,
		&issuerStorage,
		&certificateSHA256,
		&notAfter,
		&uploadedByEdgeID,
		&uploadedByEdgeGroupID,
		&cert.CreatedAt,
		&cert.UpdatedAt,
	); err != nil {
		return model.EdgeTLSCertificate{}, err
	}
	cert.TenantID = tenantID.String
	cert.AppID = appID.String
	cert.MetadataJSON = metadataJSON.String
	cert.IssuerStorage = issuerStorage.String
	cert.CertificateSHA256 = certificateSHA256.String
	cert.UploadedByEdgeID = uploadedByEdgeID.String
	cert.UploadedByEdgeGroupID = uploadedByEdgeGroupID.String
	if notAfter.Valid {
		value := notAfter.Time.UTC()
		cert.NotAfter = &value
	}
	return cloneEdgeTLSCertificate(cert), nil
}
