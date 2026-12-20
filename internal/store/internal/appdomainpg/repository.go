// Package appdomainpg owns PostgreSQL application hostname claims.
package appdomainpg

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/contract"
)

type Repository struct {
	db              *sql.DB
	lockActiveApp   func(context.Context, *sql.Tx, string) (string, error)
	mapError        func(error) error
	refreshIssuance func(context.Context, *sql.Tx) error
}

// New receives the active-app lookup used by the claim transaction. The lookup
// must hold the app row until the caller finishes that transaction.
func New(db *sql.DB, lockActiveApp func(context.Context, *sql.Tx, string) (string, error), mapError func(error) error, refreshIssuance func(context.Context, *sql.Tx) error) Repository {
	return Repository{db: db, lockActiveApp: lockActiveApp, mapError: mapError, refreshIssuance: refreshIssuance}
}

func (s Repository) ListAppDomains(appID string) ([]model.AppDomain, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return nil, contract.ErrInvalidInput
	}
	return s.listByApp(appID)
}

func (s Repository) ListVerifiedAppDomains() ([]model.AppDomain, error) {
	return s.listVerified()
}

func (s Repository) GetAppDomain(hostname string) (model.AppDomain, error) {
	hostname = NormalizeHostname(hostname)
	if hostname == "" {
		return model.AppDomain{}, contract.ErrInvalidInput
	}
	return s.get(hostname)
}

func (s Repository) PutAppDomain(domain model.AppDomain) (model.AppDomain, error) {
	domain.Hostname = NormalizeHostname(domain.Hostname)
	domain.AppID = strings.TrimSpace(domain.AppID)
	domain.TenantID = strings.TrimSpace(domain.TenantID)
	domain.Status = normalizeAppDomainStatus(domain.Status)
	domain.DNSMode = model.NormalizeAppDomainDNSMode(domain.DNSMode)
	domain.DNSZoneID = strings.TrimSpace(domain.DNSZoneID)
	domain.DNSRecordID = strings.TrimSpace(domain.DNSRecordID)
	domain.DNSRecordSource = strings.TrimSpace(domain.DNSRecordSource)
	domain.DNSStatus = model.NormalizeAppDomainDNSStatus(domain.DNSStatus)
	domain.DNSRecordKind = model.NormalizeAppDomainDNSRecordKind(domain.DNSRecordKind)
	domain.TLSStatus = model.NormalizeAppDomainTLSStatus(domain.TLSStatus)
	domain.VerificationTXTName = NormalizeHostname(domain.VerificationTXTName)
	domain.VerificationTXTValue = strings.TrimSpace(domain.VerificationTXTValue)
	domain.RouteTarget = NormalizeHostname(domain.RouteTarget)
	domain.LastMessage = strings.TrimSpace(domain.LastMessage)
	domain.DNSLastMessage = strings.TrimSpace(domain.DNSLastMessage)
	domain.TLSLastMessage = strings.TrimSpace(domain.TLSLastMessage)
	if domain.Hostname == "" || domain.AppID == "" || domain.DNSMode == "" {
		return model.AppDomain{}, contract.ErrInvalidInput
	}
	return s.put(domain)
}

func (s Repository) DeleteAppDomain(appID, hostname string) (model.AppDomain, error) {
	appID = strings.TrimSpace(appID)
	hostname = NormalizeHostname(hostname)
	if appID == "" || hostname == "" {
		return model.AppDomain{}, contract.ErrInvalidInput
	}
	return s.delete(appID, hostname)
}

func NormalizeHostname(hostname string) string {
	return strings.Trim(strings.TrimSpace(strings.ToLower(hostname)), ".")
}

func normalizeAppDomainStatus(status string) string {
	switch strings.TrimSpace(strings.ToLower(status)) {
	case model.AppDomainStatusVerified:
		return model.AppDomainStatusVerified
	default:
		return model.AppDomainStatusPending
	}
}

func cloneAppDomain(in model.AppDomain) model.AppDomain {
	out := in
	out.DNSMode = model.NormalizeAppDomainDNSMode(out.DNSMode)
	if out.DNSMode == "" {
		out.DNSMode = model.AppDomainDNSModeExternal
	}
	out.DNSZoneID = strings.TrimSpace(out.DNSZoneID)
	out.DNSRecordID = strings.TrimSpace(out.DNSRecordID)
	out.DNSRecordSource = strings.TrimSpace(out.DNSRecordSource)
	out.DNSStatus = model.NormalizeAppDomainDNSStatus(out.DNSStatus)
	if out.DNSStatus == "" {
		if out.Status == model.AppDomainStatusVerified {
			out.DNSStatus = model.AppDomainDNSStatusReady
		} else {
			out.DNSStatus = model.AppDomainDNSStatusPending
		}
	}
	out.DNSRecordKind = model.NormalizeAppDomainDNSRecordKind(out.DNSRecordKind)
	if out.DNSRecordKind == "" {
		if out.Status == model.AppDomainStatusVerified {
			out.DNSRecordKind = model.AppDomainDNSRecordKindCNAME
		} else {
			out.DNSRecordKind = model.AppDomainDNSRecordKindNone
		}
	}
	out.TLSStatus = model.NormalizeAppDomainTLSStatus(out.TLSStatus)
	if out.Status == model.AppDomainStatusVerified && out.TLSStatus == "" {
		out.TLSStatus = model.AppDomainTLSStatusPending
	}
	if in.LastCheckedAt != nil {
		lastCheckedAt := *in.LastCheckedAt
		out.LastCheckedAt = &lastCheckedAt
	}
	if in.DNSLastCheckedAt != nil {
		dnsLastCheckedAt := *in.DNSLastCheckedAt
		out.DNSLastCheckedAt = &dnsLastCheckedAt
	}
	if in.VerifiedAt != nil {
		verifiedAt := *in.VerifiedAt
		out.VerifiedAt = &verifiedAt
	}
	if in.TLSLastCheckedAt != nil {
		tlsLastCheckedAt := *in.TLSLastCheckedAt
		out.TLSLastCheckedAt = &tlsLastCheckedAt
	}
	if in.TLSReadyAt != nil {
		tlsReadyAt := *in.TLSReadyAt
		out.TLSReadyAt = &tlsReadyAt
	}
	return out
}
func (s Repository) listByApp(appID string) ([]model.AppDomain, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	rows, err := s.db.QueryContext(ctx, `
SELECT hostname, tenant_id, app_id, status, dns_mode, dns_zone_id, dns_record_id, dns_record_source, dns_status, dns_record_kind, tls_status, verification_txt_name, verification_txt_value, route_target, last_message, dns_last_message, tls_last_message, last_checked_at, dns_last_checked_at, verified_at, tls_last_checked_at, tls_ready_at, created_at, updated_at
FROM fugue_app_domains
WHERE app_id = $1
ORDER BY created_at ASC, hostname ASC
`, appID)
	if err != nil {
		return nil, fmt.Errorf("list app domains: %w", err)
	}
	defer rows.Close()

	domains := make([]model.AppDomain, 0)
	for rows.Next() {
		domain, err := Scan(rows)
		if err != nil {
			return nil, err
		}
		domains = append(domains, domain)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate app domains: %w", err)
	}
	return domains, nil
}

func (s Repository) listVerified() ([]model.AppDomain, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	rows, err := s.db.QueryContext(ctx, `
SELECT hostname, tenant_id, app_id, status, dns_mode, dns_zone_id, dns_record_id, dns_record_source, dns_status, dns_record_kind, tls_status, verification_txt_name, verification_txt_value, route_target, last_message, dns_last_message, tls_last_message, last_checked_at, dns_last_checked_at, verified_at, tls_last_checked_at, tls_ready_at, created_at, updated_at
FROM fugue_app_domains
WHERE status = $1
ORDER BY hostname ASC
`, model.AppDomainStatusVerified)
	if err != nil {
		return nil, fmt.Errorf("list verified app domains: %w", err)
	}
	defer rows.Close()

	domains := make([]model.AppDomain, 0)
	for rows.Next() {
		domain, err := Scan(rows)
		if err != nil {
			return nil, err
		}
		domains = append(domains, domain)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate verified app domains: %w", err)
	}
	return domains, nil
}

func (s Repository) get(hostname string) (model.AppDomain, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	domain, err := Scan(s.db.QueryRowContext(ctx, `
SELECT hostname, tenant_id, app_id, status, dns_mode, dns_zone_id, dns_record_id, dns_record_source, dns_status, dns_record_kind, tls_status, verification_txt_name, verification_txt_value, route_target, last_message, dns_last_message, tls_last_message, last_checked_at, dns_last_checked_at, verified_at, tls_last_checked_at, tls_ready_at, created_at, updated_at
FROM fugue_app_domains
WHERE lower(hostname) = lower($1)
`, hostname))
	if err != nil {
		return model.AppDomain{}, s.mapError(err)
	}
	return domain, nil
}

func (s Repository) put(domain model.AppDomain) (model.AppDomain, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.AppDomain{}, fmt.Errorf("begin put app domain transaction: %w", err)
	}
	defer tx.Rollback()

	appTenant, err := s.lockActiveApp(ctx, tx, domain.AppID)
	if err != nil {
		return model.AppDomain{}, err
	}
	if domain.TenantID == "" {
		domain.TenantID = appTenant
	}
	if domain.TenantID != appTenant {
		return model.AppDomain{}, contract.ErrInvalidInput
	}

	var routeOwnerID string
	err = tx.QueryRowContext(ctx, `
SELECT id
FROM fugue_apps
WHERE lower(route_json->>'hostname') = lower($1)
  AND lower(COALESCE(NULLIF(route_json->>'path_prefix', ''), '/')) = '/'
  AND id <> $2
LIMIT 1
	`, domain.Hostname, domain.AppID).Scan(&routeOwnerID)
	switch {
	case err == nil:
		return model.AppDomain{}, contract.ErrConflict
	case err != nil && err != sql.ErrNoRows:
		return model.AppDomain{}, fmt.Errorf("check app route hostname conflict: %w", err)
	}

	existing, err := Scan(tx.QueryRowContext(ctx, `
SELECT hostname, tenant_id, app_id, status, dns_mode, dns_zone_id, dns_record_id, dns_record_source, dns_status, dns_record_kind, tls_status, verification_txt_name, verification_txt_value, route_target, last_message, dns_last_message, tls_last_message, last_checked_at, dns_last_checked_at, verified_at, tls_last_checked_at, tls_ready_at, created_at, updated_at
FROM fugue_app_domains
WHERE lower(hostname) = lower($1)
FOR UPDATE
`, domain.Hostname))
	existingFound := err == nil
	if err != nil && err != sql.ErrNoRows {
		return model.AppDomain{}, s.mapError(err)
	}
	if existingFound && existing.AppID != domain.AppID {
		return model.AppDomain{}, contract.ErrConflict
	}

	now := time.Now().UTC()
	if existingFound {
		if domain.CreatedAt.IsZero() {
			domain.CreatedAt = existing.CreatedAt
		}
	} else if domain.CreatedAt.IsZero() {
		domain.CreatedAt = now
	}
	domain.UpdatedAt = now
	if domain.Status == model.AppDomainStatusVerified && domain.VerifiedAt == nil {
		verifiedAt := now
		domain.VerifiedAt = &verifiedAt
	}
	if domain.Status == model.AppDomainStatusVerified {
		if domain.DNSStatus == "" {
			domain.DNSStatus = model.AppDomainDNSStatusReady
		}
		if domain.DNSRecordKind == "" {
			domain.DNSRecordKind = model.AppDomainDNSRecordKindCNAME
		}
		if domain.TLSStatus == "" {
			domain.TLSStatus = model.AppDomainTLSStatusPending
		}
		if domain.TLSStatus == model.AppDomainTLSStatusReady {
			if domain.TLSReadyAt == nil {
				readyAt := now
				domain.TLSReadyAt = &readyAt
			}
		} else {
			domain.TLSReadyAt = nil
		}
	} else {
		if domain.DNSStatus == "" {
			domain.DNSStatus = model.AppDomainDNSStatusPending
		}
		if domain.DNSRecordKind == "" {
			domain.DNSRecordKind = model.AppDomainDNSRecordKindNone
		}
		domain.TLSStatus = ""
		domain.TLSLastMessage = ""
		domain.TLSLastCheckedAt = nil
		domain.TLSReadyAt = nil
	}

	if existingFound {
		if _, err := tx.ExecContext(ctx, `
	UPDATE fugue_app_domains
	SET tenant_id = $2,
		app_id = $3,
		status = $4,
		dns_mode = $5,
		dns_zone_id = $6,
		dns_record_id = $7,
		dns_record_source = $8,
		dns_status = $9,
		dns_record_kind = $10,
		tls_status = $11,
		verification_txt_name = $12,
		verification_txt_value = $13,
		route_target = $14,
		last_message = $15,
		dns_last_message = $16,
		tls_last_message = $17,
		last_checked_at = $18,
		dns_last_checked_at = $19,
		verified_at = $20,
		tls_last_checked_at = $21,
		tls_ready_at = $22,
		created_at = $23,
		updated_at = $24
	WHERE lower(hostname) = lower($1)
	`, domain.Hostname, domain.TenantID, domain.AppID, domain.Status, domain.DNSMode, domain.DNSZoneID, domain.DNSRecordID, domain.DNSRecordSource, domain.DNSStatus, domain.DNSRecordKind, domain.TLSStatus, domain.VerificationTXTName, domain.VerificationTXTValue, domain.RouteTarget, domain.LastMessage, domain.DNSLastMessage, domain.TLSLastMessage, domain.LastCheckedAt, domain.DNSLastCheckedAt, domain.VerifiedAt, domain.TLSLastCheckedAt, domain.TLSReadyAt, domain.CreatedAt, domain.UpdatedAt); err != nil {
			return model.AppDomain{}, s.mapError(err)
		}
	} else {
		if _, err := tx.ExecContext(ctx, `
	INSERT INTO fugue_app_domains (hostname, tenant_id, app_id, status, dns_mode, dns_zone_id, dns_record_id, dns_record_source, dns_status, dns_record_kind, tls_status, verification_txt_name, verification_txt_value, route_target, last_message, dns_last_message, tls_last_message, last_checked_at, dns_last_checked_at, verified_at, tls_last_checked_at, tls_ready_at, created_at, updated_at)
	VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24)
	`, domain.Hostname, domain.TenantID, domain.AppID, domain.Status, domain.DNSMode, domain.DNSZoneID, domain.DNSRecordID, domain.DNSRecordSource, domain.DNSStatus, domain.DNSRecordKind, domain.TLSStatus, domain.VerificationTXTName, domain.VerificationTXTValue, domain.RouteTarget, domain.LastMessage, domain.DNSLastMessage, domain.TLSLastMessage, domain.LastCheckedAt, domain.DNSLastCheckedAt, domain.VerifiedAt, domain.TLSLastCheckedAt, domain.TLSReadyAt, domain.CreatedAt, domain.UpdatedAt); err != nil {
			return model.AppDomain{}, s.mapError(err)
		}
	}

	// A TLS report or a new check timestamp does not change membership.
	if existing.Status != domain.Status || existing.DNSMode != domain.DNSMode ||
		existing.DNSStatus != domain.DNSStatus || existing.DNSRecordKind != domain.DNSRecordKind ||
		existing.RouteTarget != domain.RouteTarget || existing.TenantID != domain.TenantID {
		if err := s.refreshIssuance(ctx, tx); err != nil {
			return model.AppDomain{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return model.AppDomain{}, fmt.Errorf("commit put app domain transaction: %w", err)
	}
	return cloneAppDomain(domain), nil
}

func (s Repository) delete(appID, hostname string) (model.AppDomain, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.AppDomain{}, fmt.Errorf("begin delete app domain transaction: %w", err)
	}
	defer tx.Rollback()

	domain, err := Scan(tx.QueryRowContext(ctx, `
SELECT hostname, tenant_id, app_id, status, dns_mode, dns_zone_id, dns_record_id, dns_record_source, dns_status, dns_record_kind, tls_status, verification_txt_name, verification_txt_value, route_target, last_message, dns_last_message, tls_last_message, last_checked_at, dns_last_checked_at, verified_at, tls_last_checked_at, tls_ready_at, created_at, updated_at
FROM fugue_app_domains
WHERE lower(hostname) = lower($1)
FOR UPDATE
`, hostname))
	if err != nil {
		return model.AppDomain{}, s.mapError(err)
	}
	if domain.AppID != appID {
		return model.AppDomain{}, contract.ErrNotFound
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM fugue_edge_tls_certificates WHERE lower(hostname) = lower($1)`, hostname); err != nil {
		return model.AppDomain{}, fmt.Errorf("delete edge TLS certificate for app domain %s: %w", hostname, err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM fugue_app_domains WHERE lower(hostname) = lower($1)`, hostname); err != nil {
		return model.AppDomain{}, fmt.Errorf("delete app domain %s: %w", hostname, err)
	}
	if err := s.refreshIssuance(ctx, tx); err != nil {
		return model.AppDomain{}, err
	}
	if err := tx.Commit(); err != nil {
		return model.AppDomain{}, fmt.Errorf("commit delete app domain transaction: %w", err)
	}
	return domain, nil
}

func (s Repository) DeleteByAppTx(ctx context.Context, tx *sql.Tx, appID string) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM fugue_edge_tls_certificates WHERE app_id = $1 OR hostname IN (SELECT hostname FROM fugue_app_domains WHERE app_id = $1)`, appID); err != nil {
		return fmt.Errorf("delete edge TLS certificates for app %s: %w", appID, err)
	}
	result, err := tx.ExecContext(ctx, `DELETE FROM fugue_app_domains WHERE app_id = $1`, appID)
	if err != nil {
		return fmt.Errorf("delete app domains for %s: %w", appID, err)
	}
	n, err := result.RowsAffected()
	if err != nil || n == 0 {
		return err
	}
	return s.refreshIssuance(ctx, tx)
}

func Scan(scanner interface{ Scan(...any) error }) (model.AppDomain, error) {
	var domain model.AppDomain
	var dnsMode sql.NullString
	var dnsZoneID sql.NullString
	var dnsRecordID sql.NullString
	var dnsRecordSource sql.NullString
	var dnsStatus sql.NullString
	var dnsRecordKind sql.NullString
	var tlsStatus sql.NullString
	var dnsLastMessage sql.NullString
	var lastCheckedAt sql.NullTime
	var dnsLastCheckedAt sql.NullTime
	var verifiedAt sql.NullTime
	var tlsLastCheckedAt sql.NullTime
	var tlsReadyAt sql.NullTime
	if err := scanner.Scan(
		&domain.Hostname,
		&domain.TenantID,
		&domain.AppID,
		&domain.Status,
		&dnsMode,
		&dnsZoneID,
		&dnsRecordID,
		&dnsRecordSource,
		&dnsStatus,
		&dnsRecordKind,
		&tlsStatus,
		&domain.VerificationTXTName,
		&domain.VerificationTXTValue,
		&domain.RouteTarget,
		&domain.LastMessage,
		&dnsLastMessage,
		&domain.TLSLastMessage,
		&lastCheckedAt,
		&dnsLastCheckedAt,
		&verifiedAt,
		&tlsLastCheckedAt,
		&tlsReadyAt,
		&domain.CreatedAt,
		&domain.UpdatedAt,
	); err != nil {
		return model.AppDomain{}, err
	}
	domain.Hostname = NormalizeHostname(domain.Hostname)
	domain.RouteTarget = NormalizeHostname(domain.RouteTarget)
	domain.VerificationTXTName = NormalizeHostname(domain.VerificationTXTName)
	domain.VerificationTXTValue = strings.TrimSpace(domain.VerificationTXTValue)
	domain.Status = normalizeAppDomainStatus(domain.Status)
	domain.DNSMode = model.NormalizeAppDomainDNSMode(dnsMode.String)
	domain.DNSZoneID = strings.TrimSpace(dnsZoneID.String)
	domain.DNSRecordID = strings.TrimSpace(dnsRecordID.String)
	domain.DNSRecordSource = strings.TrimSpace(dnsRecordSource.String)
	domain.DNSStatus = model.NormalizeAppDomainDNSStatus(dnsStatus.String)
	domain.DNSRecordKind = model.NormalizeAppDomainDNSRecordKind(dnsRecordKind.String)
	domain.TLSStatus = model.NormalizeAppDomainTLSStatus(tlsStatus.String)
	domain.LastMessage = strings.TrimSpace(domain.LastMessage)
	domain.DNSLastMessage = strings.TrimSpace(dnsLastMessage.String)
	domain.TLSLastMessage = strings.TrimSpace(domain.TLSLastMessage)
	if domain.DNSStatus == "" {
		if domain.Status == model.AppDomainStatusVerified {
			domain.DNSStatus = model.AppDomainDNSStatusReady
		} else {
			domain.DNSStatus = model.AppDomainDNSStatusPending
		}
	}
	if domain.DNSMode == "" {
		domain.DNSMode = model.AppDomainDNSModeExternal
	}
	if domain.DNSRecordKind == "" {
		if domain.Status == model.AppDomainStatusVerified {
			domain.DNSRecordKind = model.AppDomainDNSRecordKindCNAME
		} else {
			domain.DNSRecordKind = model.AppDomainDNSRecordKindNone
		}
	}
	if domain.Status == model.AppDomainStatusVerified && domain.TLSStatus == "" {
		domain.TLSStatus = model.AppDomainTLSStatusPending
	}
	if lastCheckedAt.Valid {
		value := lastCheckedAt.Time.UTC()
		domain.LastCheckedAt = &value
	}
	if dnsLastCheckedAt.Valid {
		value := dnsLastCheckedAt.Time.UTC()
		domain.DNSLastCheckedAt = &value
	}
	if verifiedAt.Valid {
		value := verifiedAt.Time.UTC()
		domain.VerifiedAt = &value
	}
	if tlsLastCheckedAt.Valid {
		value := tlsLastCheckedAt.Time.UTC()
		domain.TLSLastCheckedAt = &value
	}
	if tlsReadyAt.Valid {
		value := tlsReadyAt.Time.UTC()
		domain.TLSReadyAt = &value
	}
	return domain, nil
}
