package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"fugue/internal/model"
	"fugue/internal/tlscertificate"
	"fugue/internal/tlsissuance"
)

// The isolated issuer and its SQL capability checks both consume the concrete
// domains array. Keep generated entries at the end of the same atomic record.
// The admin generation describes the declaration, independent of membership.
type storedIssuancePolicy struct {
	tlsissuance.Policy
	DerivedCount int `json:"derived_count,omitempty"`
}

func issuanceDeclaration(raw []byte) (tlsissuance.Policy, error) {
	var stored storedIssuancePolicy
	if len(raw) == 0 {
		return tlsissuance.Policy{}, nil
	}
	if err := json.Unmarshal(raw, &stored); err != nil {
		return tlsissuance.Policy{}, err
	}
	if stored.DerivedCount < 0 || stored.DerivedCount > len(stored.Domains) || stored.DerivedCount > 0 && stored.VerifiedExternalCNAME == nil {
		return tlsissuance.Policy{}, errors.New("invalid TLS issuance membership")
	}
	n := len(stored.Domains) - stored.DerivedCount
	stored.Domains = stored.Domains[:n:n]
	return stored.Policy, stored.Validate()
}

func (s *Store) ReadTLSIssuanceDeclaration(ctx context.Context) (tlsissuance.Policy, error) {
	raw, err := s.readTLSIssuanceRecord(ctx, tlsIssuancePolicyKey)
	if err != nil {
		return tlsissuance.Policy{}, err
	}
	return issuanceDeclaration(raw)
}

func (s *Store) PutTLSIssuancePolicy(ctx context.Context, p tlsissuance.Policy) error {
	if err := p.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	return s.updateTLSIssuanceRecord(ctx, tlsIssuancePolicyKey, "", func(tx *sql.Tx, raw []byte) ([]byte, error) {
		old, err := issuanceDeclaration(raw)
		if err != nil {
			return nil, err
		}
		if p.Generation == old.Generation {
			previous, _ := json.Marshal(old)
			next, _ := json.Marshal(p)
			if bytes.Equal(previous, next) {
				return nil, nil
			}
		}
		if p.Generation != old.Generation+1 {
			return nil, ErrConflict
		}
		return compileIssuancePolicy(ctx, tx, p)
	})
}

// Run under the same transaction as a hostname claim, withdrawal or import.
// A concurrent admin change and a claim cannot overwrite each other's input.
func refreshTLSIssuanceMembership(ctx context.Context, tx *sql.Tx) error {
	return updateTLSIssuanceRecordTx(ctx, tx, tlsIssuancePolicyKey, func(tx *sql.Tx, raw []byte) ([]byte, error) {
		p, err := issuanceDeclaration(raw)
		if err != nil || p.VerifiedExternalCNAME == nil {
			return nil, err
		}
		next, err := compileIssuancePolicy(ctx, tx, p)
		if err != nil || bytes.Equal(next, raw) {
			return nil, err
		}
		return next, nil
	})
}

func compileIssuancePolicy(ctx context.Context, tx *sql.Tx, p tlsissuance.Policy) ([]byte, error) {
	profile := p.VerifiedExternalCNAME
	if profile == nil {
		return json.Marshal(p)
	}
	rows, err := tx.QueryContext(ctx, `SELECT d.hostname, d.app_id, d.tenant_id, d.route_target
FROM fugue_app_domains d
LEFT JOIN fugue_edge_tls_certificates c ON c.hostname = d.hostname
WHERE d.status = $1 AND d.dns_mode = $2 AND d.dns_status = $3 AND d.dns_record_kind = $4
  AND d.route_target <> '' AND c.issuer_storage IS DISTINCT FROM $5
ORDER BY d.hostname`, model.AppDomainStatusVerified, model.AppDomainDNSModeExternal,
		model.AppDomainDNSStatusReady, model.AppDomainDNSRecordKindCNAME, tlscertificate.ImportedIssuerStorage)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	explicit := make(map[string]bool, len(p.Domains))
	for _, d := range p.Domains {
		explicit[d.Hostname] = true
	}
	stored := storedIssuancePolicy{Policy: p}
	for rows.Next() {
		var d tlsissuance.DomainPolicy
		var target string
		if err := rows.Scan(&d.Hostname, &d.AppID, &d.TenantID, &target); err != nil {
			return nil, err
		}
		if explicit[d.Hostname] || !tlsissuance.ValidHostname(d.Hostname) ||
			target != model.CustomDomainTargetLabel(d.TenantID, d.AppID)+"."+profile.TargetBase {
			continue
		}
		d.Mode = "http-01"
		d.ValidationTargets = profile.ValidationTargets
		stored.Domains = append(stored.Domains, d)
		stored.DerivedCount++
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := stored.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	return json.Marshal(stored)
}
