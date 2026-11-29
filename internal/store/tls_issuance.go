package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"fugue/internal/model"
	"fugue/internal/tlsissuance"
)

const tlsIssuancePolicyKey = "tls-issuance/v1/policy"

type TLSIssuanceWriter string

const (
	TLSIssuanceAPIWriter    TLSIssuanceWriter = "api"
	TLSIssuanceWorkerWriter TLSIssuanceWriter = "worker"
	tlsIssuanceWriterKey                      = "tls-issuance/v1/writer"
	tlsIssuanceStatePrefix                    = "tls-issuance/v1/state/"
)

func (s *Store) ReadTLSIssuancePolicy(ctx context.Context) (tlsissuance.Policy, error) {
	var p tlsissuance.Policy
	raw, err := s.readTLSIssuanceRecord(ctx, tlsIssuancePolicyKey)
	if err != nil || len(raw) == 0 {
		return p, err
	}
	err = json.Unmarshal(raw, &p)
	if err == nil {
		err = p.Validate()
	}
	return p, err
}

func (s *Store) PutTLSIssuancePolicy(ctx context.Context, p tlsissuance.Policy) error {
	if err := p.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	return s.updateTLSIssuanceRecord(ctx, tlsIssuancePolicyKey, func(raw []byte) ([]byte, error) {
		var old tlsissuance.Policy
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &old); err != nil {
				return nil, err
			}
		}
		next, _ := json.Marshal(p)
		if p.Generation == old.Generation {
			previous, _ := json.Marshal(old)
			if string(previous) == string(next) {
				return nil, nil
			}
		}
		if p.Generation != old.Generation+1 {
			return nil, ErrConflict
		}
		return next, nil
	})
}

func tlsIssuanceStateKey(_ string, directory, host string) string {
	// Changing issuer ownership must not reset a CA/domain retry barrier or
	// create another account. The authority generation fences ownership.
	return fmt.Sprintf("%s%x", tlsIssuanceStatePrefix, sha256.Sum256([]byte(directory+"\x00"+host)))
}

func (s *Store) ReadTLSIssuanceState(ctx context.Context, issuer, directory, host string) (tlsissuance.State, error) {
	var state tlsissuance.State
	raw, err := s.readTLSIssuanceRecord(ctx, tlsIssuanceStateKey(issuer, directory, host))
	if err == nil && len(raw) > 0 {
		err = json.Unmarshal(raw, &state)
	}
	return state, err
}

func (s *Store) UpdateTLSIssuanceState(ctx context.Context, issuer, directory, host string, fn func(*tlsissuance.State) error) error {
	return s.UpdateTLSIssuanceStateForWriter(ctx, TLSIssuanceAPIWriter, issuer, directory, host, fn)
}

func (s *Store) UpdateTLSIssuanceStateForWriter(ctx context.Context, writer TLSIssuanceWriter, issuer, directory, host string, fn func(*tlsissuance.State) error) error {
	if writer != TLSIssuanceAPIWriter && writer != TLSIssuanceWorkerWriter {
		return ErrInvalidInput
	}
	return s.updateTLSIssuanceRecordForWriter(ctx, tlsIssuanceStateKey(issuer, directory, host), writer, func(raw []byte) ([]byte, error) {
		var state tlsissuance.State
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &state); err != nil {
				return nil, err
			}
		}
		if err := fn(&state); err != nil {
			return nil, err
		}
		return json.Marshal(state)
	})
}

// These are private issuance records, separate from serving configuration,
// positive LKG, diagnostic observations and their retention/compaction rules.
func (s *Store) readTLSIssuanceRecord(ctx context.Context, key string) ([]byte, error) {
	var value string
	err := s.db.QueryRowContext(ctx, `SELECT value FROM fugue_meta WHERE key=$1`, key).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return []byte(value), err
}

func (s *Store) updateTLSIssuanceRecord(ctx context.Context, key string, fn func([]byte) ([]byte, error)) error {
	return s.updateTLSIssuanceRecordForWriter(ctx, key, "", fn)
}

func (s *Store) updateTLSIssuanceRecordForWriter(ctx context.Context, key string, writer TLSIssuanceWriter, fn func([]byte) ([]byte, error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var locked bool
	if writer != "" {
		if err = admitTLSIssuanceWriter(ctx, tx, writer); err != nil {
			return err
		}
	}
	if err = tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1,0))`, key).Scan(&locked); err != nil {
		return err
	}
	if !locked {
		return ErrConflict
	}
	var value string
	err = tx.QueryRowContext(ctx, `SELECT value FROM fugue_meta WHERE key=$1`, key).Scan(&value)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	next, err := fn([]byte(value))
	if err != nil {
		return err
	}
	if len(next) > 1<<20 {
		return ErrInvalidInput
	}
	if next != nil {
		_, err = tx.ExecContext(ctx, `INSERT INTO fugue_meta(key,value) VALUES($1,$2) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=NOW()`, key, string(next))
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

func admitTLSIssuanceWriter(ctx context.Context, tx *sql.Tx, writer TLSIssuanceWriter) error {
	var locked bool
	if err := tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock_shared(hashtextextended($1,0))`, tlsIssuanceWriterKey).Scan(&locked); err != nil {
		return err
	}
	if !locked {
		return tlsissuance.ErrDeferred
	}
	owner, err := readTLSIssuanceWriter(ctx, tx)
	if err != nil {
		return err
	}
	if writer != owner {
		return tlsissuance.ErrDeferred
	}
	return nil
}

// TLSIssuanceEffect identifies the lease that authorizes proof or certificate publication.
type TLSIssuanceEffect struct {
	Writer  TLSIssuanceWriter
	Attempt string
	Policy  tlsissuance.Policy
	Domain  tlsissuance.DomainPolicy
}

func (e *TLSIssuanceEffect) admit(ctx context.Context, tx *sql.Tx) error {
	if e == nil {
		return nil
	}
	if err := admitTLSIssuanceWriter(ctx, tx, e.Writer); err != nil {
		return err
	}
	stateKey := tlsIssuanceStateKey(e.Policy.IssuerID, e.Policy.DirectoryURL, e.Domain.Hostname)
	for _, key := range []string{tlsIssuancePolicyKey, stateKey} {
		var locked bool
		if err := tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock_shared(hashtextextended($1,0))`, key).Scan(&locked); err != nil {
			return err
		}
		if !locked {
			return tlsissuance.ErrDeferred
		}
	}
	var policy, state []byte
	var now time.Time
	err := tx.QueryRowContext(ctx, `SELECT p.value,s.value,clock_timestamp() FROM fugue_meta p, fugue_meta s
WHERE p.key=$1 AND s.key=$2`, tlsIssuancePolicyKey, stateKey).Scan(&policy, &state, &now)
	if errors.Is(err, sql.ErrNoRows) {
		return tlsissuance.ErrLeaseLost
	}
	if err != nil {
		return err
	}
	var current tlsissuance.Policy
	var lease tlsissuance.State
	if err = json.Unmarshal(policy, &current); err != nil {
		return err
	}
	if err = json.Unmarshal(state, &lease); err != nil {
		return err
	}
	domain, found := current.Domain(e.Domain.Hostname)
	if !current.Enabled || current.Generation != e.Policy.Generation || current.IssuerID != e.Policy.IssuerID ||
		current.DirectoryURL != e.Policy.DirectoryURL || !found || domain.AppID != e.Domain.AppID ||
		domain.TenantID != e.Domain.TenantID || domain.Mode != e.Domain.Mode || domain.DNSZone != e.Domain.DNSZone ||
		e.Attempt == "" || lease.Owner != e.Attempt || !lease.LeaseUntil.After(now) {
		return tlsissuance.ErrLeaseLost
	}
	return nil
}

func (s *Store) ReadTLSIssuanceWriter(ctx context.Context) (TLSIssuanceWriter, error) {
	return readTLSIssuanceWriter(ctx, s.db)
}

func (s *Store) ReadTLSIssuanceCertificate(ctx context.Context, d tlsissuance.DomainPolicy) (model.EdgeTLSCertificate, error) {
	if err := ctx.Err(); err != nil {
		return model.EdgeTLSCertificate{}, err
	}
	domain, err := s.GetAppDomain(d.Hostname)
	if err != nil || domain.AppID != d.AppID || domain.TenantID != d.TenantID || domain.Status != model.AppDomainStatusVerified {
		if err == nil {
			err = tlsissuance.ErrLeaseLost
		}
		return model.EdgeTLSCertificate{}, err
	}
	cert, err := s.GetEdgeTLSCertificate(d.Hostname)
	if errors.Is(err, ErrNotFound) {
		return model.EdgeTLSCertificate{}, nil
	}
	return cert, err
}

func (s *Store) ReadTLSIssuanceProject(ctx context.Context, d tlsissuance.DomainPolicy) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	app, err := s.GetAppMetadata(d.AppID)
	return app.ProjectID, err
}

func readTLSIssuanceWriter(ctx context.Context, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}) (TLSIssuanceWriter, error) {
	var owner TLSIssuanceWriter
	err := db.QueryRowContext(ctx, `SELECT value FROM fugue_meta WHERE key=$1`, tlsIssuanceWriterKey).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		return TLSIssuanceAPIWriter, nil
	}
	if err != nil {
		return "", err
	}
	if owner != TLSIssuanceAPIWriter && owner != TLSIssuanceWorkerWriter {
		return "", errors.New("unknown TLS issuance writer")
	}
	return owner, nil
}

// TransferTLSIssuanceToWorker drains durable reservations before transferring.
// A live attempt keeps its lease longer than its bounded CA/DNS work, even if
// its process loses the connection that originally committed the reservation.
func (s *Store) TransferTLSIssuanceToWorker(ctx context.Context) (bool, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var held bool
	if err = tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1,0))`, tlsIssuanceWriterKey).Scan(&held); err != nil || !held {
		return false, err
	}
	owner, err := readTLSIssuanceWriter(ctx, tx)
	if err != nil {
		return false, err
	}
	if owner == TLSIssuanceWorkerWriter {
		return true, tx.Commit()
	}
	var pending bool
	// Use the database clock. Reject work close to lease expiry as well, so
	// marginal host/DB skew cannot overlap executors at the transfer instant.
	if err = tx.QueryRowContext(ctx, `
SELECT EXISTS(SELECT 1 FROM fugue_meta
WHERE key LIKE $1 AND (value::jsonb->>'lease_until')::timestamptz > now() - interval '1 minute')
`, tlsIssuanceStatePrefix+"%").Scan(&pending); err != nil || pending {
		return false, err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO fugue_meta(key, value) VALUES($1,$2)
ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value, updated_at=NOW()`, tlsIssuanceWriterKey, TLSIssuanceWorkerWriter); err != nil {
		return false, err
	}
	if err = tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}
