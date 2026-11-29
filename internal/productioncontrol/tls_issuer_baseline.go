package productioncontrol

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

// TLSIssuerBaselineEvidence identifies the separate records reviewed by the
// independent signer. The worker rollback must keep the worker as sole owner.
type TLSIssuerBaselineEvidence struct {
	CredentialRevocationDigest string `json:"credentialRevocationDigest"`
	RequestDrainageDigest      string `json:"requestDrainageDigest"`
	WorkerContinuityDigest     string `json:"workerContinuityDigest"`
	RollbackContinuityDigest   string `json:"rollbackContinuityDigest"`
}

func (e TLSIssuerBaselineEvidence) records() []string {
	return []string{e.CredentialRevocationDigest, e.RequestDrainageDigest, e.WorkerContinuityDigest, e.RollbackContinuityDigest}
}

func (e TLSIssuerBaselineEvidence) digest() (string, error) {
	records := e.records()
	seen := make(map[string]bool, len(records))
	for _, ref := range records {
		if !digestPattern.MatchString(ref) || seen[ref] {
			return "", errors.New("TLS issuer baseline requires distinct revocation, drainage, worker and rollback evidence")
		}
		seen[ref] = true
	}
	data, err := signedBytes("fugue.production.tls-issuer-authority.v1", e)
	if err != nil {
		return "", err
	}
	return digest(data), nil
}

func (e TLSIssuerBaselineEvidence) VerifyRetained(ctx context.Context, source *WitnessDirectory) error {
	if _, err := e.digest(); err != nil {
		return err
	}
	for _, ref := range e.records() {
		if err := source.verifyEvidenceRecord(ctx, ref); err != nil {
			return err
		}
	}
	return nil
}

type tlsIssuerCheckpoint struct {
	Scope            Scope                     `json:"scope"`
	SystemID         string                    `json:"systemId"`
	Database         string                    `json:"database"`
	PolicyGeneration int64                     `json:"policyGeneration"`
	TransferUnix     int64                     `json:"transferUnix"`
	Authority        TLSIssuerBaselineEvidence `json:"authority"`
}

func decodeTLSIssuerCheckpoint(scope Scope, raw []byte) (tlsIssuerCheckpoint, error) {
	var c tlsIssuerCheckpoint
	if err := decodeControlJSON(raw, &c); err != nil {
		return c, err
	}
	if c.Scope != scope || !scope.valid() || scope.ResourceID != TLSIssuerResource ||
		!validPostgresObservationIdentity(c.SystemID, c.Database, "tls-issuer-observer") ||
		c.PolicyGeneration < 1 || c.TransferUnix < 1 {
		return c, errors.New("invalid TLS issuer baseline snapshot")
	}
	if _, err := c.Authority.digest(); err != nil {
		return c, err
	}
	canonical, err := json.Marshal(c)
	if err != nil || !bytes.Equal(canonical, raw) {
		return c, errors.New("noncanonical TLS issuer baseline snapshot")
	}
	return c, nil
}

func tlsIssuerBaselineVersion(scope Scope, raw []byte) (Version, error) {
	c, err := decodeTLSIssuerCheckpoint(scope, raw)
	if err != nil {
		return Version{}, err
	}
	data, err := signedBytes("fugue.production.tls-issuer-baseline.v1", c)
	if err != nil {
		return Version{}, err
	}
	return Version{Generation: 1, Digest: digest(data)}, nil
}

func checkTLSIssuerBaselineAtAppend(ctx context.Context, tx *sql.Tx, scope Scope, snapshot []byte) error {
	c, err := decodeTLSIssuerCheckpoint(scope, snapshot)
	if err != nil {
		return err
	}
	if err := lockResource(ctx, tx, scope); err != nil {
		return err
	}
	// Use the same shared writer and policy locks as the TLS runtime. They
	// exclude an approved configuration change without stopping the Worker.
	var locked bool
	err = tx.QueryRowContext(ctx, `SELECT
		pg_catalog.pg_try_advisory_xact_lock_shared(pg_catalog.hashtextextended('tls-issuance/v1/writer', 0))
		AND pg_catalog.pg_try_advisory_xact_lock_shared(pg_catalog.hashtextextended('tls-issuance/v1/policy', 0))`).Scan(&locked)
	if err != nil || !locked {
		return errors.Join(ErrResourceDrift, err)
	}
	var matched bool
	err = tx.QueryRowContext(ctx, `SELECT NOT pg_catalog.pg_is_in_recovery()
		AND system.system_identifier::text=$1 AND pg_catalog.current_database()=$2
		AND writer='worker' AND fenced AND NOT api_transfer_boundary_intact
		AND api_leases_drained IS NULL AND policy_generation=$3 AND transfer_unix=$4
		FROM fugue_tls_issuer.writer_observation_v1 CROSS JOIN pg_catalog.pg_control_system() system`,
		c.SystemID, c.Database, c.PolicyGeneration, c.TransferUnix).Scan(&matched)
	if err != nil || !matched {
		return errors.Join(ErrResourceDrift, err)
	}
	return nil
}

func DraftTLSIssuerBaseline(scope Scope, live TLSIssuerObservation, evidence TLSIssuerBaselineEvidence,
	witnessID string, now time.Time) (ExecutionWitness, error) {
	witness, _, err := draftTLSIssuerBaseline(scope, live, evidence, witnessID, now)
	return witness, err
}

func draftTLSIssuerBaseline(scope Scope, live TLSIssuerObservation, evidence TLSIssuerBaselineEvidence,
	witnessID string, now time.Time) (ExecutionWitness, []byte, error) {
	if live.Resource != TLSIssuerResource || live.State != TLSIssuerWorkerFenced || live.Owner != "worker" ||
		!live.Fenced || live.TransferUnix == nil || *live.TransferUnix > now.Unix() ||
		!validPostgresObservationIdentity(live.Provider.SystemID, live.Provider.Database, live.Provider.Role) ||
		now.IsZero() || !tokenPattern.MatchString(witnessID) {
		return ExecutionWitness{}, nil, errors.New("TLS issuer baseline requires a live fenced Worker observation")
	}
	authority, err := evidence.digest()
	if err != nil {
		return ExecutionWitness{}, nil, err
	}
	checkpoint := tlsIssuerCheckpoint{
		Scope: scope, SystemID: live.Provider.SystemID, Database: live.Provider.Database,
		PolicyGeneration: live.PolicyGeneration, TransferUnix: *live.TransferUnix, Authority: evidence,
	}
	snapshot, err := json.Marshal(checkpoint)
	if err != nil {
		return ExecutionWitness{}, nil, err
	}
	version, err := tlsIssuerBaselineVersion(scope, snapshot)
	if err != nil {
		return ExecutionWitness{}, nil, err
	}
	result, err := signedBytes("fugue.production.tls-issuer-live.v1", checkpoint)
	if err != nil {
		return ExecutionWitness{}, nil, err
	}
	return ExecutionWitness{
		Kind: BaselineWitness, KeyID: witnessID, ClusterID: scope.ClusterID, ResourceID: scope.ResourceID,
		Generation: version.Generation, VerifiedDigest: version.Digest, ObservationDigest: digest(result),
		AuthorityDigest: authority, ObservedAt: now.Unix(),
	}, snapshot, nil
}

func (j *Journal) ImportTLSIssuerBaseline(ctx context.Context, baseline Baseline, provider TLSIssuerProvider, db *sql.DB,
	evidence TLSIssuerBaselineEvidence, source WitnessReader, witnessID string, witnessKey ed25519.PublicKey) (bool, error) {
	if j == nil || baseline.ResourceID != TLSIssuerResource || db == nil ||
		!validPostgresObservationIdentity(provider.SystemID, provider.Database, provider.Role) ||
		!digestPattern.MatchString(baseline.EvidenceDigest) {
		return false, errors.New("invalid TLS issuer baseline import")
	}
	if _, err := evidence.digest(); err != nil {
		return false, err
	}
	return j.importObservedMaintenanceBaseline(ctx, "tls-issuer-observer", baseline, source, witnessID, witnessKey,
		func(ctx context.Context) (ExecutionWitness, []byte, int64, error) {
			live, err := provider.Observe(ctx, db)
			if err != nil {
				return ExecutionWitness{}, nil, 0, err
			}
			current, raw, err := draftTLSIssuerBaseline(baseline.Scope, live, evidence, witnessID, j.now())
			if err != nil {
				return ExecutionWitness{}, nil, 0, err
			}
			return current, raw, *live.TransferUnix, nil
		})
}
