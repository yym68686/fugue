package productioncontrol

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

const backupMaintenanceDrainSchema = "fugue.backup-maintenance-drainage/v1"

// BackupMaintenanceDrainage records a successful provider lock observation
// under an exact freeze, after inspecting the separate revocation record.
// It does not establish that a Kubernetes credential has been revoked.
type BackupMaintenanceDrainage struct {
	Schema               string                             `json:"schema"`
	Freeze               BackupMaintenanceFreezeObservation `json:"freeze"`
	CredentialRevocation string                             `json:"credentialRevocationDigest"`
	ObservedAt           time.Time                          `json:"observedAt"`
}

func lockBackupMaintenanceDrainage(ctx context.Context, tx *sql.Tx) error {
	// Lock order matches the former handoff. All locks are transaction scoped
	// and nonblocking; an active Worker pass can also require a later retry.
	for _, query := range []string{
		`SELECT pg_catalog.pg_try_advisory_xact_lock(pg_catalog.hashtextextended('fugue-storage-maintenance-v1',0))`,
		`SELECT pg_catalog.pg_try_advisory_xact_lock(pg_catalog.hashtextextended('backup-maintenance-writer/v1',0))`,
		`SELECT pg_catalog.pg_try_advisory_xact_lock_shared(pg_catalog.hashtextextended('backup-execution/owner/v1',0))`,
	} {
		var drained bool
		if err := tx.QueryRowContext(ctx, query).Scan(&drained); err != nil || !drained {
			return errors.Join(ErrResourceDrift, errors.New("backup maintenance ownership locks have not drained"), err)
		}
	}
	return nil
}

// ObserveMaintenanceDrainage briefly takes the legacy locks without updating
// the production journal, queue or freeze. Use the independent observer login.
func (p BackupExecutionObserver) ObserveMaintenanceDrainage(ctx context.Context, db *sql.DB, source *WitnessDirectory,
	cluster, shadow, revocation string) (BackupMaintenanceDrainage, error) {
	var none BackupMaintenanceDrainage
	if source == nil || !tokenPattern.MatchString(cluster) || !digestPattern.MatchString(shadow) || !digestPattern.MatchString(revocation) || revocation == shadow {
		return none, errors.New("backup maintenance drainage requires an exact cluster, shadow and separate revocation record")
	}
	if err := source.verifyEvidenceRecord(ctx, revocation); err != nil {
		return none, err
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	tx, err := p.beginObservation(ctx, db)
	if err != nil {
		return none, err
	}
	defer tx.Rollback()
	if err := lockBackupMaintenanceDrainage(ctx, tx); err != nil {
		return none, err
	}
	freeze, err := p.readMaintenanceFreeze(ctx, tx, cluster, shadow)
	if err != nil {
		return none, err
	}
	if !signedWorkerFreeze(freeze) || !freeze.ObservedAt.After(freeze.FrozenAt) {
		return none, errors.New("backup maintenance drainage requires the signed Worker freeze")
	}
	report := BackupMaintenanceDrainage{backupMaintenanceDrainSchema, freeze, revocation, freeze.ObservedAt.UTC()}
	if err := tx.Commit(); err != nil {
		return none, errors.New("backup maintenance drainage observation did not finish")
	}
	return report, nil
}

func signedWorkerFreeze(f BackupMaintenanceFreezeObservation) bool {
	return f.Owner == "worker" && f.OwnerAt != nil && !f.OwnerAt.IsZero() &&
		!f.FrozenAt.IsZero() && !f.FrozenAt.Before(*f.OwnerAt) && !f.ObservedAt.Before(f.FrozenAt) &&
		digestPattern.MatchString(f.IntentDigest) && digestPattern.MatchString(f.ApprovalDigest)
}

func (e BackupMaintenanceBaselineEvidence) verifyDrainage(ctx context.Context, source *WitnessDirectory, freeze BackupMaintenanceFreezeObservation, now time.Time) error {
	raw, err := source.readRecord(ctx, e.RequestDrainageDigest, MaxPayloadBytes)
	if err != nil {
		return err
	}
	var drained BackupMaintenanceDrainage
	if digest(raw) != e.RequestDrainageDigest || decodeControlJSON(raw, &drained) != nil ||
		drained.Schema != backupMaintenanceDrainSchema || drained.CredentialRevocation != e.CredentialRevocationDigest ||
		!signedWorkerFreeze(drained.Freeze) || !signedWorkerFreeze(freeze) ||
		drained.Freeze.Provider != freeze.Provider || drained.Freeze.Resource != freeze.Resource ||
		drained.Freeze.ClusterID != freeze.ClusterID || drained.Freeze.ShadowDigest != freeze.ShadowDigest ||
		drained.Freeze.IntentDigest != freeze.IntentDigest || drained.Freeze.ApprovalDigest != freeze.ApprovalDigest ||
		!drained.Freeze.OwnerAt.Equal(*freeze.OwnerAt) || !drained.Freeze.FrozenAt.Equal(freeze.FrozenAt) ||
		!drained.ObservedAt.Equal(drained.Freeze.ObservedAt) || !drained.ObservedAt.After(freeze.FrozenAt) ||
		drained.ObservedAt.After(freeze.ObservedAt) || drained.ObservedAt.After(now) {
		return errors.New("backup maintenance drainage evidence differs from the live signed freeze or reviewed revocation")
	}
	return nil
}
