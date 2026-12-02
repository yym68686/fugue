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

type BackupMaintenanceBaselineEvidence struct {
	ShadowDigest               string `json:"shadowDigest"`
	CredentialRevocationDigest string `json:"credentialRevocationDigest"`
	RequestDrainageDigest      string `json:"requestDrainageDigest"`
	RollbackContinuityDigest   string `json:"rollbackContinuityDigest"`
}

func (e BackupMaintenanceBaselineEvidence) records() []string {
	return []string{e.ShadowDigest, e.CredentialRevocationDigest, e.RequestDrainageDigest, e.RollbackContinuityDigest}
}

func (e BackupMaintenanceBaselineEvidence) digest() (string, error) {
	seen := make(map[string]bool)
	for _, ref := range e.records() {
		if !digestPattern.MatchString(ref) || seen[ref] {
			return "", errors.New("backup maintenance needs distinct shadow, revocation, drainage and rollback evidence")
		}
		seen[ref] = true
	}
	raw, err := signedBytes("fugue.production.backup-maintenance-authority.v1", e)
	if err != nil {
		return "", err
	}
	return digest(raw), nil
}

func (e BackupMaintenanceBaselineEvidence) VerifyRetained(ctx context.Context, source *WitnessDirectory) error {
	if source == nil {
		return errors.New("backup maintenance requires retained evidence")
	}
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

type backupMaintenanceCheckpoint struct {
	Scope          Scope                             `json:"scope"`
	SystemID       string                            `json:"systemId"`
	Database       string                            `json:"database"`
	OwnerAt        time.Time                         `json:"ownerAt"`
	FrozenAt       time.Time                         `json:"frozenAt"`
	IntentDigest   string                            `json:"intentDigest,omitempty"`
	ApprovalDigest string                            `json:"approvalDigest,omitempty"`
	Authority      BackupMaintenanceBaselineEvidence `json:"authority"`
}

func decodeBackupMaintenanceCheckpoint(scope Scope, raw []byte) (backupMaintenanceCheckpoint, error) {
	var c backupMaintenanceCheckpoint
	if err := decodeControlJSON(raw, &c); err != nil {
		return c, err
	}
	if !scope.valid() || c.Scope != scope || scope.ResourceID != BackupMaintenanceQueueResource ||
		!validPostgresObservationIdentity(c.SystemID, c.Database, "backup-observer") ||
		c.OwnerAt.IsZero() || c.FrozenAt.Before(c.OwnerAt) || (c.IntentDigest != "" || c.ApprovalDigest != "") &&
		(!digestPattern.MatchString(c.IntentDigest) || !digestPattern.MatchString(c.ApprovalDigest)) {
		return c, errors.New("invalid backup maintenance baseline checkpoint")
	}
	if _, err := c.Authority.digest(); err != nil {
		return c, err
	}
	c.OwnerAt, c.FrozenAt = c.OwnerAt.UTC(), c.FrozenAt.UTC()
	canonical, err := json.Marshal(c)
	if err != nil || !bytes.Equal(raw, canonical) {
		return c, errors.New("noncanonical backup maintenance baseline checkpoint")
	}
	return c, nil
}

func backupMaintenanceBaselineVersion(scope Scope, raw []byte) (Version, error) {
	c, err := decodeBackupMaintenanceCheckpoint(scope, raw)
	if err != nil {
		return Version{}, err
	}
	data, err := signedBytes("fugue.production.backup-maintenance-baseline.v1", c)
	if err != nil {
		return Version{}, err
	}
	return Version{Generation: 1, Digest: digest(data)}, nil
}

func DraftBackupMaintenanceBaseline(ctx context.Context, scope Scope, provider BackupExecutionObserver, db *sql.DB,
	evidence BackupMaintenanceBaselineEvidence, witnessID string, now time.Time) (ExecutionWitness, error) {
	witness, _, _, err := observeBackupMaintenanceBaseline(ctx, scope, provider, db, evidence, witnessID, now)
	return witness, err
}

func observeBackupMaintenanceBaseline(ctx context.Context, scope Scope, provider BackupExecutionObserver, db *sql.DB,
	evidence BackupMaintenanceBaselineEvidence, witnessID string, now time.Time) (ExecutionWitness, []byte, int64, error) {
	var empty ExecutionWitness
	authority, err := evidence.digest()
	if err != nil {
		return empty, nil, 0, err
	}
	freeze, err := provider.ObserveMaintenanceFreeze(ctx, db, scope.ClusterID, evidence.ShadowDigest)
	if err != nil {
		return empty, nil, 0, err
	}
	live, err := provider.ObserveMaintenance(ctx, db)
	if err != nil {
		return empty, nil, 0, err
	}
	if freeze.Owner != "worker" || freeze.OwnerAt == nil || live.ObservedAt.Before(freeze.ObservedAt) ||
		!tokenPattern.MatchString(witnessID) || now.Before(freeze.FrozenAt) ||
		!digestPattern.MatchString(freeze.IntentDigest) || !digestPattern.MatchString(freeze.ApprovalDigest) {
		return empty, nil, 0, errors.New("backup maintenance baseline requires a live frozen Worker")
	}
	if err := live.RequireRetentionAfter(*freeze.OwnerAt, freeze.FrozenAt); err != nil {
		return empty, nil, 0, err
	}
	c := backupMaintenanceCheckpoint{scope, provider.SystemID, provider.Database, freeze.OwnerAt.UTC(), freeze.FrozenAt.UTC(),
		freeze.IntentDigest, freeze.ApprovalDigest, evidence}
	raw, err := json.Marshal(c)
	if err != nil {
		return empty, nil, 0, err
	}
	version, err := backupMaintenanceBaselineVersion(scope, raw)
	if err != nil {
		return empty, nil, 0, err
	}
	observation, err := signedBytes("fugue.production.backup-maintenance-live.v1", c)
	if err != nil {
		return empty, nil, 0, err
	}
	return ExecutionWitness{Kind: BaselineWitness, KeyID: witnessID, ClusterID: scope.ClusterID, ResourceID: scope.ResourceID,
		Generation: version.Generation, VerifiedDigest: version.Digest, ObservationDigest: digest(observation),
		AuthorityDigest: authority, ObservedAt: now.Unix()}, raw, freeze.FrozenAt.Unix(), nil
}

func (j *Journal) ImportBackupMaintenanceBaseline(ctx context.Context, baseline Baseline, provider BackupExecutionObserver,
	db *sql.DB, evidence BackupMaintenanceBaselineEvidence, source *WitnessDirectory, witnessID string,
	witnessKey ed25519.PublicKey) (bool, error) {
	if j == nil || baseline.ResourceID != BackupMaintenanceQueueResource || db == nil || provider.Validate() != nil {
		return false, errors.New("invalid backup maintenance baseline import")
	}
	if err := evidence.VerifyRetained(ctx, source); err != nil {
		return false, err
	}
	return j.importObservedMaintenanceBaseline(ctx, "backup-maintenance-observer", baseline, source, witnessID, witnessKey,
		func(ctx context.Context) (ExecutionWitness, []byte, int64, error) {
			return observeBackupMaintenanceBaseline(ctx, baseline.Scope, provider, db, evidence, witnessID, j.now())
		})
}

func checkBackupMaintenanceBaselineAtAppend(ctx context.Context, tx *sql.Tx, scope Scope, snapshot []byte) error {
	c, err := decodeBackupMaintenanceCheckpoint(scope, snapshot)
	if err != nil {
		return err
	}
	if err := lockResource(ctx, tx, scope); err != nil {
		return err
	}
	var locked bool
	err = tx.QueryRowContext(ctx, `SELECT pg_catalog.pg_try_advisory_xact_lock_shared(
		pg_catalog.hashtextextended('backup-execution/owner/v1',0))`).Scan(&locked)
	if err != nil || !locked {
		return errors.Join(ErrResourceDrift, err)
	}
	var matched bool
	err = tx.QueryRowContext(ctx, `SELECT NOT pg_catalog.pg_is_in_recovery()
		AND pg_catalog.current_database()=$2 AND system.system_identifier::text=$1
		AND EXISTS (
			SELECT FROM fugue_backup_execution.maintenance_freeze_observation_v1 f
			CROSS JOIN fugue_backup_execution.maintenance_observation_v1 o
			WHERE f.system_id=$1 AND f.database_name=$2 AND f.cluster_id=$3 AND f.shadow_digest=$4
			AND f.queue_owner='worker' AND f.owner_at=$5 AND f.frozen_at=$6
			AND f.intent_digest=$7 AND f.approval_digest=$8
			AND EXISTS (SELECT FROM fugue_control.audit a
				WHERE a.kind='maintenance.backup_frozen' AND a.intent_digest=f.intent_digest AND a.subject_digest=f.approval_digest)
			AND o.owner='worker' AND o.owner_at=f.owner_at AND o.execution_owner='worker' AND o.worker_queue_capable
			AND o.handoff->>'status'='succeeded' AND o.handoff->'preview'='true'::jsonb
			AND (o.last_retention->>'createdAt')::timestamptz > f.frozen_at
			AND (o.last_retention->>'finishedAt')::timestamptz BETWEEN
				(o.last_retention->>'createdAt')::timestamptz AND o.observed_at
		) FROM pg_catalog.pg_control_system() system`, c.SystemID, c.Database, scope.ClusterID,
		c.Authority.ShadowDigest, c.OwnerAt, c.FrozenAt, c.IntentDigest, c.ApprovalDigest).Scan(&matched)
	if err != nil || !matched {
		return errors.Join(ErrResourceDrift, err)
	}
	return nil
}
