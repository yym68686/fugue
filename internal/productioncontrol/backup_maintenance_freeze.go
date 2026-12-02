package productioncontrol

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

// BackupMaintenanceFreezePlan preserves the verified Worker and pins its
// ownership epoch. The approval closes only the legacy handoff boundary.
type BackupMaintenanceFreezePlan struct {
	SystemID     string    `json:"systemId"`
	Database     string    `json:"database"`
	WorkerSince  time.Time `json:"workerSince"`
	ShadowDigest string    `json:"shadowDigest"`
}

func DraftBackupMaintenanceFreeze(cluster, request string, o BackupMaintenanceObservation, shadow []byte) (Submission, error) {
	if o.OwnerAt == nil || o.RequireRetentionAfter(*o.OwnerAt, *o.OwnerAt) != nil ||
		len(shadow) > MaxPayloadBytes || !json.Valid(shadow) {
		return Submission{}, errors.New("backup maintenance freeze needs reviewed shadow evidence and a verified serving Worker")
	}
	return backupMaintenanceFreezeSubmission(cluster, request, BackupMaintenanceFreezePlan{
		SystemID: o.Provider.SystemID, Database: o.Provider.Database, WorkerSince: o.OwnerAt.UTC(), ShadowDigest: digest(shadow),
	})
}

func backupMaintenanceFreezeSubmission(cluster, request string, p BackupMaintenanceFreezePlan) (Submission, error) {
	if !validPostgresObservationIdentity(p.SystemID, p.Database, "backup-observer") ||
		p.WorkerSince.IsZero() || p.WorkerSince.Nanosecond()%1000 != 0 || !digestPattern.MatchString(p.ShadowDigest) {
		return Submission{}, errors.New("invalid backup maintenance freeze predecessor")
	}
	p.WorkerSince = p.WorkerSince.UTC()
	predecessor, err := signedBytes("fugue.production.backup-maintenance-worker.v1", struct {
		SystemID    string    `json:"systemId"`
		Database    string    `json:"database"`
		WorkerSince time.Time `json:"workerSince"`
	}{p.SystemID, p.Database, p.WorkerSince})
	if err != nil {
		return Submission{}, err
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return Submission{}, err
	}
	i, err := NewIntent(cluster, BackupMaintenanceQueueResource, request, Maintenance, 1,
		digest(predecessor), digest(raw), digest(predecessor), raw)
	return Submission{i, raw}, err
}

func InspectBackupMaintenanceFreeze(s Submission) (BackupMaintenanceFreezePlan, error) {
	var p BackupMaintenanceFreezePlan
	if err := decodeControlJSON(s.Payload, &p); err != nil {
		return p, err
	}
	want, err := backupMaintenanceFreezeSubmission(s.Intent.ClusterID, s.Intent.RequestID, p)
	if err != nil || s.Intent != want.Intent || !bytes.Equal(s.Payload, want.Payload) {
		return p, errors.New("invalid canonical backup maintenance freeze intent")
	}
	return p, nil
}

// ApplyBackupMaintenanceFreeze verifies recorded owner approval inside the
// transaction that freezes the provider and appends its execution receipt.
func (j *Journal) ApplyBackupMaintenanceFreeze(ctx context.Context, cluster, actor, intentRef, approvalRef string) (Recorded, error) {
	if j == nil || !tokenPattern.MatchString(cluster) || !tokenPattern.MatchString(actor) ||
		!digestPattern.MatchString(intentRef) || !digestPattern.MatchString(approvalRef) {
		return Recorded{}, errors.New("invalid backup maintenance freeze request")
	}
	return j.record(ctx, intentRef, func(tx *sql.Tx) (bool, error) {
		if _, err := tx.ExecContext(ctx, `SET LOCAL lock_timeout = '5s'`); err != nil {
			return false, err
		}
		if err := lockResource(ctx, tx, Scope{cluster, BackupMaintenanceQueueResource}); err != nil {
			return false, err
		}
		i, raw, err := readIntent(ctx, tx, intentRef)
		if err != nil {
			return false, err
		}
		if _, err := InspectBackupMaintenanceFreeze(Submission{i, raw}); err != nil || i.ClusterID != cluster {
			return false, errors.New("backup maintenance freeze differs from the recorded plan")
		}
		var same bool
		err = tx.QueryRowContext(ctx, `SELECT intent_digest=$2 AND approval_digest=$3
			FROM fugue_backup_execution.maintenance_freeze_observation_v1
			WHERE cluster_id=$1 AND intent_digest IS NOT NULL`, cluster, intentRef, approvalRef).Scan(&same)
		if err == nil {
			if !same {
				return false, errors.New("backup maintenance freeze has a different recorded decision")
			}
			return false, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return false, err
		}
		if err := verifyRecordedApproval(ctx, tx, j, i, intentRef, approvalRef); err != nil {
			return false, err
		}
		var created bool
		err = tx.QueryRowContext(ctx, `SELECT fugue_backup_execution.apply_approved_maintenance_freeze_v1($1,$2,$3)`,
			intentRef, approvalRef, actor).Scan(&created)
		return created, err
	})
}
