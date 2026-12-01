package releaseguardian

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"time"

	"fugue/internal/productioncontrol"
	"k8s.io/client-go/kubernetes"
)

const MaxBackupWorkerContinuityReportBytes = 128 << 10

// BackupWorkerContinuityComparison proves a later scan, not a second backup.
// It is the Worker half of API cleanup evidence, never release authorization.
type BackupWorkerContinuityComparison struct {
	BaselineDigest     string                                       `json:"baselineDigest"`
	Source             RegistryRehomeSource                         `json:"source"`
	Deployment         RecoveryRecordRef                            `json:"deployment"`
	Pod                RecoveryRecordRef                            `json:"pod"`
	ContainerStartedAt time.Time                                    `json:"containerStartedAt"`
	Readiness          RegistryRehomeHTTPObservation                `json:"readiness"`
	ScanFloor          time.Time                                    `json:"scanFloor"`
	Queue              productioncontrol.BackupExecutionObservation `json:"queue"`
	StartedAt          time.Time                                    `json:"startedAt"`
	FinishedAt         time.Time                                    `json:"finishedAt"`
}

// CompareBackupWorkerContinuity requires a baseline recorded before API
// cleanup and pinned independently of the report bytes. After the current
// readiness probe, record a new database time floor and wait for a scan
// strictly after both floors. No second artifact or backup is required.
func CompareBackupWorkerContinuity(ctx context.Context, client kubernetes.Interface, kube productioncontrol.ParticipationKubernetesBinding,
	database productioncontrol.BackupExecutionObserver, db *sql.DB, archive []byte, archivePin, group string,
	retained []byte, retainedPin string) (BackupWorkerContinuityComparison, error) {
	if db == nil {
		return BackupWorkerContinuityComparison{}, errors.New("backup continuity requires an enrolled PostgreSQL reader")
	}
	return compareBackupWorkerContinuity(ctx, client, kube, database, archive, archivePin, group, retained, retainedPin,
		readRegistryRehomeHTTP, func(ctx context.Context) (productioncontrol.BackupExecutionObservation, error) {
			return database.Observe(ctx, db)
		}, 2*time.Second)
}

func compareBackupWorkerContinuity(ctx context.Context, client kubernetes.Interface, kube productioncontrol.ParticipationKubernetesBinding,
	database productioncontrol.BackupExecutionObserver, archiveRaw []byte, archivePin, group string, retained []byte, retainedPin string,
	readHTTP registryRehomeHTTPReader, observe func(context.Context) (productioncontrol.BackupExecutionObservation, error),
	poll time.Duration) (BackupWorkerContinuityComparison, error) {
	var none BackupWorkerContinuityComparison
	if client == nil || kube.Validate() != nil || database.Validate() != nil || poll <= 0 {
		return none, errors.New("backup continuity requires independently enrolled providers and a bounded scan wait")
	}
	baseline, err := readBackupWorkerContinuityBaseline(retained, retainedPin, archivePin, group, kube, database)
	if err != nil {
		return none, err
	}
	archive, err := readReleaseRecoveryArchive(archiveRaw, archivePin)
	if err != nil {
		return none, err
	}
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	worker, err := readBackupWorkerForContinuity(ctx, client, kube, archive, group)
	if err != nil {
		return none, err
	}
	if !reflect.DeepEqual(baseline.Source, worker.source) || baseline.Deployment.UID != worker.placement.Deployment.UID ||
		baseline.Deployment.Name != worker.placement.Deployment.Name || baseline.Pod.Name != worker.pod.Name ||
		baseline.Pod.UID != string(worker.pod.UID) || !baseline.ContainerStartedAt.Equal(worker.started) ||
		baseline.Rollback != archive.rollback.version.Monitor.RecordDigest {
		return none, errors.New("backup continuity requires the same Worker release, Pod, container and retained rollback")
	}
	now := time.Now().UTC()
	if !now.After(baseline.FinishedAt) {
		return none, errors.New("backup continuity comparison requires a separate later observation")
	}
	before, err := observe(ctx)
	if err != nil {
		return none, err
	}
	if err := matchBackupContinuityEpoch(baseline.Artifact.BackupExecutionObservation, before); err != nil {
		return none, err
	}
	out := registryRehomeHealthEvidence{Route: RegistryRehomeRoute{BackupDatabase: database}}
	var floor time.Time
	var after productioncontrol.BackupExecutionObservation
	err = readRegistryRehomeBackupReadiness(ctx, archive.forward.release, worker.pod, worker.probe, readHTTP, &out, now, before,
		func(ctx context.Context) (productioncontrol.BackupExecutionObservation, error) {
			readback, err := observe(ctx) // DB clock after the exact Pod returned Ready.
			if err != nil {
				return productioncontrol.BackupExecutionObservation{}, err
			}
			if err := matchBackupContinuityEpoch(before, readback); err != nil {
				return productioncontrol.BackupExecutionObservation{}, err
			}
			floor = readback.ObservedAt
			if previous := *baseline.Artifact.ScanAt; previous.After(floor) {
				floor = previous
			}
			after, err = waitBackupContinuityScan(ctx, readback, worker, floor, observe, poll)
			return after, err
		})
	if err != nil {
		return none, err
	}
	if err := worker.recheck(ctx, client, kube, archive, group); err != nil {
		return none, err
	}
	return BackupWorkerContinuityComparison{BaselineDigest: retainedPin, Source: worker.source, Deployment: worker.placement.Deployment,
		Pod: recoveryRef(&worker.pod), ContainerStartedAt: worker.started, Readiness: out.PodHTTP[0], ScanFloor: floor,
		Queue: after, StartedAt: now, FinishedAt: time.Now().UTC()}, nil
}

func readBackupWorkerContinuityBaseline(raw []byte, pin, archivePin, group string, kube productioncontrol.ParticipationKubernetesBinding,
	db productioncontrol.BackupExecutionObserver) (BackupWorkerContinuityObservation, error) {
	var baseline BackupWorkerContinuityObservation
	if len(raw) == 0 || len(raw) > MaxBackupWorkerContinuityReportBytes || !digestPattern.MatchString(pin) ||
		digest(raw) != pin || decodeStrict(raw, &baseline) != nil {
		return BackupWorkerContinuityObservation{}, errors.New("backup Worker baseline differs from the independently pinned bytes")
	}
	a := baseline.Artifact
	source, dep, pod, ready := baseline.Source, baseline.Deployment, baseline.Pod, baseline.Readiness
	skew := registryRehomeBackupClockSkew
	if baseline.Kubernetes != kube || a.Provider != db || a.Resource != productioncontrol.BackupExecutionQueueResource ||
		source.Key != (Key{Component: productioncontrol.BackupExecutionReleaseComponent, Group: group}) || source.ArchiveDigest != archivePin ||
		!digestPattern.MatchString(source.MonitorDigest) || !digestPattern.MatchString(baseline.Rollback) ||
		dep.UID == "" || dep.UID != source.Deployment.UID || dep.Name != source.Deployment.Identity.Name || dep.ResourceVersion == "" ||
		pod.Name == "" || pod.Name != a.PodName || pod.UID == "" || pod.ResourceVersion == "" ||
		ready.Name != dep.Name || ready.PodUID != pod.UID || ready.Path != "/readyz" || ready.Host != "" ||
		!digestPattern.MatchString(ready.BodyDigest) || baseline.ContainerStartedAt.IsZero() || baseline.StartedAt.IsZero() ||
		baseline.FinishedAt.Before(baseline.StartedAt) || baseline.FinishedAt.Sub(baseline.StartedAt) > time.Minute ||
		a.ObservedAt.Before(baseline.StartedAt.Add(-skew)) || a.ObservedAt.After(baseline.FinishedAt.Add(skew)) ||
		a.RequireWorkerProgress(pod.UID, baseline.ContainerStartedAt.Add(skew), time.Time{}) != nil ||
		a.ArtifactCount <= 0 || a.BytesWritten <= 0 || !a.FinishedAt.After(baseline.ContainerStartedAt.Add(skew)) ||
		a.FinishedAt.Before(*a.OwnerAt) || a.FinishedAt.After(a.ObservedAt) || a.ObservedAt.Sub(a.FinishedAt) > 6*time.Hour {
		return BackupWorkerContinuityObservation{}, errors.New("invalid backup Worker baseline for the enrolled release, providers or evidence window")
	}
	return baseline, nil
}

func matchBackupContinuityEpoch(before, after productioncontrol.BackupExecutionObservation) error {
	if after.Provider != before.Provider || after.Resource != before.Resource || after.Owner != "worker" || !after.WorkerScanCapable ||
		before.OwnerAt == nil || after.OwnerAt == nil || !after.OwnerAt.Equal(*before.OwnerAt) || after.ObservedAt.Before(before.ObservedAt) {
		return errors.New("backup Worker owner, grant, primary or database clock changed during continuity observation")
	}
	return nil
}

func waitBackupContinuityScan(ctx context.Context, last productioncontrol.BackupExecutionObservation, worker backupContinuityWorker,
	floor time.Time, observe func(context.Context) (productioncontrol.BackupExecutionObservation, error),
	interval time.Duration) (productioncontrol.BackupExecutionObservation, error) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return productioncontrol.BackupExecutionObservation{}, errors.Join(errors.New("no later durable scan from the verified backup Worker"), ctx.Err())
		case <-ticker.C:
			next, err := observe(ctx)
			if err != nil {
				return productioncontrol.BackupExecutionObservation{}, err
			}
			if err := matchBackupContinuityEpoch(last, next); err != nil {
				return productioncontrol.BackupExecutionObservation{}, err
			}
			if next.ScanAt != nil && next.ScanAt.After(floor) {
				err := next.RequireWorkerProgress(string(worker.pod.UID), worker.started.Add(registryRehomeBackupClockSkew), floor)
				return next, err
			}
			last = next
		}
	}
}
