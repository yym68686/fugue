package releaseguardian

import (
	"context"
	"errors"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/productioncontrol"
	corev1 "k8s.io/api/core/v1"
)

type registryRehomeBackupHealth struct {
	PodUID             string    `json:"podUid"`
	ContainerStartedAt time.Time `json:"containerStartedAt"`
	OwnerAt            time.Time `json:"ownerAt"`
	ScanAt             time.Time `json:"scanAt"`
	ReadAt             time.Time `json:"readAt"`
}

const registryRehomeBackupClockSkew = 3 * time.Second

func (scan registryRehomeBackupHealth) validWindow(start, end time.Time) bool {
	return !scan.OwnerAt.IsZero() && !scan.ContainerStartedAt.IsZero() && !scan.ScanAt.Before(scan.OwnerAt) &&
		scan.ScanAt.After(scan.ContainerStartedAt.Add(registryRehomeBackupClockSkew)) &&
		!scan.ReadAt.Before(start.Add(-registryRehomeBackupClockSkew)) && !scan.ReadAt.After(end.Add(registryRehomeBackupClockSkew)) &&
		!scan.ScanAt.After(scan.ReadAt) && scan.ReadAt.Sub(scan.ScanAt) <= 2*time.Minute
}

func readRegistryRehomeBackupHealth(ctx context.Context, release declarativerelease.PlanRelease, pods []corev1.Pod,
	probe declarativerelease.HealthProbe, readHTTP registryRehomeHTTPReader, out *registryRehomeHealthEvidence, now time.Time) error {
	if len(pods) != 1 || out.Route.workerDB == nil {
		return errors.New("backup execution health requires one exact Worker and an enrolled database reader")
	}
	provider := out.Route.BackupDatabase
	before, err := provider.Observe(ctx, out.Route.workerDB)
	if err != nil {
		return err
	}
	return readRegistryRehomeBackupReadiness(ctx, release, pods[0], probe, readHTTP, out, now, before,
		func(ctx context.Context) (productioncontrol.BackupExecutionObservation, error) {
			return provider.Observe(ctx, out.Route.workerDB)
		})
}

func readRegistryRehomeBackupReadiness(ctx context.Context, release declarativerelease.PlanRelease, pod corev1.Pod,
	probe declarativerelease.HealthProbe, readHTTP registryRehomeHTTPReader, out *registryRehomeHealthEvidence, now time.Time,
	before productioncontrol.BackupExecutionObservation,
	observe func(context.Context) (productioncontrol.BackupExecutionObservation, error)) error {
	address, _, err := registryRehomePodAddress(pod, release.Workload.Container, probe.Port)
	if err != nil {
		return err
	}
	body, err := readHTTP(ctx, address, "", probe.Path, probe.Expected)
	if err != nil || !digestPattern.MatchString(body) {
		return errors.New("backup execution exact Worker readiness probe failed")
	}
	after, err := observe(ctx)
	if err != nil {
		return err
	}
	scan, err := verifyRegistryRehomeBackupProgress(pod, release.Workload.Container, out.Route.BackupDatabase, before, after, now, time.Now().UTC())
	if err != nil {
		return err
	}
	evidence, err := declarativerelease.CanonicalJSON(struct {
		Provider productioncontrol.BackupExecutionObserver
		Resource string
		OwnerAt  time.Time
	}{after.Provider, after.Resource, scan.OwnerAt})
	if err != nil {
		return err
	}
	out.Dependency = LayerHealth{State: HealthHealthy, ObservedAt: now.Format(time.RFC3339Nano), EvidenceDigest: digest(evidence)}
	out.PodHTTP = []RegistryRehomeHTTPObservation{{Name: probe.Name, PodUID: string(pod.UID), Address: address, Path: probe.Path, BodyDigest: body}}
	out.BackupScan = &scan
	return ctx.Err()
}

func verifyRegistryRehomeBackupProgress(pod corev1.Pod, container string, provider productioncontrol.BackupExecutionObserver,
	before, after productioncontrol.BackupExecutionObservation, start, end time.Time) (registryRehomeBackupHealth, error) {
	const skew = registryRehomeBackupClockSkew
	if before.Provider != provider || after.Provider != provider || before.Resource != productioncontrol.BackupExecutionQueueResource ||
		after.Resource != before.Resource || before.Owner != "worker" || !before.WorkerScanCapable || before.OwnerAt == nil ||
		after.OwnerAt == nil || !after.OwnerAt.Equal(*before.OwnerAt) || before.ObservedAt.Before(start.Add(-skew)) ||
		after.ObservedAt.Before(before.ObservedAt) || after.ObservedAt.After(end.Add(skew)) {
		return registryRehomeBackupHealth{}, errors.New("backup execution owner, grant or PostgreSQL observation window changed during the readiness probe")
	}
	started, err := backupReadyContainerStart(pod, container)
	if err != nil {
		return registryRehomeBackupHealth{}, err
	}
	if err := after.RequireWorkerProgress(string(pod.UID), started.Add(skew), time.Time{}); err != nil {
		return registryRehomeBackupHealth{}, err
	}
	return registryRehomeBackupHealth{PodUID: string(pod.UID), ContainerStartedAt: started, OwnerAt: after.OwnerAt.UTC(),
		ScanAt: after.ScanAt.UTC(), ReadAt: after.ObservedAt.UTC()}, nil
}

func backupReadyContainerStart(pod corev1.Pod, container string) (time.Time, error) {
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name != container || !status.Ready || status.State.Running == nil || status.State.Running.StartedAt.IsZero() {
			continue
		}
		return status.State.Running.StartedAt.Time.UTC(), nil
	}
	return time.Time{}, errors.New("backup execution progress lacks the ready Worker container start")
}
