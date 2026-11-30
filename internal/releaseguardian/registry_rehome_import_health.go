package releaseguardian

import (
	"context"
	"errors"
	"net/netip"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/productioncontrol"
	corev1 "k8s.io/api/core/v1"
)

func readRegistryRehomeImportHealth(ctx context.Context, release declarativerelease.PlanRelease, intent string,
	pods []corev1.Pod, probe declarativerelease.HealthProbe, readHTTP registryRehomeHTTPReader,
	out *registryRehomeHealthEvidence, now time.Time) error {
	if len(pods) != 1 || out.Route.workerDB == nil {
		return errors.New("database import health requires one exact Worker and an enrolled database reader")
	}
	provider := out.Route.ImportDatabase
	initial, err := provider.Observe(ctx, out.Route.workerDB)
	if err != nil {
		return err
	}
	pod := pods[0]
	address, _, err := registryRehomePodAddress(pod, release.Workload.Container, probe.Port)
	if err != nil {
		return err
	}
	body, err := readHTTP(ctx, address, "", probe.Path, probe.Expected)
	if err != nil || !digestPattern.MatchString(body) {
		return errors.New("database import exact Worker readiness probe failed")
	}
	pollCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var poll productioncontrol.DatabaseImportPoll
	for {
		queue, sample, err := provider.ObservePoll(pollCtx, out.Route.workerDB)
		if err != nil {
			return err
		}
		if queue.PendingIntent != intent || !queue.ClaimsPaused || queue.HasRunning {
			return errors.New("database import journal intent or drainage changed during the serving observation")
		}
		if sample.PolledAt.After(initial.ObservedAt) {
			if err := verifyRegistryRehomeImportPoll(pod, release.Workload.Container, intent, queue, sample, now, time.Now().UTC()); err != nil {
				return err
			}
			poll = sample
			break
		}
		select {
		case <-pollCtx.Done():
			return errors.New("database import Worker did not poll the enrolled PostgreSQL primary during observation")
		case <-ticker.C:
		}
	}
	// Preserve the provider and authority in stable state. Keep the varying
	// poll timestamp in the full evidence only.
	raw, err := declarativerelease.CanonicalJSON(struct {
		Provider     productioncontrol.DatabaseImportObserver
		TransferUnix int64
		Intent       string
	}{initial.Provider, initial.TransferUnix, intent})
	if err != nil {
		return err
	}
	out.Dependency = LayerHealth{State: HealthHealthy, ObservedAt: now.Format(time.RFC3339Nano), EvidenceDigest: digest(raw)}
	out.PodHTTP = []RegistryRehomeHTTPObservation{{Name: probe.Name, PodUID: string(pod.UID), Address: address, Path: probe.Path, BodyDigest: body}}
	out.ImportPoll = &poll
	return ctx.Err()
}

func verifyRegistryRehomeImportPoll(pod corev1.Pod, container, intent string, queue productioncontrol.DatabaseImportObservation,
	poll productioncontrol.DatabaseImportPoll, start, end time.Time) error {
	const clockSkew = 3 * time.Second
	const maxPollAge = 20 * time.Second
	if !digestPattern.MatchString(intent) || queue.Resource != productioncontrol.DatabaseImportQueueResource || queue.Owner != "worker" ||
		!queue.WriterFenced || !queue.DrainFenced || !queue.NativeGate || !queue.ClaimsPaused || queue.HasRunning ||
		queue.PendingIntent != intent || poll.IntentDigest != intent ||
		queue.ObservedAt.Before(start.Add(-clockSkew)) || queue.ObservedAt.After(end.Add(clockSkew)) ||
		poll.PolledAt.After(queue.ObservedAt) || queue.ObservedAt.Sub(poll.PolledAt) > maxPollAge {
		return errors.New("database import queue does not show a fresh poll under the exact pending drained intent")
	}
	ip, err := netip.ParseAddr(pod.Status.PodIP)
	if err != nil || !ip.IsGlobalUnicast() || ip.Zone() != "" || pod.Spec.HostNetwork || ip.Unmap().String() != poll.ClientIP {
		return errors.New("database import poll did not originate from the observed Worker Pod")
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == container && status.Ready && status.State.Running != nil && !status.State.Running.StartedAt.IsZero() &&
			poll.PolledAt.After(status.State.Running.StartedAt.Time.Add(clockSkew)) {
			return nil
		}
	}
	return errors.New("database import poll did not follow the observed Worker container start")
}
