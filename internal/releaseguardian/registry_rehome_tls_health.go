package releaseguardian

import (
	"context"
	"errors"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/productioncontrol"
	corev1 "k8s.io/api/core/v1"
)

type registryRehomeTLSHealth struct {
	ClientIP      string `json:"clientIp"`
	ActivePass    int64  `json:"lastActivePass"`
	CompletedPass int64  `json:"lastCompletedPass"`
}

func readRegistryRehomeTLSHealth(ctx context.Context, release declarativerelease.PlanRelease, pods []corev1.Pod,
	probe declarativerelease.HealthProbe, readHTTP registryRehomeHTTPReader, out *registryRehomeHealthEvidence, now time.Time) error {
	if len(pods) != 1 || out.Route.workerDB == nil {
		return errors.New("TLS issuer health requires one exact Worker and an enrolled database reader")
	}
	pod := pods[0]
	address, _, err := registryRehomePodAddress(pod, release.Workload.Container, probe.Port)
	if err != nil {
		return err
	}
	ip, err := netip.ParseAddr(pod.Status.PodIP)
	if err != nil {
		return errors.New("TLS issuer Worker has no valid Pod IP")
	}
	provider := out.Route.TLSDatabase
	before, err := provider.ObserveWorker(ctx, out.Route.workerDB, ip)
	if err != nil {
		return err
	}
	body, err := readHTTP(ctx, address, "", probe.Path, probe.Expected)
	if err != nil || !digestPattern.MatchString(body) {
		return errors.New("TLS issuer exact Worker readiness probe failed")
	}
	raw, err := readRegistryRehomeHTTPBody(ctx, address, "", "/metrics")
	if err != nil {
		return err
	}
	health, err := readRehomeTLSMetrics(raw)
	if err != nil {
		return err
	}
	health.ClientIP = ip.Unmap().String()
	if err := verifyRehomeTLSProgress(health, pod, release.Workload.Container, before, time.Now().UTC()); err != nil {
		return err
	}
	after, err := provider.ObserveWorker(ctx, out.Route.workerDB, ip)
	if err != nil {
		return err
	}
	if before.Provider != after.Provider || before.PolicyGeneration != after.PolicyGeneration || *before.TransferUnix != *after.TransferUnix {
		return errors.New("TLS issuer ownership or policy changed during serving observation")
	}
	evidence, err := declarativerelease.CanonicalJSON(before)
	if err != nil {
		return err
	}
	out.Dependency = LayerHealth{State: HealthHealthy, ObservedAt: now.Format(time.RFC3339Nano), EvidenceDigest: digest(evidence)}
	out.PodHTTP = []RegistryRehomeHTTPObservation{{Name: probe.Name, PodUID: string(pod.UID), Address: address, Path: probe.Path, BodyDigest: body}}
	out.TLSIssuer = &health
	return ctx.Err()
}

func readRehomeTLSMetrics(raw []byte) (registryRehomeTLSHealth, error) {
	const prefix = "fugue_tls_issuer_"
	var result registryRehomeTLSHealth
	values := map[string]int64{}
	for _, line := range strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n") {
		key, text, ok := strings.Cut(line, " ")
		value, err := strconv.ParseInt(text, 10, 64)
		if !ok || !strings.HasPrefix(key, prefix) || err != nil || value < 0 || strconv.FormatInt(value, 10) != text {
			return result, errors.New("invalid TLS issuer progress metrics")
		}
		if _, duplicate := values[key]; duplicate {
			return result, errors.New("duplicate TLS issuer progress metric")
		}
		values[key] = value
	}
	result.ActivePass = values[prefix+"last_active_pass_timestamp_seconds"]
	result.CompletedPass = values[prefix+"last_completed_pass_timestamp_seconds"]
	if len(values) != 4 || values[prefix+"store_available"] != 1 || values[prefix+"owns_execution"] != 1 ||
		result.ActivePass <= 0 || result.CompletedPass <= 0 {
		return registryRehomeTLSHealth{}, errors.New("TLS issuer metrics do not show an active writer and a completed pass")
	}
	return result, nil
}

func verifyRehomeTLSProgress(health registryRehomeTLSHealth, pod corev1.Pod, container string,
	owner productioncontrol.TLSIssuerObservation, now time.Time) error {
	const skew = 3 * time.Second
	const maxAge = 80 * time.Second
	if owner.State != productioncontrol.TLSIssuerWorkerFenced || !owner.Fenced || owner.Owner != "worker" ||
		owner.TransferUnix == nil || owner.PolicyGeneration < 1 {
		return errors.New("TLS issuer did not retain its transferred writer")
	}
	for _, stamp := range []int64{health.ActivePass, health.CompletedPass} {
		when := time.Unix(stamp, 0)
		if stamp <= 0 || stamp < *owner.TransferUnix || when.After(now.Add(skew)) || now.Sub(when) > maxAge {
			return errors.New("TLS issuer has no fresh work after transfer")
		}
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == container && status.Ready && status.State.Running != nil && !status.State.Running.StartedAt.IsZero() {
			start := status.State.Running.StartedAt.Time.Truncate(time.Second)
			if !time.Unix(health.ActivePass, 0).Before(start) && !time.Unix(health.CompletedPass, 0).Before(start) {
				return nil
			}
		}
	}
	return errors.New("TLS issuer progress predates the observed Worker container")
}
