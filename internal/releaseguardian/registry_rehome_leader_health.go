package releaseguardian

import (
	"context"
	"errors"
	"time"

	"fugue/internal/declarativerelease"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
)

// RegistryRehomeLeaderLease pins the existing provider Lease. The sealed
// release independently names it; its namespace is the Deployment namespace.
type RegistryRehomeLeaderLease struct {
	Name string `json:"name"`
	UID  string `json:"uid"`
}

func (l RegistryRehomeLeaderLease) valid() bool {
	return componentPattern.MatchString(l.Name) && len(validation.IsDNS1123Subdomain(l.UID)) == 0
}

func verifyRegistryRehomeLeaderPair(current, rollback declarativerelease.PlanRelease) error {
	leader, elected := declarativerelease.JournalRehomeLeaderLease(current)
	other, rollbackElected := declarativerelease.JournalRehomeLeaderLease(rollback)
	if (elected || rollbackElected) && (!elected || !rollbackElected || leader != other ||
		current.Workload.Replicas != rollback.Workload.Replicas || privateRegistryRehomeWorker(current.ComponentID)) {
		return errors.New("registry rehome current and retained releases must preserve the same leader Lease and replica count")
	}
	return nil
}

type registryRehomeLeaderHealth struct {
	Lease              RecoveryRecordRef `json:"lease"`
	HolderPod          RecoveryRecordRef `json:"holderPod"`
	Epoch              int32             `json:"epoch"`
	DurationSeconds    int32             `json:"durationSeconds"`
	AcquiredAt         time.Time         `json:"acquiredAt"`
	ContainerStartedAt time.Time         `json:"containerStartedAt"`
	RenewedAt          time.Time         `json:"renewedAt"`
	ReadAt             time.Time         `json:"readAt"`
}

func (w registryRehomeLeaderHealth) stable() registryRehomeLeaderHealth {
	w.Lease.ResourceVersion = ""
	w.RenewedAt, w.ReadAt = time.Time{}, time.Time{}
	return w
}

func (w registryRehomeLeaderHealth) validWindow(start, end time.Time) bool {
	const skew = 2 * time.Second
	return w.Epoch >= 0 && w.DurationSeconds > 0 && w.DurationSeconds <= 300 &&
		!w.AcquiredAt.IsZero() && !w.AcquiredAt.After(w.RenewedAt) && !w.ContainerStartedAt.IsZero() &&
		w.RenewedAt.After(w.ContainerStartedAt) && !w.RenewedAt.After(w.ReadAt.Add(skew)) &&
		w.ReadAt.Before(w.RenewedAt.Add(min(30*time.Second, time.Duration(w.DurationSeconds)*time.Second))) &&
		!w.ReadAt.Before(start) && !w.ReadAt.After(end)
}

func (e registryRehomeHealthEvidence) checkLeaderEvidence(placement rehomePlacement, start, end time.Time) error {
	pin, w := e.Route.LeaderLease, e.Leader
	if pin == (RegistryRehomeLeaderLease{}) && w == nil {
		return nil
	}
	if !pin.valid() || w == nil || !w.validWindow(start, end) || w.Lease.Name != pin.Name ||
		w.Lease.UID != pin.UID || w.Lease.ResourceVersion == "" || w.HolderPod.Name == "" ||
		w.HolderPod.UID == "" || w.HolderPod.ResourceVersion == "" || len(e.PodHTTP) != 0 || len(e.PublicHTTP) != 0 {
		return errors.New("invalid leader Lease serving evidence")
	}
	for _, pod := range placement.Pods {
		if pod.UID == w.HolderPod.UID && pod.ResourceVersion == w.HolderPod.ResourceVersion {
			return nil
		}
	}
	return errors.New("leader Lease holder is not one of the exact serving Pods")
}

func readRegistryRehomeLeaderHealth(ctx context.Context, client kubernetes.Interface, release declarativerelease.PlanRelease,
	id declarativerelease.ResourceIdentity, placement rehomePlacement, out *registryRehomeHealthEvidence, start time.Time) error {
	pin := out.Route.LeaderLease
	leases := client.CoordinationV1().Leases(id.Namespace)
	first, err := leases.Get(ctx, pin.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	firstAt := time.Now().UTC()
	pods, err := readRehomeHealthPods(ctx, client, id, placement)
	if err != nil {
		return err
	}
	last, err := leases.Get(ctx, pin.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	lastAt := time.Now().UTC()
	before, err := matchRegistryRehomeLeader(first, pin, id.Namespace, release.Workload.Container, pods, firstAt)
	if err != nil {
		return err
	}
	after, err := matchRegistryRehomeLeader(last, pin, id.Namespace, release.Workload.Container, pods, lastAt)
	if err != nil {
		return err
	}
	if before.stable() != after.stable() || after.RenewedAt.Before(before.RenewedAt) {
		return errors.New("leader Lease holder or epoch changed during serving observation")
	}
	raw, err := declarativerelease.CanonicalJSON(after.stable())
	if err != nil {
		return err
	}
	out.Dependency = LayerHealth{State: HealthHealthy, ObservedAt: start.Format(time.RFC3339Nano), EvidenceDigest: digest(raw)}
	out.Leader = &after
	if err := out.checkLeaderEvidence(placement, start, lastAt); err != nil {
		return err
	}
	return ctx.Err()
}

func matchRegistryRehomeLeader(lease *coordinationv1.Lease, pin RegistryRehomeLeaderLease, namespace, container string,
	pods []corev1.Pod, at time.Time) (registryRehomeLeaderHealth, error) {
	var none registryRehomeLeaderHealth
	if lease == nil || !pin.valid() || lease.Name != pin.Name || string(lease.UID) != pin.UID ||
		lease.Namespace != namespace || lease.ResourceVersion == "" || lease.DeletionTimestamp != nil ||
		lease.Spec.HolderIdentity == nil || lease.Spec.AcquireTime == nil || lease.Spec.RenewTime == nil ||
		lease.Spec.LeaseTransitions == nil || lease.Spec.LeaseDurationSeconds == nil {
		return none, errors.New("leader Lease differs from the independently enrolled provider object")
	}
	for _, pod := range pods {
		if pod.Name != *lease.Spec.HolderIdentity || pod.Namespace != namespace || pod.UID == "" ||
			pod.ResourceVersion == "" || pod.DeletionTimestamp != nil || !podReady(pod) {
			continue
		}
		for _, status := range pod.Status.ContainerStatuses {
			if status.Name != container || !status.Ready || status.State.Running == nil {
				continue
			}
			w := registryRehomeLeaderHealth{Lease: recoveryRef(lease), HolderPod: recoveryRef(&pod),
				Epoch: *lease.Spec.LeaseTransitions, DurationSeconds: *lease.Spec.LeaseDurationSeconds,
				AcquiredAt: lease.Spec.AcquireTime.Time.UTC(), ContainerStartedAt: status.State.Running.StartedAt.Time.UTC(),
				RenewedAt: lease.Spec.RenewTime.Time.UTC(), ReadAt: at}
			if !w.validWindow(at, at) {
				return none, errors.New("leader Lease is expired or lacks a renewal from the running container")
			}
			return w, nil
		}
	}
	return none, errors.New("leader Lease is not held by an exact ready Pod for the deployed version")
}
