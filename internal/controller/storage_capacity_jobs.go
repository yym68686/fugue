package controller

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"fugue/internal/model"
	"fugue/internal/runtime"
	sc "fugue/internal/storagecapacity"
	storagekube "fugue/internal/storagecapacity/kube"
	"fugue/internal/store"
	corev1 "k8s.io/api/core/v1"
)

// The read-only review can authorize a Delete -> Retain transition, never
// deletion or rebinding. Pin the write to the live UID and resource version.
// A full re-observation after the patch remains mandatory.
func retainReviewedPV(ctx context.Context, c *kubeClient, s sc.LegacySource) error {
	if !s.Retained().Valid() {
		return sc.RevisionChanged()
	}
	if s.Valid() {
		return nil
	}
	var pv corev1.PersistentVolume
	if _, err := c.doJSON(ctx, http.MethodGet, "/api/v1/persistentvolumes/"+url.PathEscape(s.PVName), nil, &pv); err != nil {
		return err
	}
	ref := pv.Spec.ClaimRef
	if pv.Name != s.PVName || string(pv.UID) != s.PV || pv.Status.Phase != corev1.VolumeBound ||
		pv.Spec.StorageClassName != s.Class || pv.Spec.CSI == nil || pv.Spec.CSI.Driver != s.Driver || pv.Spec.CSI.VolumeHandle != s.Handle ||
		ref == nil || ref.Namespace != s.Namespace || ref.Name != s.Claim || string(ref.UID) != s.PVC ||
		len(pv.OwnerReferences) != 0 || pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
		return sc.RevisionChanged()
	}
	return patchTransferPolicy(ctx, c, &pv, corev1.PersistentVolumeReclaimRetain, false)
}

func prepareCapacityMount(ctx context.Context, c *kubeClient, app model.App, b sc.Binding, scheduling runtime.SchedulingConstraints) error {
	ns := runtime.NamespaceForTenant(app.TenantID)
	name := "prepare-" + b.Claim
	// An empty CSI volume must be formatted before its first mount. The
	// verifier only receives a read-only bind, including on that first mount.
	readOnlySource := b.Class() != sc.NodeFullClass
	check := "test -d /mount && awk '$5==\"/mount\" && $6 ~ /^ro(,|$)/ {ok=1} END{exit !ok}' /proc/self/mountinfo"
	spec := map[string]any{
		"automountServiceAccountToken": false,
		"restartPolicy":                "Never",
		"activeDeadlineSeconds":        180,
		"volumes":                      []map[string]any{{"name": "data", "persistentVolumeClaim": map[string]any{"claimName": b.Claim, "readOnly": readOnlySource}}},
	}
	if b.Reserved == 0 {
		spec["hostUsers"] = false
		check = runtime.RequireStorageUserNamespace + check
	}
	spec["containers"] = []map[string]any{{
		"name": "verify", "image": "busybox:1.36", "command": []string{"sh", "-ec", check},
		"volumeMounts":    []map[string]any{{"name": "data", "mountPath": "/mount", "readOnly": true}},
		"securityContext": map[string]any{"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "capabilities": map[string]any{"drop": []string{"ALL"}}},
	}}
	applyMovableRWOScheduling(spec, scheduling)
	obj := movableRWOPodObject(ns, name, capacityIdentity(app, b), spec)
	pod, err := runCapacityPod(ctx, c, ns, name, obj, b.PVC, scheduling, 3*time.Minute)
	if err != nil {
		return fmt.Errorf("prepare read-only PVC consumer: %w", err)
	}
	if err := c.deletePodWithUID(ctx, ns, name, string(pod.UID)); err != nil {
		return err
	}
	return waitForMovableRWOPodDeleted(ctx, c, ns, name)
}

// A deterministic Pod is the durable copy journal. Recovery observes the
// existing attempt. It must never overwrite, delete or restart a running copy.
func runCapacityPod(ctx context.Context, c *kubeClient, ns, name string, obj map[string]any, identity string, scheduling runtime.SchedulingConstraints, timeout time.Duration) (corev1.Pod, error) {
	collection := "/api/v1/namespaces/" + url.PathEscape(ns) + "/pods"
	podPath := collection + "/" + url.PathEscape(name)
	var pod corev1.Pod
	spec := obj["spec"].(map[string]any)
	digest := sc.Digest([]any{spec, identity})
	obj["metadata"].(map[string]any)["annotations"] = map[string]string{"fugue.pro/capacity-proof": digest}
	status, err := c.doJSON(ctx, http.MethodGet, podPath, nil, &pod)
	if status == http.StatusNotFound {
		status, err = c.doJSON(ctx, http.MethodPost, collection, obj, &pod)
		if status == http.StatusConflict {
			_, err = c.doJSON(ctx, http.MethodGet, podPath, nil, &pod)
		}
	}
	if err != nil {
		return pod, err
	}
	uid := pod.UID
	check := func() error {
		if pod.UID == "" || pod.UID != uid || pod.DeletionTimestamp != nil || pod.Annotations["fugue.pro/capacity-proof"] != digest ||
			pod.Spec.NodeSelector[kubeHostnameLabelKey] != scheduling.NodeSelector[kubeHostnameLabelKey] ||
			pod.Spec.NodeName != "" && pod.Spec.NodeName != scheduling.NodeSelector[kubeHostnameLabelKey] {
			return sc.RevisionChanged()
		}
		if value, ok := spec["hostUsers"].(bool); ok && (pod.Spec.HostUsers == nil || *pod.Spec.HostUsers != value) {
			return sc.Unsupported("the runtime must support isolated pod user namespaces")
		}
		return nil
	}
	if err := check(); err != nil {
		return pod, err
	}
	if err := waitForMovableRWOPodSucceeded(ctx, c, ns, name, timeout); err != nil {
		return pod, err
	}
	pod = corev1.Pod{}
	if _, err = c.doJSON(ctx, http.MethodGet, podPath, nil, &pod); err != nil {
		return pod, err
	}
	if pod.Spec.NodeName == "" || pod.Status.Phase != corev1.PodSucceeded {
		return pod, sc.RevisionChanged()
	}
	return pod, check()
}

// The pilot always copies on the enrolled node. GNU tar preserves sparse
// extents, numeric owners, ACLs, links and xattrs. It does not copy project IDs.
// GNU sparse 1.0 embeds the process ID in the archive. Use version 0.0
// so the digest is reproducible when reading the destination after sync.
const offlineVolumeCopy = `set -euo pipefail
export LC_ALL=C
cd /dst
rmdir lost+found 2>/dev/null || true
test -z "$(find . -mindepth 1 -maxdepth 1 -print -quit)"
test -z "$(find /src -xdev ! -type f ! -type d ! -type l -print -quit)"
archive() {
 tar --format=posix --pax-option=delete=atime,delete=ctime,exthdr.name=%d/PaxHeaders/%f --numeric-owner --sort=name --sparse-version=0.0 --acls --xattrs --xattrs-include='*' --one-file-system -C "$1" -cpf - .
}
archive /src | tar --numeric-owner --acls --xattrs --xattrs-include='*' -xpf - -C /dst
sync -f /dst
source_hash=$(archive /src | sha256sum)
target_hash=$(archive /dst | sha256sum)
test "$source_hash" = "$target_hash"
printf 'FUGUE_STREAM_SHA256=%s\n' "${target_hash%% *}"
`

func capacityCopyPod(ns string, app model.App, opID string, source, target sc.Binding, scheduling runtime.SchedulingConstraints) (string, map[string]any) {
	plan := movableRWOCopyPlan{sourceClaimName: source.Claim, targetClaimName: target.Claim}
	name := movableRWOMigrationResourceNames(app, target.Claim).copyPod
	labels := capacityIdentity(app, target)
	labels["fugue.pro/capacity-operation"] = opID
	obj := buildMovableRWOCopyPod(ns, name, labels, plan, scheduling)
	spec := obj["spec"].(map[string]any)
	spec["automountServiceAccountToken"] = false
	spec["activeDeadlineSeconds"] = 7200
	cmd := offlineVolumeCopy
	if source.Reserved == 0 || target.Reserved == 0 {
		spec["hostUsers"] = false
		cmd = runtime.RequireStorageUserNamespace + cmd
	}
	container := spec["containers"].([]map[string]any)[0]
	container["image"] = "debian:trixie-slim"
	container["command"] = []string{"/bin/bash", "-ec", cmd}
	container["securityContext"] = map[string]any{"allowPrivilegeEscalation": false}
	return name, obj
}

// Offline copies do not move traffic. Rotating the failover lease changes
// the immutable Deployment selector and prevents the stopped app from ever
// restarting. Keep the routing epoch stable and serialize copies independently.
// The operation lock, observed mounts and receipt still gate every cutover.
func (s *Service) renewCapacityFence(ctx context.Context, c *kubeClient, app model.App, operation, epoch string) error {
	current, err := s.currentAppFenceEpoch(ctx, c, app)
	if err != nil {
		return err
	}
	if current != epoch {
		return sc.RevisionChanged()
	}
	fence := leaseElector{
		client:         c,
		leaseNamespace: runtime.NamespaceForTenant(app.TenantID),
		leaseName:      runtime.ManagedAppResourceName(app) + "-storage-fence",
		identity:       operation,
		leaseDuration:  s.fenceLeaseDuration(),
	}
	held, err := fence.TryAcquireOrRenew(ctx, s.now().UTC())
	if err != nil {
		return err
	}
	if !held {
		return sc.Reject("storage_operation_active", "another storage operation holds the writer lease", "verify the previous operation has stopped before starting a new copy")
	}
	return nil
}

func (s *Service) executeStorageCapacity(ctx context.Context, op model.Operation, app model.App) error {
	if op.DesiredSpec == nil || op.ConfigBaseSpec == nil || op.Type != sc.Action || model.AppSpecSHA256(*op.ConfigBaseSpec) != model.AppSpecSHA256(app.Spec) {
		return sc.RevisionChanged()
	}
	if err := s.ensureOperationStillActiveContext(ctx, op.ID); err != nil {
		return err
	}
	c, err := s.kubeClient()
	if err != nil {
		return err
	}
	database := op.ServiceID != ""
	if !database && (app.Spec.PersistentStorage == nil || op.DesiredSpec.PersistentStorage == nil) {
		return sc.RevisionChanged()
	}
	next := app
	next.Spec = op.DesiredSpec.DeepCopy()
	legacy := database || !app.Spec.PersistentStorage.CapacityManaged()
	var svc model.BackingService
	origin := "adoption"
	owner := app
	var review sc.Adoption
	if legacy {
		review, err = s.Store.StorageAdoption(ctx, app, op.ID)
		if err != nil {
			return err
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, review.Approval.End)
		defer cancel()
		if op.ServiceID != review.Source.ServiceID {
			return sc.RevisionChanged()
		}
		if database {
			svc, err = s.Store.GetBackingService(op.ServiceID)
			if err != nil {
				return err
			}
			if svc.Spec.Postgres == nil || sc.Digest(*svc.Spec.Postgres) != review.Source.ServiceHash || !app.HasServiceBinding(svc.ID) {
				return sc.RevisionChanged()
			}
			next = postgresCapacityOwner(svc, op.ID)
			origin = sc.PostgresAdoption
		}
		owner = next
	}
	pool, err := s.Store.AppStoragePool(ctx, owner)
	if err != nil {
		return err
	}
	base, err := s.managedSchedulingConstraints(app.Spec.RuntimeID)
	if err != nil {
		return err
	}
	scheduling, err := pinStorageScheduling(app, pool.Policy, base)
	if err != nil {
		return err
	}
	// Only the target is managed on first adoption. Never call a provisioning
	// path for legacy media, even if the source has disappeared.
	source := sc.Binding{}
	proof := store.StorageCutover{}
	verifySource := func(helper string) error {
		if legacy {
			get := func(ctx context.Context, path string, out any) error {
				_, err := c.doJSON(ctx, http.MethodGet, path, nil, out)
				return err
			}
			var observed sc.LegacySource
			var blocked *sc.Blocker
			if database {
				observed, blocked = storagekube.InspectPostgres(ctx, get, svc, review.Source.SystemID, helper, op.ID)
			} else {
				observed, blocked = storagekube.InspectLegacy(ctx, get, app, helper, op.ID)
			}
			if blocked != nil {
				return blocked
			}
			if (sc.Digest(observed) != sc.Digest(review.Source) && sc.Digest(observed) != sc.Digest(review.Source.Retained())) || observed.UID != pool.Policy.NodeUID || pool.Node == nil || !pool.Node.Pool.Attached || !pool.Node.Policy.AllowsAdoption(pool.Node.Pool.Device) || pool.Node.Pool.ID != review.Approval.Pool {
				return sc.RevisionChanged()
			}
			if proof.Legacy != nil && proof.Legacy.Valid() && !observed.Valid() {
				return sc.RevisionChanged()
			}
			proof.Legacy = &observed
			source = sc.Binding{Claim: observed.Claim, PVC: observed.PVC}
			return nil
		}
		observed, err := s.ensureCapacityClaim(ctx, c, app, scheduling, "")
		if err != nil {
			return err
		}
		if source.PVC != "" && observed != source {
			return sc.RevisionChanged()
		}
		source = observed
		proof.Source = source
		return nil
	}
	helper := ""
	if legacy {
		helper = movableRWOMigrationResourceNames(app, next.Spec.PersistentStorage.ClaimName).copyPod
	}
	if err = verifySource(helper); err != nil {
		return err
	}
	proof.Target = source
	finish := func() error {
		_, err := s.finalizeManagedOperation(ctx, op, model.OperationStatusCompleted, func() (model.Operation, error) { return s.Store.CompleteStorageCapacity(op, app, proof) })
		return err
	}
	if !database && model.AppSpecSHA256(app.Spec) == model.AppSpecSHA256(*op.DesiredSpec) {
		return finish()
	}
	if app.Spec.Replicas != 0 || app.Status.CurrentReplicas != 0 || op.DesiredSpec.Replicas != 0 || (!legacy && !model.AppPersistentStorageSpecUsesMovableRWO(app.Spec.PersistentStorage)) {
		return sc.RevisionChanged()
	}
	epoch, err := s.currentAppFenceEpoch(ctx, c, app)
	if err != nil {
		return err
	}
	if err = s.renewCapacityFence(ctx, c, app, op.ID, epoch); err != nil {
		return err
	}
	if legacy {
		if err := retainReviewedPV(ctx, c, *proof.Legacy); err != nil {
			return err
		}
		if err := verifySource(helper); err != nil {
			return err
		}
		if !proof.Legacy.Valid() {
			return sc.RevisionChanged()
		}
	}
	ns := runtime.NamespaceForTenant(app.TenantID)
	var target sc.Binding
	// Recovery may observe a primary already owned by CNPG. A durable
	// receipt only permits validating and completing that exact handoff.
	resuming := database && review.Copy != nil
	if resuming {
		target, err = capacityBindingFor(next, pool, op.ID)
	} else {
		target, err = s.ensureCapacityClaim(ctx, c, next, scheduling, op.ID)
	}
	if err != nil {
		return err
	}
	if target.PVC == source.PVC || (!legacy && (target.ID != source.ID || target.Generation <= source.Generation)) ||
		legacy && (target.Generation != 1 || target.Class() != sc.NodeElasticClass || target.Placement.Source != origin || target.Limit != review.Source.Limit || target.PV == review.Source.PV) {
		return sc.RevisionChanged()
	}
	name, obj := capacityCopyPod(ns, app, op.ID, source, target, scheduling)
	// The sole exception for an interrupted copy is its own read-only source
	// mount. Its exact attempt and inputs are checked again on Pod readback.
	if !resuming {
		if err := verifyClaimsQuiescent(ctx, c, ns, source.Claim, target.Claim, name, op.ID); err != nil {
			return err
		}
	}
	if err := s.ensureOperationStillActiveContext(ctx, op.ID); err != nil {
		return err
	}
	if legacy {
		if err = verifySource(name); err != nil {
			return err
		}
		if _, err = s.Store.StorageAdoption(ctx, app, op.ID); err != nil {
			return err
		}
	}
	var podUID string
	var finished time.Time
	if saved := review.Copy; saved != nil {
		if saved.PVC != target.PVC || saved.PV != target.PV || saved.PodUID == "" || saved.Finished.IsZero() {
			return sc.RevisionChanged()
		}
		proof.CopySHA256, finished, podUID = saved.Digest, saved.Finished, saved.PodUID
	} else {
		pod, err := runCapacityPod(ctx, c, ns, name, obj, source.PVC+"/"+target.PVC, scheduling, s.movableRWOWaitTimeout())
		if err != nil {
			return fmt.Errorf("offline capacity copy: %w", err)
		}
		proof.CopySHA256, err = movableRWOTransferDigest(ctx, c, ns, name, "copy")
		if err != nil {
			return err
		}
		if len(pod.Status.ContainerStatuses) != 1 || pod.Status.ContainerStatuses[0].State.Terminated == nil {
			return sc.RevisionChanged()
		}
		finished = pod.Status.ContainerStatuses[0].State.Terminated.FinishedAt.Time
		if finished.IsZero() {
			return sc.RevisionChanged()
		}
		podUID = string(pod.UID)
		if legacy {
			receipt := sc.CopyReceipt{PodUID: podUID, PVC: target.PVC, PV: target.PV, Digest: proof.CopySHA256, Finished: finished}
			if err = s.Store.RecordAdoptionCopy(ctx, op, receipt); err != nil {
				return err
			}
		}
	}
	if err := s.waitForCopyInventory(ctx, owner, finished); err != nil {
		return err
	}
	for _, claim := range []string{source.Claim, target.Claim} {
		if resuming && claim == target.Claim {
			continue
		}
		if err := ensureMovableRWOSourceQuiescent(ctx, c, ns, claim); err != nil {
			return err
		}
	}
	if legacy {
		// A terminal copy is no longer a writer. Remove its mounts by UID and
		// verify the fence before binding the application to the new PVC.
		if err = c.deletePodWithUID(ctx, ns, name, podUID); err != nil {
			return err
		}
		if err = waitForMovableRWOPodDeleted(ctx, c, ns, name); err != nil {
			return err
		}
		if err = s.renewCapacityFence(ctx, c, app, op.ID, epoch); err != nil {
			return err
		}
		if err = s.ensureOperationStillActiveContext(ctx, op.ID); err != nil {
			return err
		}
	}
	if err = verifySource(""); err != nil {
		return err
	}
	proof.Target = target
	if database {
		proof.Database, err = s.adoptPostgresPrimary(ctx, c, app, svc, op, scheduling, proof, verifySource, epoch)
		if err != nil {
			return err
		}
		return finish()
	}
	if after, err := s.ensureCapacityClaim(ctx, c, next, scheduling, op.ID); err != nil {
		return err
	} else if after != target {
		return sc.RevisionChanged()
	}
	if err := finish(); err != nil {
		return err
	}
	if legacy {
		return nil
	}
	// Never reverse a committed cutover for best-effort helper cleanup.
	if err := c.deletePodWithUID(ctx, ns, name, podUID); err != nil && s.Logger != nil {
		s.Logger.Printf("cleanup verified copy pod %s: %v", name, err)
	}
	return nil
}

func (s *Service) waitForCopyInventory(ctx context.Context, app model.App, finished time.Time) error {
	wait, cancel := context.WithTimeout(ctx, 2*sc.FreshFor)
	defer cancel()
	for {
		p, err := s.Store.AppStoragePool(wait, app)
		if err != nil {
			return err
		}
		if p.Evidence != nil && p.Evidence.At.After(finished) && p.Evidence.Complete {
			return nil
		}
		select {
		case <-wait.Done():
			return fmt.Errorf("awaiting post-copy inventory: %w", wait.Err())
		case <-time.After(3 * time.Second):
		}
	}
}
