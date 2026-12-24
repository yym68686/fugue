package kube

import (
	"context"
	"net/url"
	"strings"

	"fugue/internal/runtime"
	sc "fugue/internal/storagecapacity"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
)

// Absence, a partially released binding and a fully retained pair are
// distinct. Never infer absence from a single 404 or incomplete list.
type RetainedPair struct {
	Claim *corev1.PersistentVolumeClaim
	PV    *corev1.PersistentVolume
}

func (p RetainedPair) Bound() bool {
	return p.Claim != nil && p.PV != nil && p.PV.Status.Phase == corev1.VolumeBound
}
func (p RetainedPair) Gone() bool { return p.Claim == nil && p.PV == nil }

func InspectRetained(ctx context.Context, get Get, s sc.LegacySource, target *sc.RetainedCopy) (RetainedPair, error) {
	var pair RetainedPair
	var node corev1.Node
	var pods corev1.PodList
	var claims corev1.PersistentVolumeClaimList
	var pvs corev1.PersistentVolumeList
	var attachments storagev1.VolumeAttachmentList
	ns := "/api/v1/namespaces/" + url.PathEscape(s.Namespace)
	if get(ctx, "/api/v1/nodes/"+url.PathEscape(s.Node), &node) != nil || node.Name != s.Node || string(node.UID) != s.UID || !NodeAvailable(node) ||
		get(ctx, ns+"/pods", &pods) != nil || pods.Items == nil || pods.Continue != "" ||
		get(ctx, ns+"/persistentvolumeclaims", &claims) != nil || claims.Items == nil || claims.Continue != "" ||
		get(ctx, "/api/v1/persistentvolumes", &pvs) != nil || pvs.Items == nil || pvs.Continue != "" ||
		get(ctx, "/apis/storage.k8s.io/v1/volumeattachments", &attachments) != nil || attachments.Items == nil || attachments.Continue != "" {
		return pair, sc.Reject("storage_reclaim_unverified", "incomplete node or binding inventory", "inspect node readiness and full claim, PV, pod and attachment inventories")
	}
	for _, pod := range pods.Items {
		for _, v := range pod.Spec.Volumes {
			if ref := v.PersistentVolumeClaim; ref != nil && ref.ClaimName == s.Claim {
				return pair, sc.RetirementBlocked()
			}
		}
	}
	for _, a := range attachments.Items {
		if p := a.Spec.Source.PersistentVolumeName; p != nil && *p == s.PVName {
			return pair, sc.RetirementBlocked()
		}
	}
	for i := range claims.Items {
		c := &claims.Items[i]
		if c.Name == s.Claim || string(c.UID) == s.PVC || c.Spec.VolumeName == s.PVName {
			if pair.Claim != nil || c.Namespace != s.Namespace || c.Name != s.Claim || string(c.UID) != s.PVC || c.Spec.VolumeName != s.PVName || c.DeletionTimestamp != nil || c.Status.Phase != corev1.ClaimBound {
				return pair, sc.RevisionChanged()
			}
			pair.Claim = c
		}
	}
	for i := range pvs.Items {
		pv := &pvs.Items[i]
		csi, ref := pv.Spec.CSI, pv.Spec.ClaimRef
		if pv.Name == s.PVName || string(pv.UID) == s.PV || csi != nil && csi.Driver == s.Driver && csi.VolumeHandle == s.Handle || ref != nil && string(ref.UID) == s.PVC {
			if pair.PV != nil || pv.Name != s.PVName || string(pv.UID) != s.PV || csi == nil || csi.Driver != s.Driver || csi.VolumeHandle != s.Handle ||
				ref == nil || string(ref.UID) != s.PVC || ref.Namespace != s.Namespace || ref.Name != s.Claim || pv.DeletionTimestamp != nil || pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain ||
				pv.Status.Phase != corev1.VolumeBound && pv.Status.Phase != corev1.VolumeReleased {
				return pair, sc.RevisionChanged()
			}
			pair.PV = pv
		}
	}
	if target == nil {
		return pair, nil
	}
	if c := pair.Claim; c != nil {
		if !pair.Bound() || c.Spec.StorageClassName == nil || *c.Spec.StorageClassName != s.Class || c.Status.Capacity.Storage().Value() != s.Limit ||
			s.OwnerUID != "" && (len(c.OwnerReferences) != 1 || string(c.OwnerReferences[0].UID) != s.OwnerUID) {
			return pair, sc.RevisionChanged()
		}
	}
	if pv := pair.PV; pv != nil && (legacyNode(*pv) != s.Node || pv.Spec.StorageClassName != s.Class || pv.Spec.Capacity.Storage().Value() != s.Limit) {
		return pair, sc.RevisionChanged()
	}
	if !liveTarget(*target, claims.Items, pvs.Items, pods.Items) {
		return pair, sc.Reject("storage_target_unverified", "a migrated claim has no unique ready writer on its enrolled node", "verify the new PVC, PV, bound pod and node before retiring the source")
	}
	if s.ServiceID != "" && !postgresCutover(ctx, get, *target) {
		return pair, sc.Reject("storage_primary_unverified", "database cutover or the old primary fence is unverified", "check the stable endpoint, system identifier, live primary and disabled old cluster")
	}
	return pair, nil
}

func liveTarget(t sc.RetainedCopy, claims []corev1.PersistentVolumeClaim, pvs []corev1.PersistentVolume, pods []corev1.Pod) bool {
	var name string
	for _, c := range claims {
		if c.Name == t.Claim || string(c.UID) == t.PVC {
			if name != "" || c.Namespace != t.Source.Namespace || c.Name != t.Claim || string(c.UID) != t.PVC || c.DeletionTimestamp != nil || c.Status.Phase != corev1.ClaimBound ||
				c.Spec.StorageClassName == nil || *c.Spec.StorageClassName != sc.NodeElasticClass {
				return false
			}
			name = c.Spec.VolumeName
		}
	}
	found := false
	for _, pv := range pvs {
		ref := pv.Spec.ClaimRef
		if pv.Name == name || string(pv.UID) == t.PV || ref != nil && string(ref.UID) == t.PVC {
			if found || name == "" || pv.Name != name || string(pv.UID) != t.PV || ref == nil || ref.Namespace != t.Source.Namespace || ref.Name != t.Claim || string(ref.UID) != t.PVC ||
				pv.Spec.StorageClassName != sc.NodeElasticClass || pv.DeletionTimestamp != nil || pv.Status.Phase != corev1.VolumeBound || pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
				return false
			}
			found = true
		}
	}
	writers := 0
	for _, pod := range pods {
		for _, v := range pod.Spec.Volumes {
			if c := v.PersistentVolumeClaim; c != nil && c.ClaimName == t.Claim {
				if pod.Spec.NodeName != t.Source.Node || c.ReadOnly || pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning {
					return false
				}
				if t.Source.ServiceID != "" && (pod.Name != t.Claim || pod.Labels["cnpg.io/cluster"] != sc.PostgresTarget(t.Operation)) {
					return false
				}
				ready := false
				for _, cond := range pod.Status.Conditions {
					if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
						ready = true
					}
				}
				if !ready {
					return false
				}
				writers++
				break
			}
		}
	}
	return found && writers == 1
}

func postgresCutover(ctx context.Context, get Get, t sc.RetainedCopy) bool {
	s := t.Source
	ns := url.PathEscape(s.Namespace)
	prefix := "/apis/" + runtime.CloudNativePGAPIVersion + "/namespaces/" + ns + "/clusters/"
	var old, current postgresOwner
	name := sc.PostgresTarget(t.Operation)
	if get(ctx, prefix+url.PathEscape(s.Cluster), &old) != nil || get(ctx, prefix+name, &current) != nil {
		return false
	}
	a := old.Metadata.Annotations
	if string(old.Metadata.UID) != s.OwnerUID || old.Metadata.DeletionTimestamp != nil || old.Status.Ready != 0 ||
		a[runtime.CloudNativePGHibernationAnno] != "on" || a["cnpg.io/reconciliationLoop"] != "disabled" || strings.TrimSpace(a["cnpg.io/fencedInstances"]) != `["*"]` ||
		current.Metadata.Name != name || current.Metadata.DeletionTimestamp != nil || current.Status.Ready != 1 || current.Status.Primary != t.Claim || current.Status.SystemID != s.SystemID {
		return false
	}
	var services corev1.ServiceList
	if get(ctx, "/api/v1/namespaces/"+ns+"/services", &services) != nil || services.Continue != "" {
		return false
	}
	for _, svc := range services.Items {
		if string(svc.UID) == s.EndpointUID {
			return svc.DeletionTimestamp == nil && svc.Spec.Selector["cnpg.io/cluster"] == name && svc.Spec.Selector["cnpg.io/instanceRole"] == "primary" && len(svc.Spec.Selector) == 2
		}
	}
	return false
}
