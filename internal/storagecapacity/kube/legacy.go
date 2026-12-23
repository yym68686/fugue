package kube

import (
	"context"
	"net/url"

	"fugue/internal/model"
	"fugue/internal/runtime"
	sc "fugue/internal/storagecapacity"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

// Get is intentionally read-only. Both preflight and controller cutover
// resolve from the saved application, never a caller-provided claim or path.
type Get func(context.Context, string, any) error

func NodeAvailable(node corev1.Node) bool {
	if node.DeletionTimestamp != nil || node.Spec.Unschedulable {
		return false
	}
	ready := false
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			ready = cond.Status == corev1.ConditionTrue
		}
		if cond.Type == corev1.NodeDiskPressure && cond.Status != corev1.ConditionFalse {
			return false
		}
	}
	return ready
}

func legacyNode(pv corev1.PersistentVolume) string {
	a := pv.Spec.NodeAffinity
	if a == nil || a.Required == nil || len(a.Required.NodeSelectorTerms) != 1 {
		return ""
	}
	term := a.Required.NodeSelectorTerms[0]
	if len(term.MatchExpressions) != 1 || len(term.MatchFields) != 0 {
		return ""
	}
	e := term.MatchExpressions[0]
	if e.Key != corev1.LabelHostname && e.Key != "openebs.io/nodename" || e.Operator != corev1.NodeSelectorOpIn || len(e.Values) != 1 || len(validation.IsDNS1123Subdomain(e.Values[0])) != 0 {
		return ""
	}
	return e.Values[0]
}

func legacyRWO(modes []corev1.PersistentVolumeAccessMode, mode *corev1.PersistentVolumeMode) bool {
	return len(modes) == 1 && modes[0] == corev1.ReadWriteOnce && (mode == nil || *mode == corev1.PersistentVolumeFilesystem)
}

// A live copy may only be resumed for that exact operation, with a read-only
// source. A terminal Pod cannot still be used as an active writer.
func sourceReaders(pods []corev1.Pod, claim, helper, operation string) int {
	count := 0
	for _, pod := range pods {
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		for _, vol := range pod.Spec.Volumes {
			ref := vol.PersistentVolumeClaim
			if ref == nil || ref.ClaimName != claim {
				continue
			}
			if helper != "" && operation != "" && pod.Name == helper && pod.Labels["fugue.pro/capacity-operation"] == operation && ref.ReadOnly {
				continue
			}
			count++
			break
		}
	}
	return count
}

func InspectLegacy(ctx context.Context, get Get, app model.App, helper, operation string) (sc.LegacySource, *sc.Blocker) {
	s := sc.LegacySource{Namespace: runtime.NamespaceForTenant(app.TenantID)}
	ps := app.Spec.PersistentStorage
	if !sc.AdoptableSource(ps) {
		return s, sc.Unsupported("legacy independent RWO source required")
	}
	s.Claim = runtime.PersistentStoragePVCName(app, *ps)
	s.Class = ps.StorageClassName
	s.Limit, _ = model.ParseStorageBytes(ps.StorageSize)
	return inspectVolume(ctx, get, s, helper, operation, func(s *sc.LegacySource, pvc corev1.PersistentVolumeClaim) string {
		if pvc.Labels[runtime.FugueLabelTenantID] != app.TenantID || pvc.Labels[runtime.FugueLabelAppID] != app.ID ||
			pvc.Labels[runtime.FugueLabelProjectID] != app.ProjectID {
			return "source ownership or protection against cascading deletion unverified"
		}
		if model.AppPersistentStorageSpecUsesMovableRWO(ps) {
			if len(pvc.OwnerReferences) != 0 || s.Reclaim != "Retain" {
				return "the legacy movable PV requires Retain and an independent claim"
			}
		} else {
			if len(pvc.OwnerReferences) != 1 || pvc.Labels[runtime.FugueLabelOwnerAppID] != app.ID {
				return "the managed claim must have exactly one matching application owner"
			}
			ref := pvc.OwnerReferences[0]
			name := runtime.ManagedAppResourceName(app)
			if ref.Kind != runtime.ManagedAppKind || ref.APIVersion != runtime.ManagedAppAPIVersion || ref.Name != name || ref.UID == "" || ref.Controller != nil && *ref.Controller {
				return "unexpected managed claim owner"
			}
			var owner runtime.ManagedAppObject
			path := "/apis/" + runtime.ManagedAppAPIVersion + "/namespaces/" + url.PathEscape(s.Namespace) + "/" + runtime.ManagedAppPlural + "/" + url.PathEscape(name)
			if err := get(ctx, path, &owner); err != nil || owner.Metadata.Name != name || owner.Metadata.Namespace != s.Namespace ||
				owner.Metadata.UID != string(ref.UID) || owner.Metadata.DeletionTimestamp != "" || owner.Spec.AppID != app.ID ||
				owner.Spec.TenantID != app.TenantID || owner.Spec.ProjectID != app.ProjectID || owner.Spec.AppSpec.Replicas != 0 ||
				owner.Spec.AppSpec.PersistentStorage == nil || runtime.PersistentStoragePVCName(app, *owner.Spec.AppSpec.PersistentStorage) != s.Claim {
				return "live managed owner or stopped claim identity differs from the reviewed application"
			}
			s.OwnerUID = string(ref.UID)
		}
		return ""
	})
}

type volumeOwner func(*sc.LegacySource, corev1.PersistentVolumeClaim) string

func inspectVolume(ctx context.Context, get Get, s sc.LegacySource, helper, operation string, owner volumeOwner) (sc.LegacySource, *sc.Blocker) {
	block := func(reason string) (sc.LegacySource, *sc.Blocker) {
		return s, sc.Reject("storage_source_unverified", reason, "verify source ownership, retention and single-writer isolation before retrying")
	}
	if s.Claim == "" || s.Class == "" || s.Limit <= 0 || get == nil {
		return block("source identity or observer unavailable")
	}
	ns := "/api/v1/namespaces/" + url.PathEscape(s.Namespace)
	var pvc corev1.PersistentVolumeClaim
	if err := get(ctx, ns+"/persistentvolumeclaims/"+url.PathEscape(s.Claim), &pvc); err != nil {
		return block("source PVC observation unavailable")
	}
	s.PVC = string(pvc.UID)
	s.PVName = pvc.Spec.VolumeName
	if pvc.Namespace != s.Namespace || pvc.Name != s.Claim || s.PVC == "" || s.PVName == "" || pvc.DeletionTimestamp != nil || pvc.Status.Phase != corev1.ClaimBound ||
		pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName != s.Class || !legacyRWO(pvc.Spec.AccessModes, pvc.Spec.VolumeMode) || pvc.Spec.Resources.Requests.Storage().Value() != s.Limit ||
		pvc.Status.Capacity.Storage().Value() != s.Limit || len(pvc.Status.Conditions) != 0 {
		return block("source PVC binding, access mode or limit differs from the application")
	}
	// Use one snapshot for both the bound volume and every possible alias.
	// A CSI provisioner can drop its deletion finalizer just after Retain,
	// changing resourceVersion without changing the binding. Comparing two
	// reads would race that legitimate update. The executor pins the approved
	// UID, handle, reverse binding and policy again at every transition.
	var volumes corev1.PersistentVolumeList
	if err := get(ctx, "/api/v1/persistentvolumes", &volumes); err != nil || volumes.Continue != "" {
		return block("source volume inventory incomplete")
	}
	var pv *corev1.PersistentVolume
	for i := range volumes.Items {
		if volumes.Items[i].Name == s.PVName {
			if pv != nil {
				return block("duplicate source volume in inventory")
			}
			pv = &volumes.Items[i]
		}
	}
	if pv == nil || pv.ResourceVersion == "" {
		return block("bound source PV absent or unversioned")
	}
	s.PV = string(pv.UID)
	s.Reclaim = string(pv.Spec.PersistentVolumeReclaimPolicy)
	s.Node = legacyNode(*pv)
	ref := pv.Spec.ClaimRef
	csi := pv.Spec.CSI
	if csi != nil {
		s.Driver = csi.Driver
		s.Handle = csi.VolumeHandle
		s.Filesystem = csi.FSType
	}
	if s.PV == "" || pv.Name != s.PVName || pv.DeletionTimestamp != nil || pv.Status.Phase != corev1.VolumeBound || ref == nil || ref.Name != s.Claim || ref.Namespace != s.Namespace || ref.UID != pvc.UID ||
		pv.Spec.StorageClassName != s.Class || pv.Spec.Capacity.Storage().Value() != s.Limit || !legacyRWO(pv.Spec.AccessModes, pv.Spec.VolumeMode) ||
		s.Node == "" || s.Driver != "local.csi.openebs.io" || s.Handle == "" || csi.ReadOnly {
		return block("source PV, CSI handle, node affinity or reverse claim binding unverified")
	}
	var node corev1.Node
	if err := get(ctx, "/api/v1/nodes/"+url.PathEscape(s.Node), &node); err != nil || node.Name != s.Node || node.UID == "" || !NodeAvailable(node) ||
		node.Labels[pv.Spec.NodeAffinity.Required.NodeSelectorTerms[0].MatchExpressions[0].Key] != s.Node {
		return block("source node is unreachable, not ready or has a different placement identity")
	}
	s.UID = string(node.UID)
	var pods corev1.PodList
	if err := get(ctx, ns+"/pods", &pods); err != nil || pods.Items == nil || pods.Continue != "" {
		return block("source pod list incomplete")
	}
	podCount := sourceReaders(pods.Items, s.Claim, helper, operation)
	s.Pods = &podCount
	var attachments storagev1.VolumeAttachmentList
	if err := get(ctx, "/apis/storage.k8s.io/v1/volumeattachments", &attachments); err != nil || attachments.Items == nil || attachments.Continue != "" {
		return block("attachment inventory incomplete")
	}
	count := 0
	for _, a := range attachments.Items {
		if name := a.Spec.Source.PersistentVolumeName; name != nil && *name == s.PVName {
			count++
		}
	}
	s.Attachments = &count
	if len(pv.OwnerReferences) != 0 {
		return block("source PV is subject to cascading deletion")
	}
	if reason := owner(&s, pvc); reason != "" {
		return block(reason)
	}
	if !s.Retained().Valid() {
		return block("source is referenced or lacks a verified ext4 filesystem")
	}
	// The target class cannot be a blank CSI device or a directory outside
	// the independently validated node pool.
	var class storagev1.StorageClass
	if err := get(ctx, "/apis/storage.k8s.io/v1/storageclasses/"+sc.NodeElasticClass, &class); err != nil || ValidateClass(class, sc.Binding{Placement: sc.Placement{Class: sc.NodeElasticClass}}) != nil {
		return block("target quota class is unavailable or inconsistent with its approved profile")
	}
	// Multiple PV objects can alias a CSI handle, even across namespaces.
	for _, v := range volumes.Items {
		if x := v.Spec.CSI; x != nil && x.Driver == s.Driver && x.VolumeHandle == s.Handle && v.UID != pv.UID {
			return block("another PV references the same CSI handle")
		}
	}
	return s, nil
}
