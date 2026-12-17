package controller

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
)

// transferVolume records the identity of an existing disk and just the
// information needed to recreate its original claim on a pre-commit rollback.
// It carries no volume contents or credentials.
type transferVolume struct {
	UID    string                               `json:"uid"`
	Policy corev1.PersistentVolumeReclaimPolicy `json:"policy"`
	Serial string                               `json:"serial"`
}

func (m *transferDatabase) sourceRef() corev1.ObjectReference {
	st := m.state
	return transferRef(m.src, st.SourcePVC, st.SourcePVCUID)
}
func (m *transferDatabase) targetRef() corev1.ObjectReference {
	st := m.state
	return transferRef(m.dst, st.TargetName+"-1", st.PrimaryPVCUID)
}
func transferRef(ns, name, uid string) corev1.ObjectReference {
	return corev1.ObjectReference{APIVersion: "v1", Kind: "PersistentVolumeClaim", Namespace: ns, Name: name, UID: types.UID(uid)}
}
func transferClaimPath(r corev1.ObjectReference) string {
	return "/api/v1/namespaces/" + url.PathEscape(r.Namespace) + "/persistentvolumeclaims/" + url.PathEscape(r.Name)
}
func transferRefMatches(ref *corev1.ObjectReference, expected corev1.ObjectReference) bool {
	return ref != nil && expected.UID != "" && ref.Namespace == expected.Namespace && ref.Name == expected.Name && ref.UID == expected.UID
}
func transferPVPath(st *coldPostgresState) string {
	return "/api/v1/persistentvolumes/" + url.PathEscape(st.SourcePV)
}

// Authorize only an unchanged, single primary filesystem on the same node.
// A class's current free space is immaterial to a PV that is already bound.
func (m *transferDatabase) inspectTransferVolume(ctx context.Context, c *kubeClient) error {
	st := m.state
	node, ok, err := c.getNode(ctx, st.SourceNode)
	if err != nil {
		return err
	}
	if !ok || !managedSharedNodeSchedulable(node) || !nodeLabelsMatchSelector(node.Metadata.Labels, m.scheduling.NodeSelector) {
		return fmt.Errorf("current database node %s is not available in the destination runtime", st.SourceNode)
	}
	p, err := loadStoragePlacement(ctx, c, m.src, []storageClaimRequest{{Name: st.SourcePVC, Class: st.TargetClass}})
	if err != nil {
		return err
	}
	if reason := p.rejection(node); reason != "" {
		return fmt.Errorf("source storage placement: %s", reason)
	}
	claim := p.claims[0]
	pv, pvc := claim.pv, claim.pvc
	if pvc == nil || string(pvc.UID) != st.SourcePVCUID || pvc.Spec.VolumeName != st.SourcePV || pvc.Status.Phase != corev1.ClaimBound ||
		pvc.Labels["cnpg.io/pvcRole"] != "PG_DATA" || pvc.Annotations["cnpg.io/nodeSerial"] == "" || len(pvc.OwnerReferences) != 1 ||
		string(pvc.OwnerReferences[0].UID) != st.SourceUID || pvc.OwnerReferences[0].Kind != "Cluster" || pvc.OwnerReferences[0].Name != st.SourceName {
		return fmt.Errorf("source primary must have one verified database owner")
	}
	size, err := resource.ParseQuantity(st.TargetSize)
	if err != nil || pv == nil || pv.UID == "" || pv.Name != st.SourcePV || pv.Status.Phase != corev1.VolumeBound ||
		!transferRefMatches(pv.Spec.ClaimRef, m.sourceRef()) || pv.Spec.StorageClassName != st.TargetClass ||
		pv.Spec.Capacity.Storage().Cmp(size) != 0 || pvc.Spec.Resources.Requests.Storage().Cmp(size) != 0 ||
		!slices.Equal(pvc.Spec.AccessModes, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}) ||
		pvc.Spec.VolumeMode == nil || *pvc.Spec.VolumeMode != corev1.PersistentVolumeFilesystem || len(pv.OwnerReferences) > 0 ||
		(pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete && pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain) {
		return fmt.Errorf("transfer requires a matching bound RWO filesystem with no pending resize")
	}
	vol := transferVolume{UID: string(pv.UID), Policy: pv.Spec.PersistentVolumeReclaimPolicy, Serial: pvc.Annotations["cnpg.io/nodeSerial"]}
	if st.TransferVolume != nil && *st.TransferVolume != vol {
		return fmt.Errorf("recorded source volume changed")
	}
	st.TransferVolume = &vol
	raw, found, err := c.getRawObject(ctx, "/api/v1/namespaces/"+url.PathEscape(m.src)+"/pods/"+url.PathEscape(st.SourcePVC))
	if err != nil || !found || normalizeKubeMap(raw["metadata"])["uid"] != st.SourcePodUID {
		return fmt.Errorf("source primary Pod changed while inspecting data layout")
	}
	if err := coldRecordVolumeLayout(raw, st); err != nil {
		return err
	}
	if path.Dir(st.SourceDataPath) != st.SourceMountPath {
		return fmt.Errorf("unsupported primary volume layout")
	}
	// Fail before draining if the controller cannot protect this PV.
	return patchTransferPolicy(ctx, c, pv, corev1.PersistentVolumeReclaimRetain, true)
}

// A prebound PVC can wait while the old namespace is still serving. The
// provisioner must never see a new unpinned claim, even during rollback.
func (m *transferDatabase) createPinnedClaim(ctx context.Context, c *kubeClient, ref corev1.ObjectReference, restore bool) error {
	st := m.state
	if st.SourcePV == "" || st.TransferVolume == nil {
		return fmt.Errorf("missing volume identity")
	}
	tmp := *st
	tmp.SeedName = ref.Name
	obj := coldSeedPVC(ref.Namespace, &tmp)
	spec := normalizeKubeMap(obj["spec"])
	spec["volumeName"] = st.SourcePV
	obj["spec"] = spec
	if restore {
		meta := normalizeKubeMap(obj["metadata"])
		meta["labels"] = map[string]string{"cnpg.io/cluster": st.SourceName, "cnpg.io/pvcRole": "PG_DATA", "cnpg.io/instanceName": st.SourcePVC, "cnpg.io/instanceRole": "primary", "role": "primary"}
		meta["annotations"] = map[string]string{"cnpg.io/nodeSerial": st.TransferVolume.Serial, "cnpg.io/pvcStatus": "ready", coldMigrationAnnotation: st.IntentHash}
		meta["ownerReferences"] = []map[string]any{{"apiVersion": "postgresql.cnpg.io/v1", "kind": "Cluster", "name": st.SourceName, "uid": st.SourceUID, "controller": true}}
		obj["metadata"] = meta
	}
	_, err := c.doRequest(ctx, http.MethodPost, "/api/v1/namespaces/"+url.PathEscape(ref.Namespace)+"/persistentvolumeclaims", "application/json", obj, nil)
	return err
}

func (m *transferDatabase) pinTransferClaim(ctx context.Context, c *kubeClient) error {
	st := m.state
	if st.Phase != "planned" {
		return nil
	}
	if err := m.inspectTransferVolume(ctx, c); err != nil {
		return err
	}
	if err := saveColdState(ctx, c, m.dst, st, &m.rv); err != nil {
		return err
	}
	ref := m.targetRef()
	_, exists, err := c.getRawObject(ctx, transferClaimPath(ref))
	if err != nil {
		return err
	}
	if !exists {
		if ref.UID != "" {
			return fmt.Errorf("recorded destination claim disappeared")
		}
		if err := m.createPinnedClaim(ctx, c, ref, false); err != nil {
			return err
		}
	}
	claim, err := coldPrimaryClaim(ctx, c, m.dst, st, "")
	if err != nil {
		return err
	}
	st.PrimaryPVCUID = objectStringField(normalizeKubeMap(claim["metadata"]), "uid")
	if !unusedTransferReservation(st, claim) {
		return fmt.Errorf("destination claim is not an unused reservation for the source disk")
	}
	if err := coldPrimaryUnused(ctx, c, m.dst, ref.Name); err != nil {
		return err
	}
	if normalizeKubeMap(claim["spec"])["volumeName"] != st.SourcePV {
		if ref.UID == "" {
			return fmt.Errorf("refusing to adopt an unrelated unpinned claim")
		}
		if err := retirementPatch(ctx, c, transferClaimPath(ref), claim, map[string]any{"op": "add", "path": "/spec/volumeName", "value": st.SourcePV}); err != nil {
			return err
		}
	}
	if err := m.checkPendingClaim(ctx, c, m.targetRef()); err != nil {
		return err
	}
	return saveColdState(ctx, c, m.dst, st, &m.rv)
}

func (m *transferDatabase) checkPendingClaim(ctx context.Context, c *kubeClient, ref corev1.ObjectReference) error {
	pvc, ok, err := c.getPersistentVolumeClaim(ctx, ref.Namespace, ref.Name)
	if err != nil {
		return err
	}
	if !ok || ref.UID == "" || pvc.Metadata.UID != string(ref.UID) || pvc.Metadata.DeletionTimestamp != "" || pvc.Spec.VolumeName != m.state.SourcePV || pvc.Status.Phase != "Pending" {
		return fmt.Errorf("claim %s/%s must be pending and pinned to the original volume", ref.Namespace, ref.Name)
	}
	return nil
}

func patchTransferPolicy(ctx context.Context, c *kubeClient, pv *corev1.PersistentVolume, policy corev1.PersistentVolumeReclaimPolicy, preview bool) error {
	if pv.UID == "" || pv.ResourceVersion == "" || pv.DeletionTimestamp != nil {
		return fmt.Errorf("unverified volume metadata")
	}
	endpoint := "/api/v1/persistentvolumes/" + url.PathEscape(pv.Name)
	if preview {
		endpoint += "?dryRun=All"
	}
	patch := map[string]any{"metadata": map[string]any{"uid": pv.UID, "resourceVersion": pv.ResourceVersion}, "spec": map[string]any{"persistentVolumeReclaimPolicy": policy}}
	_, err := c.doRequest(ctx, http.MethodPatch, endpoint, "application/merge-patch+json", patch, nil)
	return err
}

func (m *transferDatabase) readTransferPV(ctx context.Context, c *kubeClient) (*corev1.PersistentVolume, error) {
	st := m.state
	var pv corev1.PersistentVolume
	if _, err := c.doJSON(ctx, http.MethodGet, transferPVPath(st), nil, &pv); err != nil {
		return nil, err
	}
	if st.TransferVolume == nil || st.TransferVolume.UID == "" || string(pv.UID) != st.TransferVolume.UID || pv.Name != st.SourcePV ||
		pv.DeletionTimestamp != nil || pv.ResourceVersion == "" || pv.Spec.StorageClassName != st.TargetClass || len(pv.OwnerReferences) != 0 {
		return nil, fmt.Errorf("volume identity or lifecycle changed")
	}
	return &pv, nil
}

// Re-read both ends of the binding. Never infer successful retention or
// cutover just from a successful PATCH response.
func (m *transferDatabase) boundVolume(ctx context.Context, c *kubeClient, ref corev1.ObjectReference) (*corev1.PersistentVolume, error) {
	pv, err := m.readTransferPV(ctx, c)
	if err != nil {
		return nil, err
	}
	pvc, ok, err := c.getPersistentVolumeClaim(ctx, ref.Namespace, ref.Name)
	if err != nil {
		return nil, err
	}
	if !ok || !transferRefMatches(pv.Spec.ClaimRef, ref) || pv.Status.Phase != corev1.VolumeBound ||
		pvc.Metadata.DeletionTimestamp != "" || pvc.Metadata.UID != string(ref.UID) || pvc.Spec.VolumeName != pv.Name || pvc.Status.Phase != "Bound" {
		return nil, fmt.Errorf("bidirectional binding for %s/%s is unverified", ref.Namespace, ref.Name)
	}
	return pv, nil
}

func (m *transferDatabase) setReclaimPolicy(ctx context.Context, c *kubeClient, ref corev1.ObjectReference, policy corev1.PersistentVolumeReclaimPolicy) error {
	pv, err := m.boundVolume(ctx, c, ref)
	if err != nil {
		return err
	}
	if pv.Spec.PersistentVolumeReclaimPolicy == policy {
		return nil
	}
	if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain && pv.Spec.PersistentVolumeReclaimPolicy != m.state.TransferVolume.Policy {
		return fmt.Errorf("unexpected volume reclaim policy")
	}
	if err := patchTransferPolicy(ctx, c, pv, policy, false); err != nil {
		return err
	}
	pv, err = m.boundVolume(ctx, c, ref)
	if err != nil {
		return err
	}
	if pv.Spec.PersistentVolumeReclaimPolicy != policy {
		return fmt.Errorf("volume reclaim policy not observed")
	}
	return nil
}

// handoffPV is used in both directions. At every transition the PV is
// reserved for one exact PVC UID. It is never made Available to other users.
// A lost response after unbinding is recovered from the Released PV's ref.
func (m *transferDatabase) handoffPV(ctx context.Context, c *kubeClient, from, to corev1.ObjectReference, guard func() error) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	for {
		pv, err := m.readTransferPV(ctx, c)
		if err != nil {
			return err
		}
		if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
			return fmt.Errorf("original volume is not retained")
		}
		if transferRefMatches(pv.Spec.ClaimRef, to) {
			if pv.Status.Phase == corev1.VolumeBound {
				pvc, found, err := c.getPersistentVolumeClaim(ctx, to.Namespace, to.Name)
				if err != nil {
					return err
				}
				if !found || pvc.Metadata.UID != string(to.UID) || pvc.Spec.VolumeName != pv.Name || pvc.Metadata.DeletionTimestamp != "" {
					return fmt.Errorf("receiving claim changed after binding")
				}
				if pvc.Status.Phase == "Bound" {
					return nil
				}
			}
		} else {
			if !transferRefMatches(pv.Spec.ClaimRef, from) {
				return fmt.Errorf("original disk references an unrelated claim")
			}
			if err := m.checkPendingClaim(ctx, c, to); err != nil {
				return err
			}
			old, found, err := c.getPersistentVolumeClaim(ctx, from.Namespace, from.Name)
			if err != nil {
				return err
			}
			switch {
			case found && (old.Metadata.UID != string(from.UID) || old.Spec.VolumeName != pv.Name):
				// A rollback might be recreating the old name on the same disk
				// after a crash between claim deletion and re-binding.
				if from.Name != to.Name || from.Namespace != to.Namespace || old.Metadata.UID != string(to.UID) {
					return fmt.Errorf("refusing to change a replacement claim")
				}
				found = false
			case found && old.Metadata.DeletionTimestamp == "":
				if pv.Status.Phase != corev1.VolumeBound || old.Status.Phase != "Bound" || old.Metadata.ResourceVersion == "" {
					return fmt.Errorf("source claim is not bound")
				}
				if err := coldPrimaryUnused(ctx, c, from.Namespace, from.Name); err != nil {
					return err
				}
				if err := guard(); err != nil {
					return err
				}
				if err := c.deleteObjectWithUID(ctx, transferClaimPath(from), string(from.UID), old.Metadata.ResourceVersion); err != nil {
					return err
				}
			}
			if !found && pv.Status.Phase == corev1.VolumeReleased {
				if err := guard(); err != nil {
					return err
				}
				// Replace the whole reference, including the old resourceVersion.
				patch := []map[string]any{
					{"op": "test", "path": "/metadata/uid", "value": pv.UID},
					{"op": "test", "path": "/metadata/resourceVersion", "value": pv.ResourceVersion},
					{"op": "test", "path": "/spec/persistentVolumeReclaimPolicy", "value": "Retain"},
					{"op": "test", "path": "/spec/claimRef/uid", "value": from.UID},
					{"op": "replace", "path": "/spec/claimRef", "value": to},
				}
				if _, err := c.doRequest(ctx, http.MethodPatch, transferPVPath(m.state), "application/json-patch+json", patch, nil); err != nil {
					return err
				}
			}
		}
		if err := postgresRollbackPoll(ctx); err != nil {
			return fmt.Errorf("wait for retained disk to bind to %s/%s: %w", to.Namespace, to.Name, err)
		}
	}
}

// A failed transfer may have stopped before the scheduler found a volume.
// Accept only the recorded claim, without a target, data source or consumer.
// A claim from the copying phase must still be unbound and unselected. A
// prebound but pending claim can only refer to this same source PV.
func recoverTransferReservation(ctx context.Context, c *kubeClient, ns string, old, next *coldPostgresState) error {
	if old.PrimaryPVCUID == "" || old.SourcePVCUID == "" || old.SourcePVCUID != next.SourcePVCUID || old.SourcePV != next.SourcePV ||
		old.SourceSpecHash != next.SourceSpecHash || old.SystemID == "" || old.SystemID != next.SystemID || old.TargetNode != next.TargetNode ||
		old.TargetClass != next.TargetClass || old.TargetSize != next.TargetSize {
		return fmt.Errorf("storage reservation differs from the reviewed source or destination")
	}
	claim, err := coldPrimaryClaim(ctx, c, ns, old, "")
	if err != nil {
		return err
	}
	if !unusedTransferReservation(old, claim) {
		return fmt.Errorf("retained primary could contain data; refusing to overwrite it")
	}
	if err := coldPrimaryUnused(ctx, c, ns, old.TargetName+"-1"); err != nil {
		return err
	}
	next.PrimaryPVCUID = old.PrimaryPVCUID
	return nil
}

func unusedTransferReservation(st *coldPostgresState, claim map[string]any) bool {
	meta := normalizeKubeMap(claim["metadata"])
	ann := normalizeKubeMap(meta["annotations"])
	spec := normalizeKubeMap(claim["spec"])
	phase := normalizeKubeMap(claim["status"])["phase"]
	if st.PrimaryPVCUID == "" || meta["uid"] != st.PrimaryPVCUID || st.PrimaryPrepared || st.TargetUID != "" || len(mapSlice(meta["ownerReferences"])) != 0 ||
		spec["dataSource"] != nil || spec["dataSourceRef"] != nil || ann["cnpg.io/pvcStatus"] != nil {
		return false
	}
	volume := objectStringField(spec, "volumeName")
	if volume != "" && (st.TransferVolume == nil || st.Phase != "planned" || volume != st.SourcePV) {
		return false
	}
	return (st.Phase == "copying" || st.Phase == "planned") && phase == "Pending" &&
		objectStringField(ann, pvcSelectedNodeAnnotation) == "" && objectStringField(ann, "pv.kubernetes.io/bind-completed") == "" &&
		objectStringField(ann, "pv.kubernetes.io/bound-by-controller") == ""
}
