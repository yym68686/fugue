package nodefile

import (
	"crypto/sha256"
	"fmt"

	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/types"
)

// CSIAttachmentEvidence identifies a live Kubernetes VolumeAttachment. This
// proves the API's attachment view only, not the backing device, local mount,
// or exclusive writer. It grants no access to a path.
type CSIAttachmentEvidence struct {
	AttachmentUID types.UID
	VolumeID      string
	Node          string
}

// ObserveCSIAttachment verifies a fresh, exact Kubernetes observation of the
// admitted volume. The caller must deny on missing or unavailable evidence.
func ObserveCSIAttachment(admission VolumeAdmission, driver *storagev1.CSIDriver, attachment *storagev1.VolumeAttachment) (CSIAttachmentEvidence, error) {
	if !validTarget(admission.Target) || !validGrantIdentifier(admission.VolumeID) ||
		!validGrantIdentifier(admission.VolumeName) || !validGrantIdentifier(admission.CSIDriver) ||
		!validCSIVolumeHandle(admission.VolumeHandle) || driver == nil || attachment == nil ||
		driver.Name != admission.CSIDriver || driver.DeletionTimestamp != nil ||
		(driver.Spec.AttachRequired != nil && !*driver.Spec.AttachRequired) ||
		attachment.Name != csiAttachmentName(admission) || attachment.UID == "" || attachment.DeletionTimestamp != nil ||
		attachment.Spec.Attacher != admission.CSIDriver || attachment.Spec.NodeName != admission.Target.Node ||
		attachment.Spec.Source.PersistentVolumeName == nil || *attachment.Spec.Source.PersistentVolumeName != admission.VolumeName ||
		attachment.Spec.Source.InlineVolumeSpec != nil ||
		!attachment.Status.Attached || attachment.Status.AttachError != nil || attachment.Status.DetachError != nil {
		return CSIAttachmentEvidence{}, ErrUnauthorized
	}
	return CSIAttachmentEvidence{
		AttachmentUID: attachment.UID,
		VolumeID:      admission.VolumeID,
		Node:          admission.Target.Node,
	}, nil
}

func csiAttachmentName(admission VolumeAdmission) string {
	// Match kubelet's CSI attachment identity for these exact fields.
	return fmt.Sprintf("csi-%x", sha256.Sum256([]byte(admission.VolumeHandle+admission.CSIDriver+admission.Target.Node)))
}
