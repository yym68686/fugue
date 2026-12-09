package nodefile

import (
	"errors"
	"testing"

	"fugue/internal/testkit"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestObserveCSIAttachment(t *testing.T) {
	e, pod, claim, volume := nodeFileVolumeFixture()
	admitted, err := AdmitDedicatedVolume(e, pod, claim, volume)
	testkit.NoErr(t, err)
	driver := &storagev1.CSIDriver{ObjectMeta: metav1.ObjectMeta{Name: admitted.CSIDriver}}
	attachment := &storagev1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{
			Name: "csi-a080aa42c63bb1c8bd5fcef054b905d42bbe169d50df51ceb92f0b2b3f1ca936",
			UID:  "attachment-incarnation",
		},
		Spec: storagev1.VolumeAttachmentSpec{
			Attacher: admitted.CSIDriver, NodeName: admitted.Target.Node,
			Source: storagev1.VolumeAttachmentSource{PersistentVolumeName: &volume.Name},
		},
		Status: storagev1.VolumeAttachmentStatus{Attached: true},
	}
	want := CSIAttachmentEvidence{AttachmentUID: attachment.UID, VolumeID: admitted.VolumeID, Node: admitted.Target.Node}
	if got, err := ObserveCSIAttachment(admitted, driver, attachment); err != nil || got != want {
		t.Fatalf("unexpected attachment evidence: %+v, %v", got, err)
	}

	now := metav1.Now()
	for _, scenario := range []struct {
		name   string
		change func(*storagev1.CSIDriver, *storagev1.VolumeAttachment)
	}{
		{"attachment not required", func(d *storagev1.CSIDriver, _ *storagev1.VolumeAttachment) { no := false; d.Spec.AttachRequired = &no }},
		{"driver replaced", func(d *storagev1.CSIDriver, _ *storagev1.VolumeAttachment) { d.Name = "other.example" }},
		{"driver deleted", func(d *storagev1.CSIDriver, _ *storagev1.VolumeAttachment) { d.DeletionTimestamp = &now }},
		{"attachment deleted", func(_ *storagev1.CSIDriver, a *storagev1.VolumeAttachment) { a.DeletionTimestamp = &now }},
		{"attachment name", func(_ *storagev1.CSIDriver, a *storagev1.VolumeAttachment) { a.Name = "unknown" }},
		{"missing incarnation", func(_ *storagev1.CSIDriver, a *storagev1.VolumeAttachment) { a.UID = "" }},
		{"different attacher", func(_ *storagev1.CSIDriver, a *storagev1.VolumeAttachment) { a.Spec.Attacher = "other.example" }},
		{"different node", func(_ *storagev1.CSIDriver, a *storagev1.VolumeAttachment) { a.Spec.NodeName = "other" }},
		{"different volume", func(_ *storagev1.CSIDriver, a *storagev1.VolumeAttachment) {
			*a.Spec.Source.PersistentVolumeName = "other"
		}},
		{"missing volume", func(_ *storagev1.CSIDriver, a *storagev1.VolumeAttachment) { a.Spec.Source.PersistentVolumeName = nil }},
		{"inline volume", func(_ *storagev1.CSIDriver, a *storagev1.VolumeAttachment) {
			a.Spec.Source.InlineVolumeSpec = &corev1.PersistentVolumeSpec{}
		}},
		{"not attached", func(_ *storagev1.CSIDriver, a *storagev1.VolumeAttachment) { a.Status.Attached = false }},
		{"attach in doubt", func(_ *storagev1.CSIDriver, a *storagev1.VolumeAttachment) {
			a.Status.AttachError = &storagev1.VolumeError{}
		}},
		{"detach in doubt", func(_ *storagev1.CSIDriver, a *storagev1.VolumeAttachment) {
			a.Status.DetachError = &storagev1.VolumeError{}
		}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			d, a := driver.DeepCopy(), attachment.DeepCopy()
			scenario.change(d, a)
			if got, err := ObserveCSIAttachment(admitted, d, a); !errors.Is(err, ErrUnauthorized) || got != (CSIAttachmentEvidence{}) {
				t.Fatalf("unproven attachment accepted: %+v, %v", got, err)
			}
		})
	}
}
