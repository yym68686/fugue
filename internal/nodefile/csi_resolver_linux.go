//go:build linux

package nodefile

import (
	"context"
	"os"
	"time"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/types"
)

// CSILiveVolume is an operation-scoped observation. The source must take
// enrollment from the control-owned registry and the remaining objects from
// fresh, consistent API reads. Stale or unavailable authorization and volume
// evidence are not a valid observation.
type CSILiveVolume struct {
	Enrollment VolumeEnrollment
	Pod        *corev1.Pod
	Claim      *corev1.PersistentVolumeClaim
	Volume     *corev1.PersistentVolume
	Driver     *storagev1.CSIDriver
	Attachment *storagev1.VolumeAttachment
}

type CSILiveVolumeSource interface {
	ObserveNodeFileVolume(context.Context, Target, string) (CSILiveVolume, error)
}

// CSIReadMountResolver only opens read roots. The CSI published filesystem
// does not establish where mutations can stage files outside workload reach.
// In particular it is not a MutationMountResolver.
type CSIReadMountResolver struct {
	Node        string
	KubeletRoot string
	Source      CSILiveVolumeSource
	Runtime     CRIContainerStatus
}

const csiVolumeObservationBudget = 5 * time.Second

type csiReadEvidence struct {
	mount      CRIMountWitness
	attachment CSIAttachmentEvidence
	claimUID   types.UID
	driverUID  types.UID
}

func (r CSIReadMountResolver) observe(ctx context.Context, target Target, mountID string) (csiReadEvidence, error) {
	deny := func() (csiReadEvidence, error) { return csiReadEvidence{}, ErrUnauthorized }
	live, err := r.Source.ObserveNodeFileVolume(ctx, target, mountID)
	if err != nil || ctx.Err() != nil || live.Enrollment.Target != target || live.Enrollment.MountID != mountID ||
		live.Driver == nil || live.Driver.UID == "" {
		return deny()
	}
	admission, err := AdmitDedicatedVolume(live.Enrollment, live.Pod, live.Claim, live.Volume)
	if err != nil {
		return deny()
	}
	attachment, err := ObserveCSIAttachment(admission, live.Driver, live.Attachment)
	if err != nil {
		return deny()
	}
	witness, err := ObserveCRIMount(ctx, r.Runtime, admission)
	if err != nil || ctx.Err() != nil {
		return deny()
	}
	return csiReadEvidence{mount: witness, attachment: attachment, claimUID: live.Claim.UID, driverUID: live.Driver.UID}, nil
}

func (r CSIReadMountResolver) OpenReadMount(ctx context.Context, target Target, mountID string) (*os.File, error) {
	if ctx.Err() != nil || !validTarget(target) || r.Node != target.Node || !validGrantIdentifier(mountID) ||
		!cleanVolumePath(r.KubeletRoot) || r.Source == nil || r.Runtime == nil {
		return nil, ErrUnauthorized
	}
	ctx, cancel := context.WithTimeout(ctx, csiVolumeObservationBudget)
	defer cancel()
	first, err := r.observe(ctx, target, mountID)
	if err != nil {
		return nil, err
	}
	root, err := pinCSIStagedAndPublishedRoot(ctx, r.KubeletRoot, first.mount)
	if err != nil {
		return nil, err
	}
	final, err := r.observe(ctx, target, mountID)
	if err != nil || final != first {
		root.Close()
		return nil, ErrUnauthorized
	}
	// An open descriptor survives unmount. Re-observe the named mount after
	// the second evidence read; do not use it as a replacement for root.
	current, err := pinCSIStagedAndPublishedRoot(ctx, r.KubeletRoot, final.mount)
	if err != nil {
		root.Close()
		return nil, err
	}
	defer current.Close()
	before, beforeErr := observeMountedDirectory(int(root.Fd()))
	after, afterErr := observeMountedDirectory(int(current.Fd()))
	if beforeErr != nil || afterErr != nil || before != after || ctx.Err() != nil {
		root.Close()
		return nil, ErrUnauthorized
	}
	return root, nil
}
