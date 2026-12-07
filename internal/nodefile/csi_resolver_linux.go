//go:build linux

package nodefile

import (
	"context"
	"os"

	"k8s.io/apimachinery/pkg/types"
)

// CSIReadMountResolver only opens read roots. The CSI published filesystem
// does not establish where mutations can stage files outside workload reach.
// In particular it is not a MutationMountResolver.
type CSIReadMountResolver struct {
	Node        string
	KubeletRoot string
	Source      CSILiveVolumeSource
	Runtime     CRIContainerStatus
}

type csiReadEvidence struct {
	mount      CRIMountWitness
	attachment CSIAttachmentEvidence
	claimUID   types.UID
	driverUID  types.UID
}

// VerifyTarget validates the exact current container and attachment, without
// opening a host path. OpenReadMount independently rechecks this evidence
// around pinning; a successful admission never grants access to an old mount.
func (r CSIReadMountResolver) VerifyTarget(ctx context.Context, target Target, mountID string) (Target, error) {
	if ctx.Err() != nil || !validTarget(target) || r.Node != target.Node ||
		!validGrantIdentifier(mountID) || r.Source == nil || r.Runtime == nil {
		return Target{}, ErrUnauthorized
	}
	ctx, cancel := context.WithTimeout(ctx, csiVolumeObservationBudget)
	defer cancel()
	if _, err := r.observe(ctx, Binding{Target: target, MountID: mountID}); err != nil {
		return Target{}, err
	}
	return target, nil
}

func (r CSIReadMountResolver) observe(ctx context.Context, binding Binding) (csiReadEvidence, error) {
	target, mountID := binding.Target, binding.MountID
	deny := func() (csiReadEvidence, error) { return csiReadEvidence{}, ErrUnauthorized }
	live, err := r.Source.ObserveNodeFileVolume(ctx, target, mountID)
	if err != nil || ctx.Err() != nil || live.Enrollment.Target != target || live.Enrollment.MountID != mountID ||
		live.Driver == nil || live.Driver.UID == "" ||
		binding.MountPath != "" && (live.Enrollment.ContainerPath != binding.MountPath || live.Enrollment.PodName != binding.PodName) {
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

func (r CSIReadMountResolver) OpenReadMount(ctx context.Context, binding Binding) (*os.File, error) {
	target, mountID := binding.Target, binding.MountID
	if ctx.Err() != nil || !validTarget(target) || r.Node != target.Node || !validGrantIdentifier(mountID) ||
		binding.PodName == "" || !cleanVolumePath(binding.MountPath) || !cleanVolumePath(r.KubeletRoot) || r.Source == nil || r.Runtime == nil {
		return nil, ErrUnauthorized
	}
	ctx, cancel := context.WithTimeout(ctx, csiVolumeObservationBudget)
	defer cancel()
	first, err := r.observe(ctx, binding)
	if err != nil {
		return nil, err
	}
	root, err := pinCSIStagedAndPublishedRoot(ctx, r.KubeletRoot, first.mount)
	if err != nil {
		return nil, err
	}
	final, err := r.observe(ctx, binding)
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
