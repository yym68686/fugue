package nodefile

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	storageclient "k8s.io/client-go/kubernetes/typed/storage/v1"

	"golang.org/x/sync/errgroup"
)

const csiVolumeObservationBudget = 5 * time.Second

// CSILiveVolume is one operation-scoped read of the control-owned
// enrollment and current API objects. It is not an authorization token.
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

// CSIEnrollmentLookup must consult the current control-owned registry. The
// claim name must come from enrollment, not an arbitrary request or a Pod
// volume reference. A missing, withdrawn, or stale entry must not resolve.
type CSIEnrollmentLookup interface {
	CurrentNodeFileVolume(context.Context, Target, string) (enrollment VolumeEnrollment, claimName string, err error)
}

// KubernetesCSIVolumeSource uses only exact-name GETs. The callers need no
// list/watch, pods/exec, runtime proxy, or Secret access.
type KubernetesCSIVolumeSource struct {
	Core       coreclient.CoreV1Interface
	Storage    storageclient.StorageV1Interface
	Enrollment CSIEnrollmentLookup
}

func (s KubernetesCSIVolumeSource) ObserveNodeFileVolume(ctx context.Context, target Target, mountID string) (CSILiveVolume, error) {
	denied := func() (CSILiveVolume, error) { return CSILiveVolume{}, ErrUnauthorized }
	if ctx.Err() != nil || s.Core == nil || s.Storage == nil || s.Enrollment == nil ||
		!validTarget(target) || !validGrantIdentifier(mountID) {
		return denied()
	}
	ctx, cancel := context.WithTimeout(ctx, csiVolumeObservationBudget)
	defer cancel()
	e, claim, err := s.Enrollment.CurrentNodeFileVolume(ctx, target, mountID)
	if err != nil || ctx.Err() != nil || e.Target != target || e.MountID != mountID ||
		e.ClaimUID == "" || e.VolumeUID == "" || !validGrantIdentifier(e.PodName) ||
		!validGrantIdentifier(claim) || !validGrantIdentifier(e.VolumeName) ||
		!validGrantIdentifier(e.CSIDriver) || !validCSIVolumeHandle(e.VolumeHandle) {
		return denied()
	}
	o := CSILiveVolume{Enrollment: e}
	// Empty ResourceVersion requests a current read, not a potentially stale
	// local informer object. The caller repeats the observation around pinning
	// because separate Kubernetes resource reads are not a transaction.
	opts := metav1.GetOptions{}
	attachment := csiAttachmentName(VolumeAdmission{Target: target, CSIDriver: e.CSIDriver, VolumeHandle: e.VolumeHandle})
	work, child := errgroup.WithContext(ctx)
	work.Go(func() (err error) {
		o.Pod, err = s.Core.Pods(target.Namespace).Get(child, e.PodName, opts)
		return err
	})
	work.Go(func() (err error) {
		o.Claim, err = s.Core.PersistentVolumeClaims(target.Namespace).Get(child, claim, opts)
		return err
	})
	work.Go(func() (err error) {
		o.Volume, err = s.Core.PersistentVolumes().Get(child, e.VolumeName, opts)
		return err
	})
	work.Go(func() (err error) {
		o.Driver, err = s.Storage.CSIDrivers().Get(child, e.CSIDriver, opts)
		return err
	})
	work.Go(func() (err error) {
		o.Attachment, err = s.Storage.VolumeAttachments().Get(child, attachment, opts)
		return err
	})
	if err := work.Wait(); err != nil || ctx.Err() != nil {
		return denied()
	}
	return o, nil
}
