package nodefile

import (
	"context"
	"path"
	"regexp"
	"strings"
	"time"

	"google.golang.org/grpc"
	cri "k8s.io/cri-api/pkg/apis/runtime/v1"
)

const criStatusTimeout = 2 * time.Second

var criContainerID = regexp.MustCompile(`^[0-9a-f]{64}$`)

type CRIContainerStatus interface {
	ContainerStatus(context.Context, *cri.ContainerStatusRequest, ...grpc.CallOption) (*cri.ContainerStatusResponse, error)
}

// VolumeAdmission is resolved by the storage authority, not the caller or
// the CRI. It describes one exclusive, whole-volume mount. Runtime metadata
// can confirm the mount but cannot prove that a backing volume is exclusive.
type VolumeAdmission struct {
	Target        Target
	MountID       string
	ContainerPath string
	PodName       string
	VolumeID      string
	VolumeName    string
	CSIDriver     string
	VolumeHandle  string
	ReadOnly      bool
}

// CRIMountWitness carries runtime evidence, not a path the node may open
// directly. The volume backend must independently prove and pin the source
// inode for VolumeID, including a check that it still belongs to this target.
type CRIMountWitness struct {
	VolumeAdmission
	RuntimeSource string
}

// ObserveCRIMount confirms exactly one admitted mount in the admitted
// container. It never executes a command or hands out a directory descriptor.
func ObserveCRIMount(ctx context.Context, runtime CRIContainerStatus, admission VolumeAdmission) (CRIMountWitness, error) {
	reject := func() (CRIMountWitness, error) { return CRIMountWitness{}, ErrUnauthorized }
	if runtime == nil || ctx.Err() != nil || !validTarget(admission.Target) ||
		!validGrantIdentifier(admission.MountID) || !validGrantIdentifier(admission.PodName) ||
		!validGrantIdentifier(admission.VolumeID) || !validGrantIdentifier(admission.VolumeName) ||
		!validGrantIdentifier(admission.CSIDriver) || !validCSIVolumeHandle(admission.VolumeHandle) || !cleanVolumePath(admission.ContainerPath) {
		return reject()
	}
	id, ok := strings.CutPrefix(admission.Target.ContainerID, "containerd://")
	if !ok || !criContainerID.MatchString(id) {
		return reject()
	}
	ctx, cancel := context.WithTimeout(ctx, criStatusTimeout)
	defer cancel()
	response, err := runtime.ContainerStatus(ctx, &cri.ContainerStatusRequest{ContainerId: id})
	if err != nil || ctx.Err() != nil {
		return reject()
	}
	status := response.GetStatus()
	target := admission.Target
	labels := status.GetLabels()
	if status.GetId() != id || status.GetState() != cri.ContainerState_CONTAINER_RUNNING ||
		status.GetMetadata().GetName() != target.ContainerName ||
		labels["io.kubernetes.pod.uid"] != target.PodUID ||
		labels["io.kubernetes.pod.namespace"] != target.Namespace ||
		labels["io.kubernetes.pod.name"] != admission.PodName {
		return reject()
	}
	var match *cri.Mount
	for _, mount := range status.GetMounts() {
		destination := mount.GetContainerPath()
		if destination == "" || !path.IsAbs(destination) || path.Clean(destination) != destination {
			return reject()
		}
		if destination == admission.ContainerPath {
			if match != nil {
				return reject()
			}
			match = mount
		} else if destination != "" && strings.HasPrefix(destination, admission.ContainerPath+"/") {
			// The host-side copy of a directory cannot represent a workload's
			// nested mount. Do not silently expose the obscured contents.
			return reject()
		}
	}
	if match == nil || !cleanVolumePath(match.GetHostPath()) || match.GetReadonly() != admission.ReadOnly ||
		match.GetPropagation() != cri.MountPropagation_PROPAGATION_PRIVATE || match.GetImage() != nil ||
		match.GetImageSubPath() != "" || len(match.GetUidMappings()) != 0 || len(match.GetGidMappings()) != 0 ||
		ctx.Err() != nil {
		return reject()
	}
	return CRIMountWitness{VolumeAdmission: admission, RuntimeSource: match.GetHostPath()}, nil
}

func cleanVolumePath(p string) bool {
	return len(p) <= MaxPathBytes && p != "/" && path.IsAbs(p) && path.Clean(p) == p &&
		!strings.ContainsAny(p, "\\\x00")
}
