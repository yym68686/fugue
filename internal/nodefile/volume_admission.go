package nodefile

import (
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

// VolumeEnrollment is control-owned policy for one application volume. Its
// UIDs and driver must come from durable enrollment, not from user arguments
// or from automatically accepting the currently bound volume.
type VolumeEnrollment struct {
	Target        Target
	PodName       string
	MountID       string
	ContainerPath string
	ClaimUID      types.UID
	VolumeUID     types.UID
	VolumeName    string
	CSIDriver     string
	VolumeHandle  string
}

// AdmitDedicatedVolume checks the caller's fresh Kubernetes observations.
// ReadWriteOnce alone is insufficient: it can be shared by unrelated pods on
// the same node. The whole-volume pilot requires ReadWriteOncePod. This check
// does not establish physical isolation or authorize opening any host path.
func AdmitDedicatedVolume(e VolumeEnrollment, pod *corev1.Pod, claim *corev1.PersistentVolumeClaim, pv *corev1.PersistentVolume) (VolumeAdmission, error) {
	deny := func() (VolumeAdmission, error) { return VolumeAdmission{}, ErrUnauthorized }
	t := e.Target
	if !validTarget(t) || !validGrantIdentifier(e.MountID) || !cleanVolumePath(e.ContainerPath) ||
		e.ClaimUID == "" || e.VolumeUID == "" || !validGrantIdentifier(e.VolumeName) ||
		!validGrantIdentifier(e.CSIDriver) || !validCSIVolumeHandle(e.VolumeHandle) || pod == nil || claim == nil || pv == nil {
		return deny()
	}
	if pod.Namespace != t.Namespace || pod.Name == "" || pod.Name != e.PodName || string(pod.UID) != t.PodUID ||
		pod.DeletionTimestamp != nil || pod.Spec.NodeName != t.Node || pod.Status.Phase != corev1.PodRunning ||
		!nodeFileAppLabels(pod.Labels, t) || pod.Spec.HostNetwork || pod.Spec.HostPID || pod.Spec.HostIPC ||
		pod.Spec.ShareProcessNamespace != nil && *pod.Spec.ShareProcessNamespace {
		return deny()
	}
	if claim.Namespace != t.Namespace || claim.Name == "" || claim.UID != e.ClaimUID || !nodeFileAppLabels(claim.Labels, t) ||
		claim.Labels["fugue.pro/owner-app-id"] != t.AppID || claim.DeletionTimestamp != nil || claim.Status.Phase != corev1.ClaimBound ||
		pv.Name != e.VolumeName || claim.Spec.VolumeName != pv.Name || pv.UID != e.VolumeUID || pv.Status.Phase != corev1.VolumeBound ||
		pv.DeletionTimestamp != nil || pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Namespace != claim.Namespace ||
		pv.Spec.ClaimRef.Name != claim.Name || pv.Spec.ClaimRef.UID != claim.UID ||
		pv.Spec.CSI == nil || pv.Spec.CSI.Driver != e.CSIDriver || pv.Spec.CSI.VolumeHandle != e.VolumeHandle ||
		!wholeFilesystemClaim(claim.Spec.AccessModes, claim.Spec.VolumeMode) || !wholeFilesystemClaim(pv.Spec.AccessModes, pv.Spec.VolumeMode) {
		return deny()
	}

	volumeName := ""
	for _, volume := range pod.Spec.Volumes {
		if p := volume.PersistentVolumeClaim; p != nil && p.ClaimName == claim.Name {
			if volumeName != "" || volume.Name == "" || p.ReadOnly {
				return deny()
			}
			volumeName = volume.Name
		}
	}
	if volumeName == "" {
		return deny()
	}
	for _, c := range pod.Spec.InitContainers {
		if c.RestartPolicy != nil && usesNodeFileVolume(c.VolumeMounts, c.VolumeDevices, volumeName) {
			return deny()
		}
	}
	for _, c := range pod.Spec.EphemeralContainers {
		if usesNodeFileVolume(c.VolumeMounts, c.VolumeDevices, volumeName) {
			return deny()
		}
	}
	var mount *corev1.VolumeMount
	for _, c := range pod.Spec.Containers {
		if c.Name != t.ContainerName {
			if usesNodeFileVolume(c.VolumeMounts, c.VolumeDevices, volumeName) {
				return deny()
			}
			continue
		}
		if c.SecurityContext != nil && c.SecurityContext.Privileged != nil && *c.SecurityContext.Privileged {
			return deny()
		}
		for i := range c.VolumeMounts {
			m := &c.VolumeMounts[i]
			if m.Name != volumeName {
				if m.MountPath == e.ContainerPath || strings.HasPrefix(m.MountPath, e.ContainerPath+"/") {
					return deny()
				}
				continue
			}
			if mount != nil || m.MountPath != e.ContainerPath || m.SubPath != "" || m.SubPathExpr != "" ||
				m.MountPropagation != nil && *m.MountPropagation != corev1.MountPropagationNone {
				return deny()
			}
			mount = m
		}
		if usesNodeFileVolume(nil, c.VolumeDevices, volumeName) {
			return deny()
		}
	}
	if mount == nil {
		return deny()
	}
	live := 0
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == t.ContainerName {
			if status.ContainerID != t.ContainerID || status.State.Running == nil {
				return deny()
			}
			live++
		}
	}
	if live != 1 || pv.Spec.CSI.ReadOnly && !mount.ReadOnly {
		return deny()
	}
	return VolumeAdmission{Target: t, PodName: pod.Name, MountID: e.MountID, ContainerPath: e.ContainerPath,
		VolumeID: string(pv.UID), VolumeName: e.VolumeName, CSIDriver: e.CSIDriver, VolumeHandle: e.VolumeHandle, ReadOnly: mount.ReadOnly}, nil
}

// Handles are opaque driver identities, not path components. They can
// contain slashes and must never be interpolated into a filesystem path.
func validCSIVolumeHandle(handle string) bool {
	return handle != "" && len(handle) <= 128 && !strings.ContainsRune(handle, '\x00')
}

func nodeFileAppLabels(labels map[string]string, t Target) bool {
	return labels["app.kubernetes.io/managed-by"] == "fugue" &&
		labels["fugue.pro/app-id"] == t.AppID && labels["fugue.pro/tenant-id"] == t.TenantID
}

func wholeFilesystemClaim(access []corev1.PersistentVolumeAccessMode, mode *corev1.PersistentVolumeMode) bool {
	return len(access) == 1 && access[0] == corev1.ReadWriteOncePod &&
		(mode == nil || *mode == corev1.PersistentVolumeFilesystem)
}

func usesNodeFileVolume(mounts []corev1.VolumeMount, devices []corev1.VolumeDevice, name string) bool {
	for _, m := range mounts {
		if m.Name == name {
			return true
		}
	}
	for _, d := range devices {
		if d.Name == name {
			return true
		}
	}
	return false
}
