package nodefile

import (
	"errors"
	"strings"
	"testing"

	"fugue/internal/testkit"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestAdmitDedicatedVolume(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*corev1.Pod, *corev1.PersistentVolumeClaim, *corev1.PersistentVolume)
	}{
		{name: "whole enrolled volume"},
		{name: "unrelated pod incarnation", change: func(p *corev1.Pod, _ *corev1.PersistentVolumeClaim, _ *corev1.PersistentVolume) { p.UID = "replaced" }},
		{name: "other tenant", change: func(p *corev1.Pod, _ *corev1.PersistentVolumeClaim, _ *corev1.PersistentVolume) {
			p.Labels["fugue.pro/tenant-id"] = "other"
		}},
		{name: "container replaced", change: func(p *corev1.Pod, _ *corev1.PersistentVolumeClaim, _ *corev1.PersistentVolume) {
			p.Status.ContainerStatuses[0].ContainerID = "replaced"
		}},
		{name: "claim replaced", change: func(_ *corev1.Pod, c *corev1.PersistentVolumeClaim, _ *corev1.PersistentVolume) { c.UID = "replaced" }},
		{name: "shared owner", change: func(_ *corev1.Pod, c *corev1.PersistentVolumeClaim, _ *corev1.PersistentVolume) {
			delete(c.Labels, "fugue.pro/owner-app-id")
		}},
		{name: "same-node shared RWO", change: func(_ *corev1.Pod, c *corev1.PersistentVolumeClaim, _ *corev1.PersistentVolume) {
			c.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
		}},
		{name: "volume ref replaced", change: func(_ *corev1.Pod, _ *corev1.PersistentVolumeClaim, v *corev1.PersistentVolume) {
			v.Spec.ClaimRef.UID = "replaced"
		}},
		{name: "volume replaced", change: func(_ *corev1.Pod, _ *corev1.PersistentVolumeClaim, v *corev1.PersistentVolume) { v.UID = "replaced" }},
		{name: "different CSI handle", change: func(_ *corev1.Pod, _ *corev1.PersistentVolumeClaim, v *corev1.PersistentVolume) {
			v.Spec.CSI.VolumeHandle = "different/handle"
		}},
		{name: "different bound name", change: func(_ *corev1.Pod, c *corev1.PersistentVolumeClaim, v *corev1.PersistentVolume) {
			c.Spec.VolumeName, v.Name = "other-volume", "other-volume"
		}},
		{name: "driver changed", change: func(_ *corev1.Pod, _ *corev1.PersistentVolumeClaim, v *corev1.PersistentVolume) {
			v.Spec.CSI.Driver = "other.example"
		}},
		{name: "block device", change: func(_ *corev1.Pod, _ *corev1.PersistentVolumeClaim, v *corev1.PersistentVolume) {
			mode := corev1.PersistentVolumeBlock
			v.Spec.VolumeMode = &mode
		}},
		{name: "subpath", change: func(p *corev1.Pod, _ *corev1.PersistentVolumeClaim, _ *corev1.PersistentVolume) {
			p.Spec.Containers[0].VolumeMounts[0].SubPath = "app"
		}},
		{name: "mounted by sidecar", change: func(p *corev1.Pod, _ *corev1.PersistentVolumeClaim, _ *corev1.PersistentVolume) {
			p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: "sidecar", VolumeMounts: p.Spec.Containers[0].VolumeMounts})
		}},
		{name: "same claim mounted twice", change: func(p *corev1.Pod, _ *corev1.PersistentVolumeClaim, _ *corev1.PersistentVolume) {
			v := p.Spec.Volumes[0]
			v.Name = "alias"
			p.Spec.Volumes = append(p.Spec.Volumes, v)
		}},
		{name: "nested mount", change: func(p *corev1.Pod, _ *corev1.PersistentVolumeClaim, _ *corev1.PersistentVolume) {
			p.Spec.Containers[0].VolumeMounts = append(p.Spec.Containers[0].VolumeMounts, corev1.VolumeMount{Name: "other", MountPath: "/data/nested"})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, p, c, v := nodeFileVolumeFixture()
			if tc.change != nil {
				tc.change(p, c, v)
			}
			admission, err := AdmitDedicatedVolume(e, p, c, v)
			if tc.change == nil {
				testkit.Requiref(t, !(err != nil || admission != (VolumeAdmission{Target: e.Target, PodName: e.PodName,
					MountID: e.MountID, ContainerPath: e.ContainerPath, VolumeID: string(e.VolumeUID),
					VolumeName: e.VolumeName, CSIDriver: e.CSIDriver, VolumeHandle: e.VolumeHandle})), "wrong admission: %+v, %v", admission, err)
			} else if !errors.Is(err, ErrUnauthorized) || admission != (VolumeAdmission{}) {
				t.Fatalf("unproven volume was admitted: %+v, %v", admission, err)
			}
		})
	}
}

func nodeFileVolumeFixture() (VolumeEnrollment, *corev1.Pod, *corev1.PersistentVolumeClaim, *corev1.PersistentVolume) {
	target := Target{TenantID: "tenant", AppID: "app", Node: "node", Namespace: "ns",
		PodUID: "pod-uid", ContainerID: "containerd://" + strings.Repeat("a", 64), ContainerName: "workload"}
	e := VolumeEnrollment{Target: target, PodName: "pod", MountID: "data", ContainerPath: "/data",
		ClaimUID: "claim-uid", VolumeUID: "volume-uid", VolumeName: "volume", CSIDriver: "volume.example", VolumeHandle: "fixture/handle"}
	labels := func() map[string]string {
		return map[string]string{"app.kubernetes.io/managed-by": "fugue", "fugue.pro/tenant-id": target.TenantID,
			"fugue.pro/app-id": target.AppID, "fugue.pro/owner-app-id": target.AppID}
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: e.PodName, Namespace: target.Namespace, UID: "pod-uid", Labels: labels()},
		Spec: corev1.PodSpec{NodeName: target.Node,
			Volumes:    []corev1.Volume{{Name: "files", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "claim"}}}},
			Containers: []corev1.Container{{Name: target.ContainerName, VolumeMounts: []corev1.VolumeMount{{Name: "files", MountPath: e.ContainerPath}}}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{
			{Name: target.ContainerName, ContainerID: target.ContainerID, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
		}},
	}
	claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "claim", Namespace: target.Namespace, UID: e.ClaimUID, Labels: labels()},
		Spec:   corev1.PersistentVolumeClaimSpec{VolumeName: "volume", AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOncePod}},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	volume := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "volume", UID: e.VolumeUID},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: e.CSIDriver, VolumeHandle: e.VolumeHandle}},
			ClaimRef:               &corev1.ObjectReference{Name: claim.Name, Namespace: claim.Namespace, UID: claim.UID},
			AccessModes:            []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOncePod},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound},
	}
	return e, pod, claim, volume
}
