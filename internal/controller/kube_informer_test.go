package controller

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func TestControllerUsesDefaultInClusterKubeClient(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.43.0.1")
	t.Setenv("KUBERNETES_SERVICE_PORT", "443")

	defaultSvc := &Service{newKubeClient: newKubeClient}
	if !defaultSvc.usesDefaultInClusterKubeClient() {
		t.Fatal("expected default newKubeClient to qualify for shared controller informer")
	}
	nilSvc := &Service{}
	if !nilSvc.usesDefaultInClusterKubeClient() {
		t.Fatal("expected nil newKubeClient to qualify for shared controller informer")
	}
	customSvc := &Service{newKubeClient: func(string) (*kubeClient, error) { return nil, nil }}
	if customSvc.usesDefaultInClusterKubeClient() {
		t.Fatal("expected test-injected newKubeClient to bypass shared controller informer")
	}
}

func TestConvertCorePodAndNodeToControllerTypes(t *testing.T) {
	started := metav1.NewTime(time.Date(2026, 12, 1, 2, 3, 4, 0, time.UTC))
	ctrlTrue := true
	restartAlways := corev1.ContainerRestartPolicyAlways
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "web-0",
			Namespace:       "fg-tenant-a",
			UID:             types.UID("pod-uid-1"),
			ResourceVersion: "100",
			Labels:          map[string]string{"app": "web"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "ReplicaSet",
				Name:       "web-rs",
				UID:        types.UID("rs-uid-1"),
				Controller: &ctrlTrue,
			}},
		},
		Spec: corev1.PodSpec{
			NodeName: "worker-1",
			Volumes: []corev1.Volume{{
				Name: "data",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "web-data"},
				},
			}},
			InitContainers: []corev1.Container{{
				Name:          "sidecar",
				Image:         "registry.invalid/sidecar:v1",
				RestartPolicy: &restartAlways,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("16Mi")},
				},
			}},
			Containers: []corev1.Container{{
				Name:  "web",
				Image: "registry.invalid/web:v1",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("50m"),
						corev1.ResourceMemory: resource.MustParse("128Mi"),
					},
					Limits: corev1.ResourceList{
						corev1.ResourceMemory: resource.MustParse("256Mi"),
					},
				},
			}},
		},
		Status: corev1.PodStatus{
			Phase:     corev1.PodRunning,
			StartTime: &started,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  "web",
				Ready: true,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: started}},
			}},
		},
	}

	gotPod := convertCorePodToControllerPod(pod)
	if gotPod.Metadata.Name != "web-0" || gotPod.Spec.NodeName != "worker-1" || gotPod.ObservedUID != "pod-uid-1" {
		t.Fatalf("unexpected controller pod conversion: %+v", gotPod)
	}
	if len(gotPod.Spec.Volumes) != 1 || gotPod.Spec.Volumes[0].PersistentVolumeClaim == nil || gotPod.Spec.Volumes[0].PersistentVolumeClaim.ClaimName != "web-data" {
		t.Fatalf("unexpected pod volumes: %+v", gotPod.Spec.Volumes)
	}
	if gotPod.Spec.Containers[0].Resources.Requests["memory"] != "128Mi" || gotPod.Spec.InitContainers[0].RestartPolicy == nil || *gotPod.Spec.InitContainers[0].RestartPolicy != "Always" {
		t.Fatalf("unexpected pod container specs: %+v", gotPod.Spec)
	}
	if gotPod.ObservedResizeState == nil || gotPod.ObservedResizeState.Metadata.Namespace != "fg-tenant-a" || len(gotPod.ObservedResizeState.Status.ContainerStatuses) != 1 {
		t.Fatalf("unexpected pod resize state: %+v", gotPod.ObservedResizeState)
	}

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "worker-1",
			UID:    types.UID("node-uid-1"),
			Labels: map[string]string{"fugue.io/shared-pool": "internal"},
		},
		Spec: corev1.NodeSpec{
			PodCIDR: "10.42.1.0/24",
			Taints:  []corev1.Taint{{Key: "dedicated", Value: "gpu", Effect: corev1.TaintEffectNoSchedule}},
		},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			Allocatable: corev1.ResourceList{
				corev1.ResourceMemory: resource.MustParse("8Gi"),
			},
		},
	}
	gotNode := convertCoreNodeToControllerNode(node)
	if gotNode.Metadata.Name != "worker-1" || gotNode.Spec.PodCIDR != "10.42.1.0/24" || gotNode.Status.Allocatable["memory"] != "8Gi" || !kubeNodeReady(gotNode) {
		t.Fatalf("unexpected controller node conversion: %+v", gotNode)
	}
}
