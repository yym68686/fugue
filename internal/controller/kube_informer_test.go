package controller

import (
	"testing"
	"time"

	"fugue/internal/testkit"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
)

func TestControllerUsesDefaultInClusterKubeClient(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.43.0.1")
	t.Setenv("KUBERNETES_SERVICE_PORT", "443")

	defaultSvc := &Service{newKubeClient: newKubeClient}
	testkit.Require(t, defaultSvc.usesDefaultInClusterKubeClient(), "expected default newKubeClient to qualify for shared controller informer")
	nilSvc := &Service{}
	testkit.Require(t, nilSvc.usesDefaultInClusterKubeClient(), "expected nil newKubeClient to qualify for shared controller informer")
	customSvc := &Service{newKubeClient: func(string) (*kubeClient, error) { return nil, nil }}
	testkit.Require(t, !customSvc.usesDefaultInClusterKubeClient(), "expected test-injected newKubeClient to bypass shared controller informer")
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
	testkit.Requiref(t, !(gotPod.Metadata.Name != "web-0" || gotPod.Spec.NodeName != "worker-1" || gotPod.ObservedUID != "pod-uid-1"), "unexpected controller pod conversion: %+v", gotPod)
	testkit.Requiref(t, !(len(gotPod.Spec.Volumes) != 1 || gotPod.Spec.Volumes[0].PersistentVolumeClaim == nil || gotPod.Spec.Volumes[0].PersistentVolumeClaim.ClaimName != "web-data"), "unexpected pod volumes: %+v", gotPod.Spec.Volumes)
	testkit.Requiref(t, !(gotPod.Spec.Containers[0].Resources.Requests["memory"] != "128Mi" || gotPod.Spec.InitContainers[0].RestartPolicy == nil || *gotPod.Spec.InitContainers[0].RestartPolicy != "Always"), "unexpected pod container specs: %+v", gotPod.Spec)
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
	testkit.Requiref(t, !(gotNode.Metadata.Name != "worker-1" || gotNode.Spec.PodCIDR != "10.42.1.0/24" || gotNode.Status.Allocatable["memory"] != "8Gi" || !kubeNodeReady(gotNode)), "unexpected controller node conversion: %+v", gotNode)
}

func TestConvertAppsDeploymentAndReplicaSetToControllerTypes(t *testing.T) {
	replicas := int32(2)
	shareProc := true
	ctrlTrue := true
	maxUnavail := intstr.FromInt32(0)
	maxSurge := intstr.FromString("25%")
	created := metav1.NewTime(time.Date(2026, 12, 2, 3, 4, 5, 0, time.UTC))

	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "sample-app",
			Namespace:       "fg-tenant-sample",
			UID:             types.UID("dep-uid-1"),
			ResourceVersion: "55",
			Generation:      4,
			Annotations:     map[string]string{"fugue.pro/release-key": "rel-1"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "fugue.pro/v1alpha1",
				Kind:       "ManagedApp",
				Name:       "sample-app",
				UID:        types.UID("ma-uid-1"),
				Controller: &ctrlTrue,
			}},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Strategy: appsv1.DeploymentStrategy{
				Type: appsv1.RollingUpdateDeploymentStrategyType,
				RollingUpdate: &appsv1.RollingUpdateDeployment{
					MaxUnavailable: &maxUnavail,
					MaxSurge:       &maxSurge,
				},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      map[string]string{"app": "sample"},
					Annotations: map[string]string{"checksum": "abc"},
				},
				Spec: corev1.PodSpec{
					NodeSelector:          map[string]string{"kubernetes.io/hostname": "worker-1"},
					ShareProcessNamespace: &shareProc,
					Containers: []corev1.Container{{
						Name:  "app",
						Image: "registry.invalid/app:v2",
						Lifecycle: &corev1.Lifecycle{
							PreStop: &corev1.LifecycleHandler{
								Exec: &corev1.ExecAction{Command: []string{"/bin/sleep", "5"}},
							},
						},
						Env: []corev1.EnvVar{{
							Name: "SECRET_TOKEN",
							ValueFrom: &corev1.EnvVarSource{
								SecretKeyRef: &corev1.SecretKeySelector{
									LocalObjectReference: corev1.LocalObjectReference{Name: "app-secret"},
									Key:                  "token",
								},
							},
						}},
					}},
				},
			},
		},
		Status: appsv1.DeploymentStatus{
			ObservedGeneration: 4,
			Replicas:           2,
			UpdatedReplicas:    2,
			ReadyReplicas:      2,
			AvailableReplicas:  2,
			Conditions: []appsv1.DeploymentCondition{{
				Type:               appsv1.DeploymentAvailable,
				Status:             corev1.ConditionTrue,
				Reason:             "MinimumReplicasAvailable",
				LastTransitionTime: created,
			}},
		},
	}

	gotDep := convertAppsDeploymentToControllerDeployment(dep)
	testkit.Requiref(t, !(gotDep.Metadata.Name != "sample-app" || gotDep.Metadata.UID != "dep-uid-1" || gotDep.Metadata.Generation != 4), "unexpected deployment metadata: %+v", gotDep.Metadata)
	if gotDep.Spec.Replicas == nil || *gotDep.Spec.Replicas != 2 || gotDep.Spec.Strategy.Type != "RollingUpdate" {
		t.Fatalf("unexpected deployment spec: %+v", gotDep.Spec)
	}
	testkit.Requiref(t, !(gotDep.Spec.Strategy.RollingUpdate.MaxUnavailable != float64(0) || gotDep.Spec.Strategy.RollingUpdate.MaxSurge != "25%"), "unexpected rolling update bounds: %+v", gotDep.Spec.Strategy.RollingUpdate)
	testkit.Requiref(t, !(gotDep.Spec.Template.Spec.ShareProcessNamespace == nil || !*gotDep.Spec.Template.Spec.ShareProcessNamespace), "expected shareProcessNamespace=true")
	testkit.Requiref(t, !(len(gotDep.Spec.Template.Spec.Containers) != 1 || len(gotDep.Spec.Template.Spec.Containers[0].Lifecycle) == 0), "expected lifecycle preserved: %+v", gotDep.Spec.Template.Spec.Containers)
	if len(gotDep.Spec.Template.Spec.Containers[0].Env) != 1 || len(gotDep.Spec.Template.Spec.Containers[0].Env[0].ValueFrom) == 0 {
		t.Fatalf("expected env valueFrom preserved: %+v", gotDep.Spec.Template.Spec.Containers[0].Env)
	}
	testkit.Requiref(t, !(gotDep.Status.ReadyReplicas != 2 || len(gotDep.Status.Conditions) != 1 || gotDep.Status.Conditions[0].Type != "Available"), "unexpected deployment status: %+v", gotDep.Status)

	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "sample-app-7c6d",
			Namespace:         "fg-tenant-sample",
			CreationTimestamp: created,
			Annotations:       map[string]string{"deployment.kubernetes.io/revision": "7"},
			Labels:            map[string]string{"app": "sample"},
		},
		Status: appsv1.ReplicaSetStatus{
			Replicas:          2,
			ReadyReplicas:     2,
			AvailableReplicas: 2,
		},
	}
	gotRS := convertAppsReplicaSetToControllerReplicaSet(rs)
	testkit.Requiref(t, !(gotRS.Metadata.Name != "sample-app-7c6d" || kubeReplicaSetRevision(gotRS) != 7 || gotRS.Status.ReadyReplicas != 2), "unexpected replicaset conversion: %+v", gotRS)
}

func TestCRDNotFoundCacheRespectsTTL(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	cache := &crdNotFoundCache{
		ttl: 5 * time.Minute,
		now: func() time.Time { return now },
	}
	key := "volsync.backube/v1alpha1/replicationsources"
	testkit.Require(t, !cache.isAbsent(key), "expected unpopulated cache entry to return false")
	cache.markAbsent(key)
	testkit.Require(t, cache.isAbsent(key), "expected marked entry to be absent within TTL")
	now = now.Add(6 * time.Minute)
	testkit.Require(t, !cache.isAbsent(key), "expected expired entry to return false")
}

func TestConvertDiscoveryEndpointSliceToControllerEndpointSlice(t *testing.T) {
	ready := true
	serving := true
	terminating := false
	in := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "svc-demo-abcde",
			Labels: map[string]string{discoveryv1.LabelServiceName: "svc-demo"},
		},
		Endpoints: []discoveryv1.Endpoint{
			{
				Addresses: []string{"10.0.0.12"},
				Conditions: discoveryv1.EndpointConditions{
					Ready:       &ready,
					Serving:     &serving,
					Terminating: &terminating,
				},
			},
		},
	}
	out := convertDiscoveryEndpointSliceToControllerEndpointSlice(in)
	testkit.Requiref(t, !(out.Metadata.Name != "svc-demo-abcde" || out.Metadata.Labels[discoveryv1.LabelServiceName] != "svc-demo"), "unexpected metadata: %+v", out.Metadata)
	testkit.Requiref(t, !(len(out.Endpoints) != 1 || len(out.Endpoints[0].Addresses) != 1 || out.Endpoints[0].Addresses[0] != "10.0.0.12"), "unexpected endpoints: %+v", out.Endpoints)
	if out.Endpoints[0].Conditions.Ready == nil || !*out.Endpoints[0].Conditions.Ready ||
		out.Endpoints[0].Conditions.Serving == nil || !*out.Endpoints[0].Conditions.Serving ||
		out.Endpoints[0].Conditions.Terminating == nil || *out.Endpoints[0].Conditions.Terminating {
		t.Fatalf("unexpected endpoint conditions: %+v", out.Endpoints[0].Conditions)
	}
}
