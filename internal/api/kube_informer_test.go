package api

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
)

func TestBuildManagedAppKubeSnapshotFromCore(t *testing.T) {
	replicas := int32(2)
	readyTrue := true
	readyFalse := false
	internalLocal := corev1.ServiceInternalTrafficPolicyLocal
	controllerTrue := true

	namespaces := []*corev1.Namespace{
		{ObjectMeta: metav1.ObjectMeta{Name: "fg-tenant-a"}},
	}
	deployments := []*appsv1.Deployment{
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:            "app-a",
				Namespace:       "fg-tenant-a",
				UID:             types.UID("dep-uid-1"),
				ResourceVersion: "11",
				Generation:      3,
				Labels:          map[string]string{"app.kubernetes.io/name": "app-a"},
			},
			Spec: appsv1.DeploymentSpec{
				Replicas: &replicas,
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{
						Labels:      map[string]string{"app": "a"},
						Annotations: map[string]string{"fugue.pro/release-key": "rel-1"},
					},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{Name: "app", Image: "registry.invalid/app:v1"}},
					},
				},
			},
			Status: appsv1.DeploymentStatus{
				Replicas:           2,
				UpdatedReplicas:    2,
				ReadyReplicas:      2,
				AvailableReplicas:  2,
				ObservedGeneration: 3,
			},
		},
	}
	services := []*corev1.Service{
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:            "app-a",
				Namespace:       "fg-tenant-a",
				UID:             types.UID("svc-uid-1"),
				ResourceVersion: "12",
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "fugue.pro/v1",
					Kind:       "ManagedApp",
					Name:       "app-a",
					UID:        types.UID("ma-uid-1"),
					Controller: &controllerTrue,
				}},
			},
			Spec: corev1.ServiceSpec{
				Selector:              map[string]string{"app": "a"},
				ClusterIP:             "10.43.0.10",
				InternalTrafficPolicy: &internalLocal,
				Ports:                 []corev1.ServicePort{{Port: 8080}},
			},
		},
	}
	endpoints := []*corev1.Endpoints{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "app-a", Namespace: "fg-tenant-a"},
			Subsets: []corev1.EndpointSubset{{
				Addresses:         []corev1.EndpointAddress{{IP: "10.42.0.10"}, {IP: "10.42.0.11"}},
				NotReadyAddresses: []corev1.EndpointAddress{{IP: "10.42.0.12"}},
			}},
		},
	}
	slices := []*discoveryv1.EndpointSlice{
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "app-a-abcde",
				Namespace: "fg-tenant-a",
				Labels:    map[string]string{"kubernetes.io/service-name": "app-a"},
			},
			Endpoints: []discoveryv1.Endpoint{
				{
					Addresses:  []string{"10.42.0.10"},
					Conditions: discoveryv1.EndpointConditions{Ready: &readyTrue},
					TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: "fg-tenant-a", Name: "app-a-1", UID: types.UID("pod-1")},
				},
				{
					Addresses:  []string{"10.42.0.12"},
					Conditions: discoveryv1.EndpointConditions{Ready: &readyFalse},
				},
			},
		},
	}

	snap := buildManagedAppKubeSnapshotFromCore(namespaces, deployments, services, endpoints, slices)
	if _, ok := snap.namespaces["fg-tenant-a"]; !ok {
		t.Fatal("expected namespace fg-tenant-a in snapshot")
	}
	key := kubeNamespacedKey("fg-tenant-a", "app-a")
	dep, ok := snap.deployments[key]
	testkit.Requiref(t, !(!ok || dep.Metadata.Generation != 3 || dep.Status.ReadyReplicas != 2 || dep.Spec.Template.Metadata.Annotations.ReleaseKey != "rel-1"), "unexpected deployment conversion: ok=%t dep=%+v", ok, dep)
	svc, ok := snap.serviceDetails[key]
	testkit.Requiref(t, !(!ok || svc.Spec.ClusterIP != "10.43.0.10" || svc.Spec.InternalTrafficPolicy != "Local" || len(svc.Spec.Ports) != 1 || svc.Spec.Ports[0].Port != 8080), "unexpected service conversion: ok=%t svc=%+v", ok, svc)
	ep := snap.endpoints[key]
	testkit.Requiref(t, !(!ep.Present || ep.ReadyAddresses != 2 || ep.NotReadyAddresses != 1), "unexpected endpoints conversion: %+v", ep)
	es := snap.endpointSlices[key]
	testkit.Requiref(t, !(!es.Present || es.ReadyAddresses != 1 || es.NotReadyAddresses != 1 || len(snap.releaseEndpointSlices[key]) != 1), "unexpected endpointSlices conversion: %+v", es)
}

func TestBuildClusterInventoryFromCore(t *testing.T) {
	created := metav1.NewTime(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	nodes := []*corev1.Node{
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "worker-1",
				CreationTimestamp: created,
				Labels:            map[string]string{"fugue.io/location-country-code": "US"},
			},
			Spec: corev1.NodeSpec{
				Taints: []corev1.Taint{{Key: "fugue.io/tenant", Value: "true", Effect: corev1.TaintEffectNoSchedule}},
			},
			Status: corev1.NodeStatus{
				Addresses:  []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "10.0.0.2"}},
				Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
				Capacity: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("4"),
					corev1.ResourceMemory: resource.MustParse("8Gi"),
				},
				Allocatable: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("3800m"),
					corev1.ResourceMemory: resource.MustParse("7Gi"),
				},
			},
		},
	}
	pods := []*corev1.Pod{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "running-1", Namespace: "fg-a", UID: types.UID("p1"), Labels: map[string]string{"app.kubernetes.io/managed-by": "fugue", "app.kubernetes.io/name": "web"}},
			Spec: corev1.PodSpec{
				NodeName: "worker-1",
				Containers: []corev1.Container{{
					Name: "web",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("250m")},
					},
				}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "done-1", Namespace: "fg-a", UID: types.UID("p2")},
			Spec:       corev1.PodSpec{NodeName: "worker-1"},
			Status:     corev1.PodStatus{Phase: corev1.PodSucceeded},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "unscheduled-1", Namespace: "fg-a", UID: types.UID("p3")},
			Status:     corev1.PodStatus{Phase: corev1.PodPending},
		},
	}

	nodeList, activePods := buildClusterInventoryFromCore(nodes, pods)
	testkit.Requiref(t, !(len(nodeList.Items) != 1 || nodeList.Items[0].Metadata.Name != "worker-1" || nodeList.Items[0].Status.Allocatable["cpu"] != "3800m"), "unexpected nodeList: %+v", nodeList)
	workerPods := activePods["worker-1"]
	testkit.Requiref(t, !(len(workerPods) != 1 || workerPods[0].Metadata.Name != "running-1" || workerPods[0].Spec.Containers[0].Resources.Requests["cpu"] != "250m"), "unexpected activePods: %+v", activePods)
}

func TestUsesDefaultInClusterKubeClients(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.43.0.1")
	t.Setenv("KUBERNETES_SERVICE_PORT", "443")

	defaultSrv := &Server{
		newClusterNodeClient:      newClusterNodeClient,
		newManagedAppStatusClient: newManagedAppStatusClient,
	}
	testkit.Require(t, defaultSrv.usesDefaultInClusterKubeClients(), "expected default NewServer factories to qualify for shared kube informer")

	nilSrv := &Server{}
	testkit.Require(t, nilSrv.usesDefaultInClusterKubeClients(), "expected nil factories to qualify for shared kube informer")

	customCluster := &Server{
		newClusterNodeClient:      func() (*clusterNodeClient, error) { return nil, nil },
		newManagedAppStatusClient: newManagedAppStatusClient,
	}
	testkit.Require(t, !customCluster.usesDefaultInClusterKubeClients(), "expected test-injected clusterNodeClient factory to bypass shared kube informer")

	customStatus := &Server{
		newClusterNodeClient:      newClusterNodeClient,
		newManagedAppStatusClient: func() (*managedAppStatusClient, error) { return nil, nil },
	}
	testkit.Require(t, !customStatus.usesDefaultInClusterKubeClients(), "expected test-injected managedAppStatusClient factory to bypass shared kube informer")
}

func TestConvertCorePodAndReplicaSetToReleaseEvidence(t *testing.T) {
	controllerTrue := true
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "web-abc-123",
			Namespace:       "fg-tenant-a",
			UID:             types.UID("pod-uid-1"),
			ResourceVersion: "42",
			Labels:          map[string]string{"app": "web"},
			Annotations:     map[string]string{"fugue.pro/release-key": "rk-1"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "ReplicaSet",
				Name:       "web-abc",
				UID:        types.UID("rs-uid-1"),
				Controller: &controllerTrue,
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "web", Image: "registry.invalid/web:v1"}},
		},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			PodIP:      "10.42.0.9",
			PodIPs:     []corev1.PodIP{{IP: "10.42.0.9"}},
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
	evPod := convertCorePodToReleaseEvidence(pod)
	testkit.Requiref(t, !(evPod.Metadata.UID != "pod-uid-1" || evPod.Metadata.Annotations.ReleaseKey != "rk-1" || evPod.Status.PodIP != "10.42.0.9" || len(evPod.Metadata.OwnerReferences) != 1 || evPod.Metadata.OwnerReferences[0].Name != "web-abc"), "unexpected release pod conversion: %+v", evPod)

	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "web-abc",
			Namespace:       "fg-tenant-a",
			UID:             types.UID("rs-uid-1"),
			ResourceVersion: "43",
			Labels:          map[string]string{"app": "web"},
			Annotations:     map[string]string{"fugue.pro/release-key": "rk-1"},
		},
		Spec: appsv1.ReplicaSetSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      map[string]string{"app": "web"},
					Annotations: map[string]string{"fugue.pro/release-key": "rk-1"},
				},
			},
		},
	}
	evRS := convertCoreReplicaSetToReleaseEvidence(rs)
	testkit.Requiref(t, !(evRS.Metadata.UID != "rs-uid-1" || evRS.Spec.Template.Metadata.Annotations.ReleaseKey != "rk-1"), "unexpected release replicaset conversion: %+v", evRS)
}

func TestConvertCorePodToKubePodInfoPreservesOOMTermination(t *testing.T) {
	finishedAt := metav1.NewTime(time.Date(2026, 12, 7, 19, 0, 0, 0, time.UTC))
	startedAt := metav1.NewTime(time.Date(2026, 12, 7, 18, 55, 0, 0, time.UTC))
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "app-oom-1",
			Namespace:         "fg-tenant-a",
			UID:               types.UID("pod-oom-uid"),
			CreationTimestamp: startedAt,
			Labels:            map[string]string{"app.kubernetes.io/name": "app-oom"},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-a",
			Containers: []corev1.Container{{Name: "app", Image: "registry.invalid/app:v1"}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: "10.42.0.55",
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:         "app",
				Ready:        true,
				RestartCount: 2,
				State:        corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				LastTerminationState: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						Reason:     "OOMKilled",
						ExitCode:   137,
						StartedAt:  startedAt,
						FinishedAt: finishedAt,
					},
				},
			}},
		},
	}
	info := convertCorePodToKubePodInfo(pod)
	testkit.Requiref(t, !(info.Metadata.UID != "pod-oom-uid" || info.Spec.NodeName != "node-a" || len(info.Status.ContainerStatuses) != 1), "unexpected kubePodInfo conversion: %+v", info)
	cs := info.Status.ContainerStatuses[0]
	testkit.Requiref(t, !(!cs.Ready || cs.RestartCount != 2 || cs.State.Running == nil || cs.LastState.Terminated == nil || cs.LastState.Terminated.Reason != "OOMKilled" || cs.LastState.Terminated.ExitCode != 137 || cs.LastState.Terminated.FinishedAt == nil || !cs.LastState.Terminated.FinishedAt.Equal(finishedAt.Time)), "unexpected container status conversion: %+v", cs)
}

func TestConvertEndpointSliceToRuntimeEvidencePreservesServiceControllerOwner(t *testing.T) {
	ctrl := true
	ready := true
	slice := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "web-svc-abcde",
			Namespace:       "fg-tenant-demo",
			UID:             types.UID("slice-uid-1"),
			ResourceVersion: "42",
			Labels:          map[string]string{"kubernetes.io/service-name": "web-svc"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "v1",
				Kind:       "Service",
				Name:       "web-svc",
				UID:        types.UID("svc-uid-1"),
				Controller: &ctrl,
			}},
		},
		Endpoints: []discoveryv1.Endpoint{{
			Addresses:  []string{"10.42.0.10"},
			Conditions: discoveryv1.EndpointConditions{Ready: &ready},
			TargetRef: &corev1.ObjectReference{
				APIVersion: "v1",
				Kind:       "Pod",
				Name:       "web-0",
				Namespace:  "fg-tenant-demo",
				UID:        types.UID("pod-uid-1"),
			},
		}},
	}
	got := convertEndpointSliceToRuntimeEvidence(slice)
	testkit.Requiref(t, len(got.Metadata.OwnerReferences) == 1, "expected 1 owner reference on converted EndpointSlice, got %+v", got.Metadata.OwnerReferences)
	ref := got.Metadata.OwnerReferences[0]
	testkit.Requiref(t, !(ref.APIVersion != "v1" || ref.Kind != "Service" || ref.Name != "web-svc" || ref.UID != "svc-uid-1" || ref.Controller == nil || !*ref.Controller), "unexpected converted EndpointSlice owner reference: %+v", ref)
}
