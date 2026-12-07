package api

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"fugue/internal/api/internal/appobservation"
	"fugue/internal/releaseproof"
	"fugue/internal/runtime"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	appsv1listers "k8s.io/client-go/listers/apps/v1"
	corev1listers "k8s.io/client-go/listers/core/v1"
	discoveryv1listers "k8s.io/client-go/listers/discovery/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
)

var managedAppGVR = schema.GroupVersionResource{
	Group:    runtime.ManagedAppAPIGroup,
	Version:  "v1alpha1",
	Resource: runtime.ManagedAppPlural,
}

// apiKubeReadInformer maintains a read-only List-Watch cache for core
// Kubernetes resources so periodic inventory and status warmers read from
// memory instead of issuing repeated cluster-wide LIST requests to k3s-server.
// It is only started for in-cluster production clients; tests that inject
// custom HTTP clients bypass it completely.
type apiKubeReadInformer struct {
	mu      sync.Mutex
	started bool
	stopCh  chan struct{}
	cancel  context.CancelFunc

	nsSynced         cache.InformerSynced
	deploySynced     cache.InformerSynced
	rsSynced         cache.InformerSynced
	svcSynced        cache.InformerSynced
	epSynced         cache.InformerSynced
	epSliceSynced    cache.InformerSynced
	nodeSynced       cache.InformerSynced
	podSynced        cache.InformerSynced
	managedAppSynced cache.InformerSynced
	nsLister         corev1listers.NamespaceLister
	deployLister     appsv1listers.DeploymentLister
	rsLister         appsv1listers.ReplicaSetLister
	svcLister        corev1listers.ServiceLister
	epLister         corev1listers.EndpointsLister
	epSliceLister    discoveryv1listers.EndpointSliceLister
	nodeLister       corev1listers.NodeLister
	podLister        corev1listers.PodLister
	managedAppLister cache.GenericLister

	managedAppCacheMu sync.RWMutex
	managedAppCache   map[string]cachedManagedAppEntry
}

type cachedManagedAppEntry struct {
	resourceVersion string
	object          runtime.ManagedAppObject
}

var sharedAPIKubeReadInformer apiKubeReadInformer

func startSharedAPIKubeReadInformer(ctx context.Context) {
	sharedAPIKubeReadInformer.start(ctx)
}

func (k *apiKubeReadInformer) start(ctx context.Context) {
	k.mu.Lock()
	if k.started {
		k.mu.Unlock()
		return
	}
	cfg, err := rest.InClusterConfig()
	if err != nil {
		k.mu.Unlock()
		return
	}
	cfg.QPS = 20
	cfg.Burst = 40
	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		k.mu.Unlock()
		return
	}
	factory := informers.NewSharedInformerFactory(clientset, 10*time.Minute)
	nsInf := factory.Core().V1().Namespaces()
	deployInf := factory.Apps().V1().Deployments()
	rsInf := factory.Apps().V1().ReplicaSets()
	svcInf := factory.Core().V1().Services()
	epInf := factory.Core().V1().Endpoints()
	epSliceInf := factory.Discovery().V1().EndpointSlices()
	nodeInf := factory.Core().V1().Nodes()
	podInf := factory.Core().V1().Pods()

	k.nsLister = nsInf.Lister()
	k.deployLister = deployInf.Lister()
	k.rsLister = rsInf.Lister()
	k.svcLister = svcInf.Lister()
	k.epLister = epInf.Lister()
	k.epSliceLister = epSliceInf.Lister()
	k.nodeLister = nodeInf.Lister()
	k.podLister = podInf.Lister()

	k.nsSynced = nsInf.Informer().HasSynced
	k.deploySynced = deployInf.Informer().HasSynced
	k.rsSynced = rsInf.Informer().HasSynced
	k.svcSynced = svcInf.Informer().HasSynced
	k.epSynced = epInf.Informer().HasSynced
	k.epSliceSynced = epSliceInf.Informer().HasSynced
	k.nodeSynced = nodeInf.Informer().HasSynced
	k.podSynced = podInf.Informer().HasSynced

	var dynFactory dynamicinformer.DynamicSharedInformerFactory
	if dynClient, dynErr := dynamic.NewForConfig(cfg); dynErr == nil {
		dynFactory = dynamicinformer.NewDynamicSharedInformerFactory(dynClient, 10*time.Minute)
		maInf := dynFactory.ForResource(managedAppGVR)
		k.managedAppLister = maInf.Lister()
		k.managedAppSynced = maInf.Informer().HasSynced
	}

	runCtx, cancel := context.WithCancel(ctx)
	stopCh := make(chan struct{})
	k.stopCh = stopCh
	k.cancel = cancel
	k.started = true
	k.mu.Unlock()

	factory.Start(stopCh)
	if dynFactory != nil {
		dynFactory.Start(stopCh)
	}
	go func() {
		<-runCtx.Done()
		k.mu.Lock()
		if k.stopCh == stopCh {
			close(stopCh)
			k.started = false
			k.stopCh = nil
			k.cancel = nil
		}
		k.mu.Unlock()
	}()
}

func (k *apiKubeReadInformer) runtimeSnapshotReady() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	if !k.started || k.nsSynced == nil || k.deploySynced == nil || k.svcSynced == nil || k.epSynced == nil || k.epSliceSynced == nil {
		return false
	}
	return k.nsSynced() && k.deploySynced() && k.svcSynced() && k.epSynced() && k.epSliceSynced()
}

func (k *apiKubeReadInformer) clusterInventoryReady() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	if !k.started || k.nodeSynced == nil || k.podSynced == nil {
		return false
	}
	return k.nodeSynced() && k.podSynced()
}

func (k *apiKubeReadInformer) readManagedAppRuntimeSnapshot() (managedAppKubeSnapshot, bool, error) {
	if !k.runtimeSnapshotReady() {
		return managedAppKubeSnapshot{}, false, nil
	}
	k.mu.Lock()
	nsLister := k.nsLister
	deployLister := k.deployLister
	svcLister := k.svcLister
	epLister := k.epLister
	epSliceLister := k.epSliceLister
	k.mu.Unlock()

	namespaces, err := nsLister.List(labels.Everything())
	if err != nil {
		return managedAppKubeSnapshot{}, false, err
	}
	deployments, err := deployLister.List(labels.Everything())
	if err != nil {
		return managedAppKubeSnapshot{}, false, err
	}
	services, err := svcLister.List(labels.Everything())
	if err != nil {
		return managedAppKubeSnapshot{}, false, err
	}
	endpoints, err := epLister.List(labels.Everything())
	if err != nil {
		return managedAppKubeSnapshot{}, false, err
	}
	endpointSlices, err := epSliceLister.List(labels.Everything())
	if err != nil {
		return managedAppKubeSnapshot{}, false, err
	}

	return buildManagedAppKubeSnapshotFromCore(namespaces, deployments, services, endpoints, endpointSlices), true, nil
}

func buildManagedAppKubeSnapshotFromCore(
	namespaces []*corev1.Namespace,
	deployments []*appsv1.Deployment,
	services []*corev1.Service,
	endpoints []*corev1.Endpoints,
	endpointSlices []*discoveryv1.EndpointSlice,
) managedAppKubeSnapshot {
	snapshot := managedAppKubeSnapshot{
		namespaces:              make(map[string]struct{}, len(namespaces)),
		deployments:             make(map[string]kubeDeploymentRuntimeEvidence, len(deployments)),
		services:                make(map[string]struct{}, len(services)),
		serviceDetails:          make(map[string]kubeServiceRuntimeEvidence, len(services)),
		releaseEndpointSlices:   make(map[string][]kubeEndpointSliceEvidence),
		endpoints:               make(map[string]kubeEndpointRuntimeEvidence, len(endpoints)),
		endpointSlices:          make(map[string]kubeEndpointRuntimeEvidence, len(endpointSlices)),
		endpointsAvailable:      true,
		endpointSlicesAvailable: true,
	}
	for _, ns := range namespaces {
		if ns == nil {
			continue
		}
		if name := strings.TrimSpace(ns.Name); name != "" {
			snapshot.namespaces[name] = struct{}{}
		}
	}
	for _, dep := range deployments {
		if dep == nil || strings.TrimSpace(dep.Name) == "" || strings.TrimSpace(dep.Namespace) == "" {
			continue
		}
		snapshot.deployments[kubeNamespacedKey(dep.Namespace, dep.Name)] = convertDeploymentToRuntimeEvidence(dep)
	}
	for _, svc := range services {
		if svc == nil || strings.TrimSpace(svc.Name) == "" || strings.TrimSpace(svc.Namespace) == "" {
			continue
		}
		key := kubeNamespacedKey(svc.Namespace, svc.Name)
		snapshot.services[key] = struct{}{}
		snapshot.serviceDetails[key] = convertServiceToRuntimeEvidence(svc)
	}
	for _, ep := range endpoints {
		if ep == nil || strings.TrimSpace(ep.Name) == "" || strings.TrimSpace(ep.Namespace) == "" {
			continue
		}
		evidence := kubeEndpointRuntimeEvidence{Present: true}
		for _, subset := range ep.Subsets {
			evidence.ReadyAddresses += len(subset.Addresses)
			evidence.NotReadyAddresses += len(subset.NotReadyAddresses)
		}
		snapshot.endpoints[kubeNamespacedKey(ep.Namespace, ep.Name)] = evidence
	}
	for _, slice := range endpointSlices {
		if slice == nil || strings.TrimSpace(slice.Name) == "" || strings.TrimSpace(slice.Namespace) == "" {
			continue
		}
		serviceName := strings.TrimSpace(slice.Labels["kubernetes.io/service-name"])
		if serviceName == "" {
			continue
		}
		item := convertEndpointSliceToRuntimeEvidence(slice)
		key := kubeNamespacedKey(slice.Namespace, serviceName)
		snapshot.releaseEndpointSlices[key] = append(snapshot.releaseEndpointSlices[key], item)
		evidence := snapshot.endpointSlices[key]
		evidence.Present = true
		for _, endpoint := range item.Endpoints {
			if endpoint.Conditions.Ready != nil && *endpoint.Conditions.Ready {
				evidence.ReadyAddresses += len(endpoint.Addresses)
			} else {
				evidence.NotReadyAddresses += len(endpoint.Addresses)
			}
		}
		snapshot.endpointSlices[key] = evidence
	}
	return snapshot
}

func convertDeploymentToRuntimeEvidence(dep *appsv1.Deployment) kubeDeploymentRuntimeEvidence {
	var out kubeDeploymentRuntimeEvidence
	out.Metadata.UID = string(dep.UID)
	out.Metadata.ResourceVersion = dep.ResourceVersion
	out.Metadata.Name = dep.Name
	out.Metadata.Namespace = dep.Namespace
	out.Metadata.Generation = dep.Generation
	if len(dep.Labels) > 0 {
		out.Metadata.Labels = cloneStringMap(dep.Labels)
	}
	if dep.DeletionTimestamp != nil && !dep.DeletionTimestamp.IsZero() {
		out.Metadata.DeletionTimestamp = dep.DeletionTimestamp.UTC().Format(time.RFC3339)
	}
	if dep.Spec.Replicas != nil {
		replicas := int(*dep.Spec.Replicas)
		out.Spec.Replicas = &replicas
	}
	if len(dep.Spec.Template.Labels) > 0 {
		out.Spec.Template.Metadata.Labels = cloneStringMap(dep.Spec.Template.Labels)
	}
	if dep.Spec.Template.Annotations != nil {
		out.Spec.Template.Metadata.Annotations.ReleaseKey = dep.Spec.Template.Annotations["fugue.pro/release-key"]
	}
	if len(dep.Spec.Template.Spec.Containers) > 0 {
		out.Spec.Template.Spec.Containers = make([]struct {
			Name  string `json:"name"`
			Image string `json:"image"`
		}, len(dep.Spec.Template.Spec.Containers))
		for i, c := range dep.Spec.Template.Spec.Containers {
			out.Spec.Template.Spec.Containers[i].Name = c.Name
			out.Spec.Template.Spec.Containers[i].Image = c.Image
		}
	}
	out.Status.Replicas = int(dep.Status.Replicas)
	out.Status.UpdatedReplicas = int(dep.Status.UpdatedReplicas)
	out.Status.ReadyReplicas = int(dep.Status.ReadyReplicas)
	out.Status.AvailableReplicas = int(dep.Status.AvailableReplicas)
	out.Status.ObservedGeneration = dep.Status.ObservedGeneration
	return out
}

func convertServiceToRuntimeEvidence(svc *corev1.Service) kubeServiceRuntimeEvidence {
	var out kubeServiceRuntimeEvidence
	out.Metadata.UID = string(svc.UID)
	out.Metadata.ResourceVersion = svc.ResourceVersion
	out.Metadata.Name = svc.Name
	out.Metadata.Namespace = svc.Namespace
	if svc.DeletionTimestamp != nil && !svc.DeletionTimestamp.IsZero() {
		out.Metadata.DeletionTimestamp = svc.DeletionTimestamp.UTC().Format(time.RFC3339)
	}
	if len(svc.Labels) > 0 {
		out.Metadata.Labels = cloneStringMap(svc.Labels)
	}
	if svc.Annotations != nil {
		out.Metadata.Annotations.ReleaseKey = svc.Annotations["fugue.pro/release-key"]
	}
	if len(svc.OwnerReferences) > 0 {
		out.Metadata.OwnerReferences = make([]releaseproof.OwnerReference, len(svc.OwnerReferences))
		for i, ref := range svc.OwnerReferences {
			out.Metadata.OwnerReferences[i] = releaseproof.OwnerReference{
				APIVersion: ref.APIVersion,
				Kind:       ref.Kind,
				Name:       ref.Name,
				UID:        string(ref.UID),
				Controller: ref.Controller,
			}
		}
	}
	if len(svc.Spec.Selector) > 0 {
		out.Spec.Selector = cloneStringMap(svc.Spec.Selector)
	}
	out.Spec.PublishNotReadyAddresses = svc.Spec.PublishNotReadyAddresses
	if svc.Spec.InternalTrafficPolicy != nil {
		out.Spec.InternalTrafficPolicy = string(*svc.Spec.InternalTrafficPolicy)
	}
	out.Spec.ExternalTrafficPolicy = string(svc.Spec.ExternalTrafficPolicy)
	out.Spec.ClusterIP = svc.Spec.ClusterIP
	if len(svc.Spec.Ports) > 0 {
		out.Spec.Ports = make([]struct {
			Port int `json:"port"`
		}, len(svc.Spec.Ports))
		for i, port := range svc.Spec.Ports {
			out.Spec.Ports[i].Port = int(port.Port)
		}
	}
	return out
}

func convertEndpointSliceToRuntimeEvidence(slice *discoveryv1.EndpointSlice) kubeEndpointSliceEvidence {
	var out kubeEndpointSliceEvidence
	out.Metadata.UID = string(slice.UID)
	out.Metadata.ResourceVersion = slice.ResourceVersion
	out.Metadata.Name = slice.Name
	out.Metadata.Namespace = slice.Namespace
	if slice.DeletionTimestamp != nil && !slice.DeletionTimestamp.IsZero() {
		out.Metadata.DeletionTimestamp = slice.DeletionTimestamp.UTC().Format(time.RFC3339)
	}
	if len(slice.Labels) > 0 {
		out.Metadata.Labels = cloneStringMap(slice.Labels)
	}
	if slice.Annotations != nil {
		out.Metadata.Annotations.ReleaseKey = slice.Annotations["fugue.pro/release-key"]
	}
	if len(slice.OwnerReferences) > 0 {
		out.Metadata.OwnerReferences = make([]releaseproof.OwnerReference, len(slice.OwnerReferences))
		for i, ref := range slice.OwnerReferences {
			out.Metadata.OwnerReferences[i] = releaseproof.OwnerReference{
				APIVersion: ref.APIVersion,
				Kind:       ref.Kind,
				Name:       ref.Name,
				UID:        string(ref.UID),
				Controller: ref.Controller,
			}
		}
	}
	if len(slice.Endpoints) > 0 {
		out.Endpoints = make([]releaseproof.Endpoint, len(slice.Endpoints))
		for i, ep := range slice.Endpoints {
			var dst releaseproof.Endpoint
			dst.Addresses = append([]string(nil), ep.Addresses...)
			dst.Conditions.Ready = ep.Conditions.Ready
			dst.Conditions.Serving = ep.Conditions.Serving
			dst.Conditions.Terminating = ep.Conditions.Terminating
			if ep.TargetRef != nil {
				dst.TargetRef.APIVersion = ep.TargetRef.APIVersion
				dst.TargetRef.Kind = ep.TargetRef.Kind
				dst.TargetRef.Name = ep.TargetRef.Name
				dst.TargetRef.Namespace = ep.TargetRef.Namespace
				dst.TargetRef.UID = string(ep.TargetRef.UID)
			}
			out.Endpoints[i] = dst
		}
	}
	return out
}

func (k *apiKubeReadInformer) readNodesAndActivePods() (kubeNodeList, map[string][]clusterNodePod, bool, error) {
	if !k.clusterInventoryReady() {
		return kubeNodeList{}, nil, false, nil
	}
	k.mu.Lock()
	nodeLister := k.nodeLister
	podLister := k.podLister
	k.mu.Unlock()

	nodes, err := nodeLister.List(labels.Everything())
	if err != nil {
		return kubeNodeList{}, nil, false, err
	}
	pods, err := podLister.List(labels.Everything())
	if err != nil {
		return kubeNodeList{}, nil, false, err
	}
	nodeList, activePods := buildClusterInventoryFromCore(nodes, pods)
	return nodeList, activePods, true, nil
}

func buildClusterInventoryFromCore(nodes []*corev1.Node, pods []*corev1.Pod) (kubeNodeList, map[string][]clusterNodePod) {
	nodeList := kubeNodeList{Items: make([]kubeNode, 0, len(nodes))}
	for _, n := range nodes {
		if n == nil {
			continue
		}
		nodeList.Items = append(nodeList.Items, convertCoreNodeToKubeNode(n))
	}
	activePods := make(map[string][]clusterNodePod)
	for _, p := range pods {
		if p == nil {
			continue
		}
		nodeName := strings.TrimSpace(p.Spec.NodeName)
		if nodeName == "" {
			continue
		}
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		activePods[nodeName] = append(activePods[nodeName], convertCorePodToClusterNodePod(p))
	}
	return nodeList, activePods
}

func convertCoreNodeToKubeNode(n *corev1.Node) kubeNode {
	var out kubeNode
	out.Metadata.Name = n.Name
	if !n.CreationTimestamp.IsZero() {
		out.Metadata.CreationTimestamp = n.CreationTimestamp.UTC().Format(time.RFC3339)
	}
	if len(n.Labels) > 0 {
		out.Metadata.Labels = cloneStringMap(n.Labels)
	}
	if len(n.Annotations) > 0 {
		out.Metadata.Annotations = cloneStringMap(n.Annotations)
	}
	if len(n.Spec.Taints) > 0 {
		out.Spec.Taints = make([]kubeNodeTaint, len(n.Spec.Taints))
		for i, t := range n.Spec.Taints {
			out.Spec.Taints[i] = kubeNodeTaint{
				Key:    t.Key,
				Value:  t.Value,
				Effect: string(t.Effect),
			}
		}
	}
	if len(n.Status.Addresses) > 0 {
		out.Status.Addresses = make([]struct {
			Type    string `json:"type"`
			Address string `json:"address"`
		}, len(n.Status.Addresses))
		for i, a := range n.Status.Addresses {
			out.Status.Addresses[i].Type = string(a.Type)
			out.Status.Addresses[i].Address = a.Address
		}
	}
	if len(n.Status.Conditions) > 0 {
		out.Status.Conditions = make([]kubeNodeCondition, len(n.Status.Conditions))
		for i, c := range n.Status.Conditions {
			out.Status.Conditions[i] = kubeNodeCondition{
				Type:   string(c.Type),
				Status: string(c.Status),
			}
		}
	}
	if len(n.Status.Capacity) > 0 {
		out.Status.Capacity = make(map[string]string, len(n.Status.Capacity))
		for k, v := range n.Status.Capacity {
			out.Status.Capacity[string(k)] = v.String()
		}
	}
	if len(n.Status.Allocatable) > 0 {
		out.Status.Allocatable = make(map[string]string, len(n.Status.Allocatable))
		for k, v := range n.Status.Allocatable {
			out.Status.Allocatable[string(k)] = v.String()
		}
	}
	out.Status.NodeInfo.KubeletVersion = n.Status.NodeInfo.KubeletVersion
	out.Status.NodeInfo.OSImage = n.Status.NodeInfo.OSImage
	out.Status.NodeInfo.KernelVersion = n.Status.NodeInfo.KernelVersion
	out.Status.NodeInfo.ContainerRuntime = n.Status.NodeInfo.ContainerRuntimeVersion
	out.Status.NodeInfo.MachineID = n.Status.NodeInfo.MachineID
	out.Status.NodeInfo.SystemUUID = n.Status.NodeInfo.SystemUUID
	return out
}

func convertCorePodToClusterNodePod(p *corev1.Pod) clusterNodePod {
	var out clusterNodePod
	out.Metadata.Name = p.Name
	out.Metadata.Namespace = p.Namespace
	out.Metadata.UID = string(p.UID)
	if len(p.Labels) > 0 {
		out.Metadata.Labels = cloneStringMap(p.Labels)
	}
	out.Spec.NodeName = p.Spec.NodeName
	if len(p.Spec.InitContainers) > 0 {
		out.Spec.InitContainers = make([]clusterNodeContainer, len(p.Spec.InitContainers))
		for i, c := range p.Spec.InitContainers {
			out.Spec.InitContainers[i] = convertCoreContainerToClusterNodeContainer(c)
		}
	}
	if len(p.Spec.Containers) > 0 {
		out.Spec.Containers = make([]clusterNodeContainer, len(p.Spec.Containers))
		for i, c := range p.Spec.Containers {
			out.Spec.Containers[i] = convertCoreContainerToClusterNodeContainer(c)
		}
	}
	if p.Spec.Resources != nil {
		copied := p.Spec.Resources.DeepCopy()
		out.Spec.Resources = copied
	}
	if len(p.Spec.Overhead) > 0 {
		out.Spec.Overhead = p.Spec.Overhead.DeepCopy()
	}
	out.Status.Phase = string(p.Status.Phase)
	return out
}

func convertCoreContainerToClusterNodeContainer(c corev1.Container) clusterNodeContainer {
	out := clusterNodeContainer{Name: c.Name}
	if c.RestartPolicy != nil {
		out.RestartPolicy = string(*c.RestartPolicy)
	}
	if len(c.Resources.Requests) > 0 {
		out.Resources.Requests = make(map[string]string, len(c.Resources.Requests))
		for k, v := range c.Resources.Requests {
			out.Resources.Requests[string(k)] = v.String()
		}
	}
	return out
}

func (k *apiKubeReadInformer) discoveryReady() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	if !k.started || k.podSynced == nil || k.nodeSynced == nil || k.svcSynced == nil || k.epSliceSynced == nil {
		return false
	}
	return k.podSynced() && k.nodeSynced() && k.svcSynced() && k.epSliceSynced()
}

func (k *apiKubeReadInformer) listNamespacePodsOnNode(namespace, nodeName, serviceAccount string) ([]corev1.Pod, bool) {
	if !k.discoveryReady() {
		return nil, false
	}
	k.mu.Lock()
	podLister := k.podLister
	k.mu.Unlock()
	pods, err := podLister.Pods(namespace).List(labels.Everything())
	if err != nil {
		return nil, false
	}
	out := make([]corev1.Pod, 0, 8)
	for _, pod := range pods {
		if pod == nil || pod.Spec.NodeName != nodeName {
			continue
		}
		if serviceAccount != "" && pod.Spec.ServiceAccountName != serviceAccount {
			continue
		}
		out = append(out, *pod)
	}
	return out, true
}

func (k *apiKubeReadInformer) getPod(namespace, podName string) (corev1.Pod, bool) {
	if !k.podsReady() {
		return corev1.Pod{}, false
	}
	k.mu.Lock()
	podLister := k.podLister
	k.mu.Unlock()
	pod, err := podLister.Pods(namespace).Get(podName)
	if err != nil || pod == nil {
		return corev1.Pod{}, false
	}
	return *pod, true
}

func (k *apiKubeReadInformer) getNode(nodeName string) (corev1.Node, bool) {
	if !k.discoveryReady() {
		return corev1.Node{}, false
	}
	k.mu.Lock()
	nodeLister := k.nodeLister
	k.mu.Unlock()
	node, err := nodeLister.Get(nodeName)
	if err != nil || node == nil {
		return corev1.Node{}, false
	}
	return *node, true
}

func (k *apiKubeReadInformer) listNamespaceServices(namespace string, selector labels.Selector) ([]corev1.Service, bool) {
	if !k.discoveryReady() {
		return nil, false
	}
	k.mu.Lock()
	svcLister := k.svcLister
	k.mu.Unlock()
	if selector == nil {
		selector = labels.Everything()
	}
	svcs, err := svcLister.Services(namespace).List(selector)
	if err != nil {
		return nil, false
	}
	out := make([]corev1.Service, 0, len(svcs))
	for _, svc := range svcs {
		if svc != nil {
			out = append(out, *svc)
		}
	}
	return out, true
}

func (k *apiKubeReadInformer) listServiceEndpointSlices(namespace, serviceName string) ([]discoveryv1.EndpointSlice, bool) {
	if !k.discoveryReady() {
		return nil, false
	}
	k.mu.Lock()
	epSliceLister := k.epSliceLister
	k.mu.Unlock()
	sel := labels.SelectorFromSet(labels.Set{discoveryv1.LabelServiceName: serviceName})
	slices, err := epSliceLister.EndpointSlices(namespace).List(sel)
	if err != nil {
		return nil, false
	}
	out := make([]discoveryv1.EndpointSlice, 0, len(slices))
	for _, s := range slices {
		if s != nil {
			out = append(out, *s)
		}
	}
	return out, true
}

func (k *apiKubeReadInformer) releaseOwnerReady() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	if !k.started || k.podSynced == nil || k.rsSynced == nil {
		return false
	}
	return k.podSynced() && k.rsSynced()
}

func (k *apiKubeReadInformer) readReleasePods() ([]kubeReleasePodEvidence, bool, error) {
	if !k.releaseOwnerReady() {
		return nil, false, nil
	}
	k.mu.Lock()
	podLister := k.podLister
	k.mu.Unlock()
	pods, err := podLister.List(labels.Everything())
	if err != nil {
		return nil, false, err
	}
	out := make([]kubeReleasePodEvidence, 0, len(pods))
	for _, p := range pods {
		if p == nil {
			continue
		}
		out = append(out, convertCorePodToReleaseEvidence(p))
	}
	return out, true, nil
}

func (k *apiKubeReadInformer) getReleaseReplicaSet(namespace, name string) (kubeReleaseReplicaSetEvidence, bool, bool) {
	if !k.releaseOwnerReady() {
		return kubeReleaseReplicaSetEvidence{}, false, false
	}
	k.mu.Lock()
	rsLister := k.rsLister
	k.mu.Unlock()
	rs, err := rsLister.ReplicaSets(namespace).Get(name)
	if err != nil || rs == nil {
		return kubeReleaseReplicaSetEvidence{}, false, true
	}
	return convertCoreReplicaSetToReleaseEvidence(rs), true, true
}

func convertCorePodToReleaseEvidence(p *corev1.Pod) kubeReleasePodEvidence {
	var out kubeReleasePodEvidence
	out.Metadata.UID = string(p.UID)
	out.Metadata.ResourceVersion = p.ResourceVersion
	out.Metadata.Name = p.Name
	out.Metadata.Namespace = p.Namespace
	if p.DeletionTimestamp != nil && !p.DeletionTimestamp.IsZero() {
		out.Metadata.DeletionTimestamp = p.DeletionTimestamp.UTC().Format(time.RFC3339)
	}
	if len(p.Labels) > 0 {
		out.Metadata.Labels = cloneStringMap(p.Labels)
	}
	if p.Annotations != nil {
		out.Metadata.Annotations.ReleaseKey = p.Annotations["fugue.pro/release-key"]
	}
	if len(p.OwnerReferences) > 0 {
		out.Metadata.OwnerReferences = make([]releaseproof.OwnerReference, len(p.OwnerReferences))
		for i, ref := range p.OwnerReferences {
			out.Metadata.OwnerReferences[i] = releaseproof.OwnerReference{
				APIVersion: ref.APIVersion,
				Kind:       ref.Kind,
				Name:       ref.Name,
				UID:        string(ref.UID),
				Controller: ref.Controller,
			}
		}
	}
	if len(p.Spec.Containers) > 0 {
		out.Spec.Containers = make([]struct {
			Name  string `json:"name"`
			Image string `json:"image"`
		}, len(p.Spec.Containers))
		for i, c := range p.Spec.Containers {
			out.Spec.Containers[i].Name = c.Name
			out.Spec.Containers[i].Image = c.Image
		}
	}
	out.Status.Phase = string(p.Status.Phase)
	out.Status.PodIP = p.Status.PodIP
	if len(p.Status.PodIPs) > 0 {
		out.Status.PodIPs = make([]struct {
			IP string `json:"ip"`
		}, len(p.Status.PodIPs))
		for i, ip := range p.Status.PodIPs {
			out.Status.PodIPs[i].IP = ip.IP
		}
	}
	if len(p.Status.Conditions) > 0 {
		out.Status.Conditions = make([]struct {
			Type   string `json:"type"`
			Status string `json:"status"`
		}, len(p.Status.Conditions))
		for i, cond := range p.Status.Conditions {
			out.Status.Conditions[i].Type = string(cond.Type)
			out.Status.Conditions[i].Status = string(cond.Status)
		}
	}
	return out
}

func convertCoreReplicaSetToReleaseEvidence(rs *appsv1.ReplicaSet) kubeReleaseReplicaSetEvidence {
	var out kubeReleaseReplicaSetEvidence
	out.Metadata.UID = string(rs.UID)
	out.Metadata.ResourceVersion = rs.ResourceVersion
	out.Metadata.Name = rs.Name
	out.Metadata.Namespace = rs.Namespace
	if rs.DeletionTimestamp != nil && !rs.DeletionTimestamp.IsZero() {
		out.Metadata.DeletionTimestamp = rs.DeletionTimestamp.UTC().Format(time.RFC3339)
	}
	if len(rs.Labels) > 0 {
		out.Metadata.Labels = cloneStringMap(rs.Labels)
	}
	if rs.Annotations != nil {
		out.Metadata.Annotations.ReleaseKey = rs.Annotations["fugue.pro/release-key"]
	}
	if len(rs.OwnerReferences) > 0 {
		out.Metadata.OwnerReferences = make([]releaseproof.OwnerReference, len(rs.OwnerReferences))
		for i, ref := range rs.OwnerReferences {
			out.Metadata.OwnerReferences[i] = releaseproof.OwnerReference{
				APIVersion: ref.APIVersion,
				Kind:       ref.Kind,
				Name:       ref.Name,
				UID:        string(ref.UID),
				Controller: ref.Controller,
			}
		}
	}
	if len(rs.Spec.Template.Labels) > 0 {
		out.Spec.Template.Metadata.Labels = cloneStringMap(rs.Spec.Template.Labels)
	}
	if rs.Spec.Template.Annotations != nil {
		out.Spec.Template.Metadata.Annotations.ReleaseKey = rs.Spec.Template.Annotations["fugue.pro/release-key"]
	}
	return out
}

func (k *apiKubeReadInformer) podsReady() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.started && k.podSynced != nil && k.podSynced()
}

func (k *apiKubeReadInformer) hasAnyOOMKilledPod() (bool, bool) {
	if !k.podsReady() {
		return false, false
	}
	k.mu.Lock()
	podLister := k.podLister
	k.mu.Unlock()
	pods, err := podLister.List(labels.Everything())
	if err != nil {
		return false, false
	}
	for _, p := range pods {
		if p == nil {
			continue
		}
		for _, statuses := range [][]corev1.ContainerStatus{p.Status.InitContainerStatuses, p.Status.ContainerStatuses} {
			for _, cs := range statuses {
				if cs.State.Terminated != nil && strings.EqualFold(strings.TrimSpace(cs.State.Terminated.Reason), "OOMKilled") {
					return true, true
				}
				if cs.LastTerminationState.Terminated != nil && strings.EqualFold(strings.TrimSpace(cs.LastTerminationState.Terminated.Reason), "OOMKilled") {
					return true, true
				}
			}
		}
	}
	return false, true
}

func (k *apiKubeReadInformer) getNamespaceUID(name string) (string, bool) {
	k.mu.Lock()
	ready := k.started && k.nsSynced != nil && k.nsSynced()
	nsLister := k.nsLister
	k.mu.Unlock()
	if !ready {
		return "", false
	}
	ns, err := nsLister.Get(name)
	if err != nil || ns == nil {
		return "", false
	}
	uid := strings.TrimSpace(string(ns.UID))
	if uid == "" {
		return "", false
	}
	return uid, true
}

func (k *apiKubeReadInformer) listNamespacePodsBySelector(namespace, selector string) ([]kubePodInfo, bool, error) {
	if !k.podsReady() {
		return nil, false, nil
	}
	sel := labels.Everything()
	if trimmed := strings.TrimSpace(selector); trimmed != "" {
		parsed, err := labels.Parse(trimmed)
		if err != nil {
			return nil, false, nil
		}
		sel = parsed
	}
	k.mu.Lock()
	podLister := k.podLister
	k.mu.Unlock()
	pods, err := podLister.Pods(namespace).List(sel)
	if err != nil {
		return nil, false, err
	}
	out := make([]kubePodInfo, 0, len(pods))
	for _, p := range pods {
		if p == nil {
			continue
		}
		out = append(out, convertCorePodToKubePodInfo(p))
	}
	return out, true, nil
}

func convertCorePodToKubePodInfo(p *corev1.Pod) kubePodInfo {
	var out kubePodInfo
	out.Metadata.Namespace = p.Namespace
	out.Metadata.Name = p.Name
	out.Metadata.UID = string(p.UID)
	out.Metadata.CreationTimestamp = p.CreationTimestamp.Time
	if p.DeletionTimestamp != nil && !p.DeletionTimestamp.IsZero() {
		out.Metadata.DeletionTimestamp = p.DeletionTimestamp.UTC().Format(time.RFC3339)
	}
	if len(p.Labels) > 0 {
		out.Metadata.Labels = cloneStringMap(p.Labels)
	}
	if len(p.Annotations) > 0 {
		out.Metadata.Annotations = cloneStringMap(p.Annotations)
	}
	if len(p.OwnerReferences) > 0 {
		out.Metadata.OwnerReferences = make([]struct {
			Kind string `json:"kind,omitempty"`
			Name string `json:"name,omitempty"`
		}, len(p.OwnerReferences))
		for i, ref := range p.OwnerReferences {
			out.Metadata.OwnerReferences[i].Kind = ref.Kind
			out.Metadata.OwnerReferences[i].Name = ref.Name
		}
	}
	out.Spec.NodeName = p.Spec.NodeName
	if len(p.Spec.InitContainers) > 0 {
		out.Spec.InitContainers = make([]struct {
			Name  string `json:"name"`
			Image string `json:"image,omitempty"`
		}, len(p.Spec.InitContainers))
		for i, c := range p.Spec.InitContainers {
			out.Spec.InitContainers[i].Name = c.Name
			out.Spec.InitContainers[i].Image = c.Image
		}
	}
	if len(p.Spec.Containers) > 0 {
		out.Spec.Containers = make([]struct {
			Name  string `json:"name"`
			Image string `json:"image,omitempty"`
		}, len(p.Spec.Containers))
		for i, c := range p.Spec.Containers {
			out.Spec.Containers[i].Name = c.Name
			out.Spec.Containers[i].Image = c.Image
		}
	}
	out.Status.Phase = string(p.Status.Phase)
	out.Status.Reason = p.Status.Reason
	out.Status.Message = p.Status.Message
	out.Status.PodIP = p.Status.PodIP
	out.Status.HostIP = p.Status.HostIP
	out.Status.QOSClass = string(p.Status.QOSClass)
	if p.Status.StartTime != nil && !p.Status.StartTime.IsZero() {
		t := p.Status.StartTime.Time
		out.Status.StartTime = &t
	}
	if len(p.Status.InitContainerStatuses) > 0 {
		out.Status.InitContainerStatuses = make([]kubeContainerStatus, len(p.Status.InitContainerStatuses))
		for i, cs := range p.Status.InitContainerStatuses {
			out.Status.InitContainerStatuses[i] = convertCoreContainerStatus(cs)
		}
	}
	if len(p.Status.ContainerStatuses) > 0 {
		out.Status.ContainerStatuses = make([]kubeContainerStatus, len(p.Status.ContainerStatuses))
		for i, cs := range p.Status.ContainerStatuses {
			out.Status.ContainerStatuses[i] = convertCoreContainerStatus(cs)
		}
	}
	return out
}

func convertCoreContainerStatus(cs corev1.ContainerStatus) kubeContainerStatus {
	return kubeContainerStatus{
		Name:         cs.Name,
		Image:        cs.Image,
		ImageID:      cs.ImageID,
		ContainerID:  cs.ContainerID,
		Ready:        cs.Ready,
		RestartCount: cs.RestartCount,
		State:        convertCoreContainerState(cs.State),
		LastState:    convertCoreContainerState(cs.LastTerminationState),
	}
}

func convertCoreContainerState(s corev1.ContainerState) kubeRuntimeState {
	var out kubeRuntimeState
	if s.Running != nil {
		out.Running = &struct{}{}
	}
	if s.Waiting != nil {
		out.Waiting = &kubeStateDetail{
			Reason:  s.Waiting.Reason,
			Message: s.Waiting.Message,
		}
	}
	if s.Terminated != nil {
		detail := &kubeStateDetail{
			Reason:   s.Terminated.Reason,
			Message:  s.Terminated.Message,
			ExitCode: int(s.Terminated.ExitCode),
		}
		if !s.Terminated.StartedAt.IsZero() {
			t := s.Terminated.StartedAt.Time
			detail.StartedAt = &t
		}
		if !s.Terminated.FinishedAt.IsZero() {
			t := s.Terminated.FinishedAt.Time
			detail.FinishedAt = &t
		}
		out.Terminated = detail
	}
	return out
}

func (k *apiKubeReadInformer) managedAppsReady() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.started && k.managedAppSynced != nil && k.managedAppSynced()
}

func (k *apiKubeReadInformer) decodeManagedAppCached(u *unstructured.Unstructured) (runtime.ManagedAppObject, error) {
	uid := strings.TrimSpace(string(u.GetUID()))
	rv := strings.TrimSpace(u.GetResourceVersion())
	if uid != "" && rv != "" {
		k.managedAppCacheMu.RLock()
		entry, hit := k.managedAppCache[uid]
		k.managedAppCacheMu.RUnlock()
		if hit && entry.resourceVersion == rv {
			return entry.object, nil
		}
	}
	managed, err := runtime.ManagedAppObjectFromMap(u.Object)
	if err != nil {
		return runtime.ManagedAppObject{}, err
	}
	if uid != "" && rv != "" {
		k.managedAppCacheMu.Lock()
		if k.managedAppCache == nil {
			k.managedAppCache = make(map[string]cachedManagedAppEntry, 384)
		}
		k.managedAppCache[uid] = cachedManagedAppEntry{resourceVersion: rv, object: managed}
		k.managedAppCacheMu.Unlock()
	}
	return managed, nil
}

func (k *apiKubeReadInformer) readManagedAppsByAppID(requireIdentity bool) (map[string]runtime.ManagedAppObject, bool, error) {
	if !k.managedAppsReady() {
		return nil, false, nil
	}
	k.mu.Lock()
	lister := k.managedAppLister
	k.mu.Unlock()
	rawList, err := lister.List(labels.Everything())
	if err != nil {
		return nil, false, err
	}
	items := make(map[string]runtime.ManagedAppObject, len(rawList))
	liveUIDs := make(map[string]struct{}, len(rawList))
	for _, obj := range rawList {
		u, ok := obj.(*unstructured.Unstructured)
		if !ok || u == nil {
			continue
		}
		if uid := strings.TrimSpace(string(u.GetUID())); uid != "" {
			liveUIDs[uid] = struct{}{}
		}
		managed, convErr := k.decodeManagedAppCached(u)
		if convErr != nil {
			return nil, false, convErr
		}
		if requireIdentity {
			if err := appobservation.ValidateManagedApp(managed); err != nil {
				return nil, false, err
			}
		}
		appID := strings.TrimSpace(managed.Spec.AppID)
		if appID == "" {
			continue
		}
		if _, exists := items[appID]; exists {
			return nil, false, fmt.Errorf("managed app inventory contains duplicate appID %q", appID)
		}
		items[appID] = managed
	}
	// Prune deleted ManagedApp UIDs so the decode cache stays bounded by live objects.
	k.managedAppCacheMu.Lock()
	if len(k.managedAppCache) > len(liveUIDs) {
		for uid := range k.managedAppCache {
			if _, alive := liveUIDs[uid]; !alive {
				delete(k.managedAppCache, uid)
			}
		}
	}
	k.managedAppCacheMu.Unlock()
	return items, true, nil
}
