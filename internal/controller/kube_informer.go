package controller

import (
	"context"
	"encoding/json"
	"sort"
	"strings"
	"sync"
	"time"

	runtimepkg "fugue/internal/runtime"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	appsv1listers "k8s.io/client-go/listers/apps/v1"
	corev1listers "k8s.io/client-go/listers/core/v1"
	discoveryv1listers "k8s.io/client-go/listers/discovery/v1"
	networkingv1listers "k8s.io/client-go/listers/networking/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
)

// controllerKubeReadInformer maintains an in-cluster read-only List-Watch
// cache for Nodes, Pods, Deployments, Services, NetworkPolicies, and
// ReplicaSets so high-frequency placement, status observation, and stale-object
// pruning reads are served from memory instead of repeatedly polling the
// Kubernetes API server. Only clients constructed via the default in-cluster
// newKubeClient set c.shared=true; test-injected clients bypass it completely.
type controllerKubeReadInformer struct {
	mu      sync.Mutex
	started bool
	stopCh  chan struct{}
	cancel  context.CancelFunc

	nodeSynced          cache.InformerSynced
	podSynced           cache.InformerSynced
	deploymentSynced    cache.InformerSynced
	serviceSynced       cache.InformerSynced
	networkPolicySynced cache.InformerSynced
	replicaSetSynced    cache.InformerSynced
	endpointSliceSynced cache.InformerSynced
	secretSynced        cache.InformerSynced
	statefulSetSynced   cache.InformerSynced
	daemonSetSynced     cache.InformerSynced
	cnpgClusterSynced   cache.InformerSynced

	nodeLister          corev1listers.NodeLister
	podLister           corev1listers.PodLister
	deploymentLister    appsv1listers.DeploymentLister
	serviceLister       corev1listers.ServiceLister
	networkPolicyLister networkingv1listers.NetworkPolicyLister
	replicaSetLister    appsv1listers.ReplicaSetLister
	endpointSliceLister discoveryv1listers.EndpointSliceLister
	secretLister        corev1listers.SecretLister
	statefulSetLister   appsv1listers.StatefulSetLister
	daemonSetLister     appsv1listers.DaemonSetLister
	cnpgClusterLister   cache.GenericLister
}

var sharedControllerKubeReadInformer controllerKubeReadInformer

type crdNotFoundCache struct {
	mu       sync.Mutex
	ttl      time.Duration
	now      func() time.Time
	notFound map[string]time.Time
}

var sharedVolSyncCRDNotFoundCache = crdNotFoundCache{
	ttl:      5 * time.Minute,
	now:      time.Now,
	notFound: make(map[string]time.Time),
}

func (c *crdNotFoundCache) isAbsent(key string) bool {
	if c == nil || strings.TrimSpace(key) == "" {
		return false
	}
	nowFn := c.now
	if nowFn == nil {
		nowFn = time.Now
	}
	ttl := c.ttl
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	now := nowFn()
	c.mu.Lock()
	defer c.mu.Unlock()
	exp, ok := c.notFound[key]
	if !ok {
		return false
	}
	if now.After(exp) {
		delete(c.notFound, key)
		return false
	}
	return true
}

func (c *crdNotFoundCache) markAbsent(key string) {
	if c == nil || strings.TrimSpace(key) == "" {
		return
	}
	nowFn := c.now
	if nowFn == nil {
		nowFn = time.Now
	}
	ttl := c.ttl
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.notFound == nil {
		c.notFound = make(map[string]time.Time)
	}
	c.notFound[key] = nowFn().Add(ttl)
}

func startSharedControllerKubeReadInformer(ctx context.Context) {
	sharedControllerKubeReadInformer.start(ctx)
}

func (k *controllerKubeReadInformer) start(ctx context.Context) {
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
	nodeInf := factory.Core().V1().Nodes()
	podInf := factory.Core().V1().Pods()
	deploymentInf := factory.Apps().V1().Deployments()
	serviceInf := factory.Core().V1().Services()
	networkPolicyInf := factory.Networking().V1().NetworkPolicies()
	replicaSetInf := factory.Apps().V1().ReplicaSets()
	endpointSliceInf := factory.Discovery().V1().EndpointSlices()
	secretInf := factory.Core().V1().Secrets()
	statefulSetInf := factory.Apps().V1().StatefulSets()
	daemonSetInf := factory.Apps().V1().DaemonSets()

	var dynFactory dynamicinformer.DynamicSharedInformerFactory
	if dynClient, dynErr := dynamic.NewForConfig(cfg); dynErr == nil {
		dynFactory = dynamicinformer.NewDynamicSharedInformerFactory(dynClient, 10*time.Minute)
		cnpgGVR := schema.GroupVersionResource{Group: "postgresql.cnpg.io", Version: "v1", Resource: "clusters"}
		cnpgInf := dynFactory.ForResource(cnpgGVR)
		k.cnpgClusterLister = cnpgInf.Lister()
		k.cnpgClusterSynced = cnpgInf.Informer().HasSynced
	}

	k.nodeLister = nodeInf.Lister()
	k.podLister = podInf.Lister()
	k.deploymentLister = deploymentInf.Lister()
	k.serviceLister = serviceInf.Lister()
	k.networkPolicyLister = networkPolicyInf.Lister()
	k.replicaSetLister = replicaSetInf.Lister()
	k.endpointSliceLister = endpointSliceInf.Lister()
	k.secretLister = secretInf.Lister()
	k.statefulSetLister = statefulSetInf.Lister()
	k.daemonSetLister = daemonSetInf.Lister()

	k.nodeSynced = nodeInf.Informer().HasSynced
	k.podSynced = podInf.Informer().HasSynced
	k.deploymentSynced = deploymentInf.Informer().HasSynced
	k.serviceSynced = serviceInf.Informer().HasSynced
	k.networkPolicySynced = networkPolicyInf.Informer().HasSynced
	k.replicaSetSynced = replicaSetInf.Informer().HasSynced
	k.endpointSliceSynced = endpointSliceInf.Informer().HasSynced
	k.secretSynced = secretInf.Informer().HasSynced
	k.statefulSetSynced = statefulSetInf.Informer().HasSynced
	k.daemonSetSynced = daemonSetInf.Informer().HasSynced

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

func (k *controllerKubeReadInformer) podsReady() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.started && k.podSynced != nil && k.podSynced()
}

func (k *controllerKubeReadInformer) nodesReady() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.started && k.nodeSynced != nil && k.nodeSynced()
}

func (k *controllerKubeReadInformer) deploymentsReady() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.started && k.deploymentSynced != nil && k.deploymentSynced()
}

func (k *controllerKubeReadInformer) servicesReady() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.started && k.serviceSynced != nil && k.serviceSynced()
}

func (k *controllerKubeReadInformer) networkPoliciesReady() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.started && k.networkPolicySynced != nil && k.networkPolicySynced()
}

func (k *controllerKubeReadInformer) replicaSetsReady() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.started && k.replicaSetSynced != nil && k.replicaSetSynced()
}

func (k *controllerKubeReadInformer) endpointSlicesReady() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.started && k.endpointSliceSynced != nil && k.endpointSliceSynced()
}

func parseInformerSelector(raw string) (labels.Selector, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return labels.Everything(), true
	}
	sel, err := labels.Parse(trimmed)
	if err != nil {
		return nil, false
	}
	return sel, true
}

func (k *controllerKubeReadInformer) listAllPods() ([]kubePod, bool, error) {
	if !k.podsReady() {
		return nil, false, nil
	}
	k.mu.Lock()
	podLister := k.podLister
	k.mu.Unlock()
	pods, err := podLister.List(labels.Everything())
	if err != nil {
		return nil, false, err
	}
	out := make([]kubePod, 0, len(pods))
	for _, p := range pods {
		if p == nil {
			continue
		}
		out = append(out, convertCorePodToControllerPod(p))
	}
	return out, true, nil
}

func (k *controllerKubeReadInformer) listPodsBySelector(namespace, labelSelector string) ([]kubePod, bool, error) {
	if !k.podsReady() {
		return nil, false, nil
	}
	sel, ok := parseInformerSelector(labelSelector)
	if !ok {
		return nil, false, nil
	}
	k.mu.Lock()
	podLister := k.podLister
	k.mu.Unlock()
	var (
		pods []*corev1.Pod
		err  error
	)
	ns := strings.TrimSpace(namespace)
	if ns == "" {
		pods, err = podLister.List(sel)
	} else {
		pods, err = podLister.Pods(ns).List(sel)
	}
	if err != nil {
		return nil, false, err
	}
	out := make([]kubePod, 0, len(pods))
	for _, p := range pods {
		if p == nil {
			continue
		}
		out = append(out, convertCorePodToControllerPod(p))
	}
	sort.Slice(out, func(i, j int) bool {
		left := out[i]
		right := out[j]
		if !left.Metadata.CreationTimestamp.Equal(right.Metadata.CreationTimestamp) {
			return left.Metadata.CreationTimestamp.After(right.Metadata.CreationTimestamp)
		}
		return left.Metadata.Name < right.Metadata.Name
	})
	return out, true, nil
}

func (k *controllerKubeReadInformer) listNodeNames() ([]string, bool, error) {
	if !k.nodesReady() {
		return nil, false, nil
	}
	k.mu.Lock()
	nodeLister := k.nodeLister
	k.mu.Unlock()
	nodes, err := nodeLister.List(labels.Everything())
	if err != nil {
		return nil, false, err
	}
	names := make([]string, 0, len(nodes))
	for _, n := range nodes {
		if n == nil {
			continue
		}
		if name := strings.TrimSpace(n.Name); name != "" {
			names = append(names, name)
		}
	}
	return names, true, nil
}

func (k *controllerKubeReadInformer) listNodeReadyStates() (map[string]bool, bool, error) {
	if !k.nodesReady() {
		return nil, false, nil
	}
	k.mu.Lock()
	nodeLister := k.nodeLister
	k.mu.Unlock()
	nodes, err := nodeLister.List(labels.Everything())
	if err != nil {
		return nil, false, err
	}
	readyByName := make(map[string]bool, len(nodes))
	for _, n := range nodes {
		if n == nil {
			continue
		}
		name := strings.TrimSpace(n.Name)
		if name == "" {
			continue
		}
		readyByName[name] = kubeNodeReady(convertCoreNodeToControllerNode(n))
	}
	return readyByName, true, nil
}

func (k *controllerKubeReadInformer) listNodeRuntimeIDs() (map[string]string, bool, error) {
	if !k.nodesReady() {
		return nil, false, nil
	}
	k.mu.Lock()
	nodeLister := k.nodeLister
	k.mu.Unlock()
	nodes, err := nodeLister.List(labels.Everything())
	if err != nil {
		return nil, false, err
	}
	runtimeIDs := make(map[string]string, len(nodes))
	for _, n := range nodes {
		if n == nil {
			continue
		}
		name := strings.TrimSpace(n.Name)
		if name == "" {
			continue
		}
		runtimeID := strings.TrimSpace(n.Labels[runtimepkg.RuntimeIDLabelKey])
		if runtimeID == "" {
			continue
		}
		runtimeIDs[name] = runtimeID
	}
	return runtimeIDs, true, nil
}

func (k *controllerKubeReadInformer) getNode(name string) (kubeNode, bool, bool) {
	if !k.nodesReady() {
		return kubeNode{}, false, false
	}
	k.mu.Lock()
	nodeLister := k.nodeLister
	k.mu.Unlock()
	n, err := nodeLister.Get(strings.TrimSpace(name))
	if err != nil || n == nil {
		return kubeNode{}, false, true
	}
	return convertCoreNodeToControllerNode(n), true, true
}

func (k *controllerKubeReadInformer) getDeployment(namespace, name string) (kubeDeployment, bool, bool) {
	if !k.deploymentsReady() {
		return kubeDeployment{}, false, false
	}
	ns := strings.TrimSpace(namespace)
	target := strings.TrimSpace(name)
	if ns == "" || target == "" {
		return kubeDeployment{}, false, false
	}
	k.mu.Lock()
	deploymentLister := k.deploymentLister
	k.mu.Unlock()
	d, err := deploymentLister.Deployments(ns).Get(target)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return kubeDeployment{}, false, true
		}
		return kubeDeployment{}, false, false
	}
	if d == nil {
		return kubeDeployment{}, false, true
	}
	return convertAppsDeploymentToControllerDeployment(d), true, true
}

func (k *controllerKubeReadInformer) listDeploymentNamesByLabel(namespace, labelSelector string) ([]string, bool, error) {
	if !k.deploymentsReady() {
		return nil, false, nil
	}
	sel, ok := parseInformerSelector(labelSelector)
	if !ok {
		return nil, false, nil
	}
	k.mu.Lock()
	deploymentLister := k.deploymentLister
	k.mu.Unlock()
	items, err := deploymentLister.Deployments(strings.TrimSpace(namespace)).List(sel)
	if err != nil {
		return nil, false, err
	}
	names := make([]string, 0, len(items))
	for _, item := range items {
		if item == nil {
			continue
		}
		if name := strings.TrimSpace(item.Name); name != "" {
			names = append(names, name)
		}
	}
	return names, true, nil
}

func (k *controllerKubeReadInformer) listServiceNamesByLabel(namespace, labelSelector string) ([]string, bool, error) {
	if !k.servicesReady() {
		return nil, false, nil
	}
	sel, ok := parseInformerSelector(labelSelector)
	if !ok {
		return nil, false, nil
	}
	k.mu.Lock()
	serviceLister := k.serviceLister
	k.mu.Unlock()
	items, err := serviceLister.Services(strings.TrimSpace(namespace)).List(sel)
	if err != nil {
		return nil, false, err
	}
	names := make([]string, 0, len(items))
	for _, item := range items {
		if item == nil {
			continue
		}
		if name := strings.TrimSpace(item.Name); name != "" {
			names = append(names, name)
		}
	}
	return names, true, nil
}

func (k *controllerKubeReadInformer) listNetworkPolicyNamesByLabel(namespace, labelSelector string) ([]string, bool, error) {
	if !k.networkPoliciesReady() {
		return nil, false, nil
	}
	sel, ok := parseInformerSelector(labelSelector)
	if !ok {
		return nil, false, nil
	}
	k.mu.Lock()
	networkPolicyLister := k.networkPolicyLister
	k.mu.Unlock()
	items, err := networkPolicyLister.NetworkPolicies(strings.TrimSpace(namespace)).List(sel)
	if err != nil {
		return nil, false, err
	}
	names := make([]string, 0, len(items))
	for _, item := range items {
		if item == nil {
			continue
		}
		if name := strings.TrimSpace(item.Name); name != "" {
			names = append(names, name)
		}
	}
	return names, true, nil
}

func (k *controllerKubeReadInformer) listReplicaSetsBySelector(namespace, labelSelector string) ([]kubeReplicaSet, bool, error) {
	if !k.replicaSetsReady() {
		return nil, false, nil
	}
	sel, ok := parseInformerSelector(labelSelector)
	if !ok {
		return nil, false, nil
	}
	k.mu.Lock()
	replicaSetLister := k.replicaSetLister
	k.mu.Unlock()
	items, err := replicaSetLister.ReplicaSets(strings.TrimSpace(namespace)).List(sel)
	if err != nil {
		return nil, false, err
	}
	out := make([]kubeReplicaSet, 0, len(items))
	for _, item := range items {
		if item == nil {
			continue
		}
		out = append(out, convertAppsReplicaSetToControllerReplicaSet(item))
	}
	sort.Slice(out, func(i, j int) bool {
		left := out[i]
		right := out[j]
		leftRevision := kubeReplicaSetRevision(left)
		rightRevision := kubeReplicaSetRevision(right)
		if leftRevision != rightRevision {
			return leftRevision > rightRevision
		}
		if !left.Metadata.CreationTimestamp.Equal(right.Metadata.CreationTimestamp) {
			return left.Metadata.CreationTimestamp.After(right.Metadata.CreationTimestamp)
		}
		return left.Metadata.Name < right.Metadata.Name
	})
	return out, true, nil
}

func convertAppsReplicaSetToControllerReplicaSet(rs *appsv1.ReplicaSet) kubeReplicaSet {
	var out kubeReplicaSet
	out.Metadata.Name = rs.Name
	out.Metadata.Namespace = rs.Namespace
	out.Metadata.CreationTimestamp = rs.CreationTimestamp.Time
	if len(rs.Annotations) > 0 {
		out.Metadata.Annotations = cloneControllerStringMap(rs.Annotations)
	}
	if len(rs.Labels) > 0 {
		out.Metadata.Labels = cloneControllerStringMap(rs.Labels)
	}
	out.Status.Replicas = int(rs.Status.Replicas)
	out.Status.ReadyReplicas = int(rs.Status.ReadyReplicas)
	out.Status.AvailableReplicas = int(rs.Status.AvailableReplicas)
	return out
}

func convertIntOrStringToAny(val *intstr.IntOrString) any {
	if val == nil {
		return nil
	}
	if val.Type == intstr.String {
		return val.StrVal
	}
	return float64(val.IntVal)
}

func convertAppsDeploymentToControllerDeployment(d *appsv1.Deployment) kubeDeployment {
	var out kubeDeployment
	out.Metadata.UID = string(d.UID)
	out.Metadata.Name = d.Name
	out.Metadata.Namespace = d.Namespace
	out.Metadata.ResourceVersion = d.ResourceVersion
	out.Metadata.Generation = d.Generation
	if d.DeletionTimestamp != nil && !d.DeletionTimestamp.IsZero() {
		out.Metadata.DeletionTimestamp = d.DeletionTimestamp.UTC().Format(time.RFC3339)
	}
	if len(d.Annotations) > 0 {
		out.Metadata.Annotations = cloneControllerStringMap(d.Annotations)
	}
	if len(d.OwnerReferences) > 0 {
		out.Metadata.OwnerReferences = make([]runtimepkg.OwnerReference, len(d.OwnerReferences))
		for i, ref := range d.OwnerReferences {
			out.Metadata.OwnerReferences[i] = runtimepkg.OwnerReference{
				APIVersion:         ref.APIVersion,
				Kind:               ref.Kind,
				Name:               ref.Name,
				UID:                string(ref.UID),
				Controller:         ref.Controller != nil && *ref.Controller,
				BlockOwnerDeletion: ref.BlockOwnerDeletion != nil && *ref.BlockOwnerDeletion,
			}
		}
	}
	if d.Spec.Replicas != nil {
		r := int(*d.Spec.Replicas)
		out.Spec.Replicas = &r
	}
	out.Spec.Strategy.Type = string(d.Spec.Strategy.Type)
	if d.Spec.Strategy.RollingUpdate != nil {
		out.Spec.Strategy.RollingUpdate.MaxUnavailable = convertIntOrStringToAny(d.Spec.Strategy.RollingUpdate.MaxUnavailable)
		out.Spec.Strategy.RollingUpdate.MaxSurge = convertIntOrStringToAny(d.Spec.Strategy.RollingUpdate.MaxSurge)
	}
	if len(d.Spec.Template.Labels) > 0 {
		out.Spec.Template.Metadata.Labels = cloneControllerStringMap(d.Spec.Template.Labels)
	}
	if len(d.Spec.Template.Annotations) > 0 {
		out.Spec.Template.Metadata.Annotations = cloneControllerStringMap(d.Spec.Template.Annotations)
	}
	if len(d.Spec.Template.Spec.Containers) > 0 {
		out.Spec.Template.Spec.Containers = make([]kubeContainerSpec, len(d.Spec.Template.Spec.Containers))
		for i, c := range d.Spec.Template.Spec.Containers {
			out.Spec.Template.Spec.Containers[i] = convertCoreContainerToControllerContainer(c)
		}
	}
	if len(d.Spec.Template.Spec.InitContainers) > 0 {
		out.Spec.Template.Spec.InitContainers = make([]kubeContainerSpec, len(d.Spec.Template.Spec.InitContainers))
		for i, c := range d.Spec.Template.Spec.InitContainers {
			out.Spec.Template.Spec.InitContainers[i] = convertCoreContainerToControllerContainer(c)
		}
	}
	if len(d.Spec.Template.Spec.NodeSelector) > 0 {
		out.Spec.Template.Spec.NodeSelector = cloneControllerStringMap(d.Spec.Template.Spec.NodeSelector)
	}
	if d.Spec.Template.Spec.TerminationGracePeriodSeconds != nil {
		v := *d.Spec.Template.Spec.TerminationGracePeriodSeconds
		out.Spec.Template.Spec.TerminationGracePeriodSeconds = &v
	}
	if d.Spec.Template.Spec.ShareProcessNamespace != nil {
		v := *d.Spec.Template.Spec.ShareProcessNamespace
		out.Spec.Template.Spec.ShareProcessNamespace = &v
	}
	if len(d.Spec.Template.Spec.Tolerations) > 0 {
		out.Spec.Template.Spec.Tolerations = make([]runtimepkg.Toleration, len(d.Spec.Template.Spec.Tolerations))
		for i, t := range d.Spec.Template.Spec.Tolerations {
			var ts *int64
			if t.TolerationSeconds != nil {
				v := *t.TolerationSeconds
				ts = &v
			}
			out.Spec.Template.Spec.Tolerations[i] = runtimepkg.Toleration{
				Key:               t.Key,
				Operator:          string(t.Operator),
				Value:             t.Value,
				Effect:            string(t.Effect),
				TolerationSeconds: ts,
			}
		}
	}
	out.Status.ObservedGeneration = d.Status.ObservedGeneration
	out.Status.Replicas = int(d.Status.Replicas)
	out.Status.UpdatedReplicas = int(d.Status.UpdatedReplicas)
	out.Status.ReadyReplicas = int(d.Status.ReadyReplicas)
	out.Status.AvailableReplicas = int(d.Status.AvailableReplicas)
	out.Status.UnavailableReplicas = int(d.Status.UnavailableReplicas)
	if len(d.Status.Conditions) > 0 {
		out.Status.Conditions = make([]runtimepkg.ManagedAppCondition, len(d.Status.Conditions))
		for i, c := range d.Status.Conditions {
			ts := ""
			if !c.LastTransitionTime.IsZero() {
				ts = c.LastTransitionTime.UTC().Format(time.RFC3339)
			}
			out.Status.Conditions[i] = runtimepkg.ManagedAppCondition{
				Type:               string(c.Type),
				Status:             string(c.Status),
				Reason:             c.Reason,
				Message:            c.Message,
				LastTransitionTime: ts,
			}
		}
	}
	return out
}

func convertCoreNodeToControllerNode(n *corev1.Node) kubeNode {
	var out kubeNode
	out.Metadata.Name = n.Name
	out.Metadata.UID = string(n.UID)
	if len(n.Labels) > 0 {
		out.Metadata.Labels = cloneControllerStringMap(n.Labels)
	}
	out.Spec.Unschedulable = n.Spec.Unschedulable
	out.Spec.PodCIDR = n.Spec.PodCIDR
	out.Status.NodeInfo.SystemUUID = n.Status.NodeInfo.SystemUUID
	if len(n.Spec.Taints) > 0 {
		out.Spec.Taints = make([]kubeTaint, len(n.Spec.Taints))
		for i, t := range n.Spec.Taints {
			out.Spec.Taints[i] = kubeTaint{
				Key:    t.Key,
				Value:  t.Value,
				Effect: string(t.Effect),
			}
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
	if len(n.Status.Allocatable) > 0 {
		out.Status.Allocatable = make(map[string]string, len(n.Status.Allocatable))
		for k, v := range n.Status.Allocatable {
			out.Status.Allocatable[string(k)] = v.String()
		}
	}
	return out
}

func convertCorePodToControllerPod(p *corev1.Pod) kubePod {
	var out kubePod
	out.Metadata.Name = p.Name
	out.Metadata.CreationTimestamp = p.CreationTimestamp.Time
	if p.DeletionTimestamp != nil && !p.DeletionTimestamp.IsZero() {
		out.Metadata.DeletionTimestamp = p.DeletionTimestamp.UTC().Format(time.RFC3339)
	}
	if len(p.Labels) > 0 {
		out.Metadata.Labels = cloneControllerStringMap(p.Labels)
	}
	if len(p.Annotations) > 0 {
		out.Metadata.Annotations = cloneControllerStringMap(p.Annotations)
	}

	out.Spec.NodeName = p.Spec.NodeName
	out.Spec.HostNetwork = p.Spec.HostNetwork
	if p.Spec.TerminationGracePeriodSeconds != nil {
		v := *p.Spec.TerminationGracePeriodSeconds
		out.Spec.TerminationGracePeriodSeconds = &v
	}
	if len(p.Spec.Tolerations) > 0 {
		out.Spec.Tolerations = make([]runtimepkg.Toleration, len(p.Spec.Tolerations))
		for i, t := range p.Spec.Tolerations {
			var ts *int64
			if t.TolerationSeconds != nil {
				v := *t.TolerationSeconds
				ts = &v
			}
			out.Spec.Tolerations[i] = runtimepkg.Toleration{
				Key:               t.Key,
				Operator:          string(t.Operator),
				Value:             t.Value,
				Effect:            string(t.Effect),
				TolerationSeconds: ts,
			}
		}
	}
	if len(p.Spec.Volumes) > 0 {
		out.Spec.Volumes = make([]kubePodVolume, len(p.Spec.Volumes))
		for i, v := range p.Spec.Volumes {
			dst := kubePodVolume{Name: v.Name}
			if v.PersistentVolumeClaim != nil {
				dst.PersistentVolumeClaim = &kubePersistentVolumeRef{ClaimName: v.PersistentVolumeClaim.ClaimName}
			}
			out.Spec.Volumes[i] = dst
		}
	}
	if len(p.Spec.InitContainers) > 0 {
		out.Spec.InitContainers = make([]kubeContainerSpec, len(p.Spec.InitContainers))
		for i, c := range p.Spec.InitContainers {
			out.Spec.InitContainers[i] = convertCoreContainerToControllerContainer(c)
		}
	}
	if len(p.Spec.Containers) > 0 {
		out.Spec.Containers = make([]kubeContainerSpec, len(p.Spec.Containers))
		for i, c := range p.Spec.Containers {
			out.Spec.Containers[i] = convertCoreContainerToControllerContainer(c)
		}
	}

	out.Status.Phase = string(p.Status.Phase)
	out.Status.Reason = p.Status.Reason
	out.Status.Message = p.Status.Message
	if len(p.Status.Conditions) > 0 {
		out.Status.Conditions = make([]kubePodCondition, len(p.Status.Conditions))
		for i, c := range p.Status.Conditions {
			out.Status.Conditions[i] = kubePodCondition{
				Type:               string(c.Type),
				Status:             string(c.Status),
				Reason:             c.Reason,
				Message:            c.Message,
				LastTransitionTime: c.LastTransitionTime.Time,
			}
		}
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

	out.ObservedUID = strings.TrimSpace(string(p.UID))
	if len(p.OwnerReferences) > 0 {
		out.ObservedOwnerReferences = make([]kubePodOwnerReference, len(p.OwnerReferences))
		for i, ref := range p.OwnerReferences {
			out.ObservedOwnerReferences[i] = kubePodOwnerReference{
				APIVersion: ref.APIVersion,
				Kind:       ref.Kind,
				Name:       ref.Name,
				UID:        string(ref.UID),
				Controller: ref.Controller != nil && *ref.Controller,
			}
		}
	}
	if p.Status.StartTime != nil {
		out.ObservedStartTime = p.Status.StartTime.Time
	}

	resizeState := &kubeResizePod{}
	resizeState.Metadata.Namespace = p.Namespace
	resizeState.Metadata.Name = p.Name
	resizeState.Metadata.UID = string(p.UID)
	resizeState.Metadata.ResourceVersion = p.ResourceVersion
	resizeState.Metadata.Generation = p.Generation
	resizeState.Metadata.DeletionTimestamp = out.Metadata.DeletionTimestamp
	resizeState.Metadata.Labels = out.Metadata.Labels
	if len(p.OwnerReferences) > 0 {
		resizeState.Metadata.OwnerReferences = make([]kubeResizeOwnerReference, len(p.OwnerReferences))
		for i, ref := range p.OwnerReferences {
			var ctrl *bool
			if ref.Controller != nil {
				v := *ref.Controller
				ctrl = &v
			}
			resizeState.Metadata.OwnerReferences[i] = kubeResizeOwnerReference{
				APIVersion: ref.APIVersion,
				Kind:       ref.Kind,
				Name:       ref.Name,
				UID:        string(ref.UID),
				Controller: ctrl,
			}
		}
	}
	resizeState.Spec.NodeName = p.Spec.NodeName
	if p.Spec.Resources != nil {
		res := convertCoreResources(*p.Spec.Resources)
		resizeState.Spec.Resources = &res
	}
	if len(p.Spec.Containers) > 0 {
		resizeState.Spec.Containers = make([]kubeResizeContainerSpec, len(p.Spec.Containers))
		for i, c := range p.Spec.Containers {
			resizeState.Spec.Containers[i] = convertCoreResizeContainerSpec(c)
		}
	}
	if len(p.Spec.InitContainers) > 0 {
		resizeState.Spec.InitContainers = make([]kubeResizeContainerSpec, len(p.Spec.InitContainers))
		for i, c := range p.Spec.InitContainers {
			resizeState.Spec.InitContainers[i] = convertCoreResizeContainerSpec(c)
		}
	}
	resizeState.Status.ObservedGeneration = p.Status.ObservedGeneration
	resizeState.Status.Phase = string(p.Status.Phase)
	resizeState.Status.Conditions = out.Status.Conditions
	if len(p.Status.ContainerStatuses) > 0 {
		resizeState.Status.ContainerStatuses = make([]kubeResizeContainerStatus, len(p.Status.ContainerStatuses))
		for i, cs := range p.Status.ContainerStatuses {
			rcs := kubeResizeContainerStatus{
				Name:         cs.Name,
				Ready:        cs.Ready,
				RestartCount: int(cs.RestartCount),
				ContainerID:  cs.ContainerID,
			}
			if cs.Resources != nil {
				res := convertCoreResources(*cs.Resources)
				rcs.Resources = &res
			}
			if len(cs.AllocatedResources) > 0 {
				rcs.AllocatedResources = make(map[string]string, len(cs.AllocatedResources))
				for k, v := range cs.AllocatedResources {
					rcs.AllocatedResources[string(k)] = v.String()
				}
			}
			if cs.State.Running != nil && !cs.State.Running.StartedAt.IsZero() {
				rcs.State.Running = &struct {
					StartedAt string `json:"startedAt,omitempty"`
				}{StartedAt: cs.State.Running.StartedAt.UTC().Format(time.RFC3339)}
			}
			if cs.LastTerminationState.Terminated != nil {
				rcs.LastState.Terminated = &struct {
					Reason     string    `json:"reason,omitempty"`
					FinishedAt time.Time `json:"finishedAt,omitempty"`
				}{
					Reason:     cs.LastTerminationState.Terminated.Reason,
					FinishedAt: cs.LastTerminationState.Terminated.FinishedAt.Time,
				}
			}
			resizeState.Status.ContainerStatuses[i] = rcs
		}
	}
	out.ObservedResizeState = resizeState
	return out
}

func convertCoreResources(r corev1.ResourceRequirements) kubeResourceRequirements {
	var out kubeResourceRequirements
	if len(r.Requests) > 0 {
		out.Requests = make(map[string]string, len(r.Requests))
		for k, v := range r.Requests {
			out.Requests[string(k)] = v.String()
		}
	}
	if len(r.Limits) > 0 {
		out.Limits = make(map[string]string, len(r.Limits))
		for k, v := range r.Limits {
			out.Limits[string(k)] = v.String()
		}
	}
	return out
}

func convertToGenericMap(v any) map[string]any {
	raw, err := json.Marshal(v)
	if err != nil || len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil || len(out) == 0 {
		return nil
	}
	return out
}

func convertCoreContainerToControllerContainer(c corev1.Container) kubeContainerSpec {
	out := kubeContainerSpec{
		Name:      c.Name,
		Image:     c.Image,
		Resources: convertCoreResources(c.Resources),
	}
	if c.Lifecycle != nil {
		out.Lifecycle = convertToGenericMap(c.Lifecycle)
	}
	if c.RestartPolicy != nil {
		rp := string(*c.RestartPolicy)
		out.RestartPolicy = &rp
	}
	if len(c.Env) > 0 {
		out.Env = make([]kubeContainerEnvVar, len(c.Env))
		for i, e := range c.Env {
			env := kubeContainerEnvVar{Name: e.Name, Value: e.Value}
			if e.ValueFrom != nil {
				env.ValueFrom = convertToGenericMap(e.ValueFrom)
			}
			out.Env[i] = env
		}
	}
	return out
}

func convertCoreResizeContainerSpec(c corev1.Container) kubeResizeContainerSpec {
	out := kubeResizeContainerSpec{
		Name:      c.Name,
		Resources: convertCoreResources(c.Resources),
	}
	if c.RestartPolicy != nil {
		rp := string(*c.RestartPolicy)
		out.RestartPolicy = &rp
	}
	if len(c.ResizePolicy) > 0 {
		out.ResizePolicy = make([]kubeResizePolicy, len(c.ResizePolicy))
		for i, rp := range c.ResizePolicy {
			out.ResizePolicy[i] = kubeResizePolicy{
				ResourceName:  string(rp.ResourceName),
				RestartPolicy: string(rp.RestartPolicy),
			}
		}
	}
	return out
}

func convertCoreContainerStatus(cs corev1.ContainerStatus) kubeContainerStatus {
	out := kubeContainerStatus{
		ContainerID:  cs.ContainerID,
		ImageID:      cs.ImageID,
		Name:         cs.Name,
		Ready:        cs.Ready,
		RestartCount: int(cs.RestartCount),
		State:        convertCoreContainerState(cs.State),
		LastState:    convertCoreContainerState(cs.LastTerminationState),
	}
	return out
}

func convertCoreContainerState(st corev1.ContainerState) kubeRuntimeState {
	var out kubeRuntimeState
	if st.Running != nil {
		var started string
		if !st.Running.StartedAt.IsZero() {
			started = st.Running.StartedAt.UTC().Format(time.RFC3339)
		}
		out.Running = &kubeStateDetail{StartedAt: started}
	}
	if st.Waiting != nil {
		out.Waiting = &kubeStateDetail{Reason: st.Waiting.Reason, Message: st.Waiting.Message}
	}
	if st.Terminated != nil {
		var started, finished string
		if !st.Terminated.StartedAt.IsZero() {
			started = st.Terminated.StartedAt.UTC().Format(time.RFC3339)
		}
		if !st.Terminated.FinishedAt.IsZero() {
			finished = st.Terminated.FinishedAt.UTC().Format(time.RFC3339)
		}
		out.Terminated = &kubeStateDetail{
			Reason:     st.Terminated.Reason,
			Message:    st.Terminated.Message,
			ExitCode:   int(st.Terminated.ExitCode),
			StartedAt:  started,
			FinishedAt: finished,
		}
	}
	return out
}

func (k *controllerKubeReadInformer) listEndpointSlicesForService(namespace, serviceName string) ([]kubeEndpointSlice, bool, error) {
	if !k.endpointSlicesReady() {
		return nil, false, nil
	}
	serviceName = strings.TrimSpace(serviceName)
	if serviceName == "" {
		return nil, false, nil
	}
	sel := labels.SelectorFromSet(labels.Set{discoveryv1.LabelServiceName: serviceName})
	k.mu.Lock()
	lister := k.endpointSliceLister
	k.mu.Unlock()
	items, err := lister.EndpointSlices(strings.TrimSpace(namespace)).List(sel)
	if err != nil {
		return nil, false, err
	}
	out := make([]kubeEndpointSlice, 0, len(items))
	for _, item := range items {
		if item == nil {
			continue
		}
		out = append(out, convertDiscoveryEndpointSliceToControllerEndpointSlice(item))
	}
	return out, true, nil
}

func convertDiscoveryEndpointSliceToControllerEndpointSlice(slice *discoveryv1.EndpointSlice) kubeEndpointSlice {
	var out kubeEndpointSlice
	out.Metadata.Name = slice.Name
	if len(slice.Labels) > 0 {
		out.Metadata.Labels = cloneControllerStringMap(slice.Labels)
	}
	if len(slice.Endpoints) > 0 {
		out.Endpoints = make([]kubeEndpoint, len(slice.Endpoints))
		for i, ep := range slice.Endpoints {
			var dst kubeEndpoint
			if len(ep.Addresses) > 0 {
				dst.Addresses = append([]string(nil), ep.Addresses...)
			}
			if ep.Conditions.Ready != nil {
				v := *ep.Conditions.Ready
				dst.Conditions.Ready = &v
			}
			if ep.Conditions.Serving != nil {
				v := *ep.Conditions.Serving
				dst.Conditions.Serving = &v
			}
			if ep.Conditions.Terminating != nil {
				v := *ep.Conditions.Terminating
				dst.Conditions.Terminating = &v
			}
			out.Endpoints[i] = dst
		}
	}
	return out
}

func (k *controllerKubeReadInformer) secretsReady() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.started && k.secretSynced != nil && k.secretSynced()
}

func (k *controllerKubeReadInformer) cnpgClustersReady() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.started && k.cnpgClusterSynced != nil && k.cnpgClusterSynced()
}

func (k *controllerKubeReadInformer) listCanonicalDrainDeployments() ([]map[string]any, bool, error) {
	if !k.deploymentsReady() {
		return nil, false, nil
	}
	sel := labels.SelectorFromSet(labels.Set{canonicalDrainLabel: "true"})
	k.mu.Lock()
	deploymentLister := k.deploymentLister
	k.mu.Unlock()
	items, err := deploymentLister.List(sel)
	if err != nil {
		return nil, false, err
	}
	out := make([]map[string]any, 0, len(items))
	for _, d := range items {
		if d == nil {
			continue
		}
		meta := map[string]any{
			"name":      d.Name,
			"namespace": d.Namespace,
			"uid":       string(d.UID),
		}
		if len(d.Labels) > 0 {
			lbls := make(map[string]any, len(d.Labels))
			for lk, lv := range d.Labels {
				lbls[lk] = lv
			}
			meta["labels"] = lbls
		}
		if len(d.Annotations) > 0 {
			anns := make(map[string]any, len(d.Annotations))
			for ak, av := range d.Annotations {
				anns[ak] = av
			}
			meta["annotations"] = anns
		}
		out = append(out, map[string]any{"metadata": meta})
	}
	return out, true, nil
}

func (k *controllerKubeReadInformer) listSecretNamesByLabel(namespace, labelSelector string) ([]string, bool, error) {
	if !k.secretsReady() {
		return nil, false, nil
	}
	sel, ok := parseInformerSelector(labelSelector)
	if !ok {
		return nil, false, nil
	}
	k.mu.Lock()
	secretLister := k.secretLister
	k.mu.Unlock()
	items, err := secretLister.Secrets(strings.TrimSpace(namespace)).List(sel)
	if err != nil {
		return nil, false, err
	}
	names := make([]string, 0, len(items))
	for _, item := range items {
		if item == nil {
			continue
		}
		if name := strings.TrimSpace(item.Name); name != "" {
			names = append(names, name)
		}
	}
	return names, true, nil
}

func (k *controllerKubeReadInformer) listCloudNativePGClusterNamesByLabel(namespace, labelSelector string) ([]string, bool, error) {
	if !k.cnpgClustersReady() {
		return nil, false, nil
	}
	sel, ok := parseInformerSelector(labelSelector)
	if !ok {
		return nil, false, nil
	}
	k.mu.Lock()
	lister := k.cnpgClusterLister
	k.mu.Unlock()
	items, err := lister.ByNamespace(strings.TrimSpace(namespace)).List(sel)
	if err != nil {
		return nil, false, err
	}
	names := make([]string, 0, len(items))
	for _, item := range items {
		u, ok := item.(*unstructured.Unstructured)
		if !ok || u == nil {
			continue
		}
		if name := strings.TrimSpace(u.GetName()); name != "" {
			names = append(names, name)
		}
	}
	return names, true, nil
}

func (k *controllerKubeReadInformer) statefulSetsReady() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.started && k.statefulSetSynced != nil && k.statefulSetSynced()
}

func (k *controllerKubeReadInformer) daemonSetsReady() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.started && k.daemonSetSynced != nil && k.daemonSetSynced()
}

func appendPodSpecImageValues(dst []string, spec corev1.PodSpec) []string {
	for _, c := range spec.InitContainers {
		if c.Image != "" {
			dst = append(dst, c.Image)
		}
		for _, env := range c.Env {
			if env.Value != "" {
				dst = append(dst, env.Value)
			}
		}
	}
	for _, c := range spec.Containers {
		if c.Image != "" {
			dst = append(dst, c.Image)
		}
		for _, env := range c.Env {
			if env.Value != "" {
				dst = append(dst, env.Value)
			}
		}
	}
	return dst
}

// listWorkloadImageValues returns raw image and env values from all live
// workloads of the requested kind via the shared informer cache without
// converting every Kubernetes object into untyped map[string]any trees.
func (k *controllerKubeReadInformer) listWorkloadImageValues(resource string) ([]string, bool, error) {
	switch strings.TrimSpace(resource) {
	case "deployments":
		if !k.deploymentsReady() {
			return nil, false, nil
		}
		k.mu.Lock()
		lister := k.deploymentLister
		k.mu.Unlock()
		items, err := lister.List(labels.Everything())
		if err != nil {
			return nil, false, err
		}
		values := make([]string, 0, len(items)*4)
		for _, item := range items {
			if item != nil {
				values = appendPodSpecImageValues(values, item.Spec.Template.Spec)
			}
		}
		return values, true, nil
	case "statefulsets":
		if !k.statefulSetsReady() {
			return nil, false, nil
		}
		k.mu.Lock()
		lister := k.statefulSetLister
		k.mu.Unlock()
		items, err := lister.List(labels.Everything())
		if err != nil {
			return nil, false, err
		}
		values := make([]string, 0, len(items)*4)
		for _, item := range items {
			if item != nil {
				values = appendPodSpecImageValues(values, item.Spec.Template.Spec)
			}
		}
		return values, true, nil
	case "daemonsets":
		if !k.daemonSetsReady() {
			return nil, false, nil
		}
		k.mu.Lock()
		lister := k.daemonSetLister
		k.mu.Unlock()
		items, err := lister.List(labels.Everything())
		if err != nil {
			return nil, false, err
		}
		values := make([]string, 0, len(items)*4)
		for _, item := range items {
			if item != nil {
				values = appendPodSpecImageValues(values, item.Spec.Template.Spec)
			}
		}
		return values, true, nil
	default:
		return nil, false, nil
	}
}
