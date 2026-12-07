package controller

import (
	"context"
	"strings"
	"sync"
	"time"

	runtimepkg "fugue/internal/runtime"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
)

// controllerKubeReadInformer maintains an in-cluster read-only List-Watch
// cache for Pods and Nodes so high-frequency placement and capacity checks
// (listAllPods, listNodeNames, getNode) read from memory instead of issuing
// full cluster-wide LIST /api/v1/pods calls on every managed app audit pass.
// Only clients constructed via the default in-cluster newKubeClient set
// c.shared=true; test-injected clients bypass it completely.
type controllerKubeReadInformer struct {
	mu      sync.Mutex
	started bool
	stopCh  chan struct{}
	cancel  context.CancelFunc

	nodeSynced cache.InformerSynced
	podSynced  cache.InformerSynced
	nodeLister corev1listers.NodeLister
	podLister  corev1listers.PodLister
}

var sharedControllerKubeReadInformer controllerKubeReadInformer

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

	k.nodeLister = nodeInf.Lister()
	k.podLister = podInf.Lister()
	k.nodeSynced = nodeInf.Informer().HasSynced
	k.podSynced = podInf.Informer().HasSynced

	runCtx, cancel := context.WithCancel(ctx)
	stopCh := make(chan struct{})
	k.stopCh = stopCh
	k.cancel = cancel
	k.started = true
	k.mu.Unlock()

	factory.Start(stopCh)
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

func convertCoreNodeToControllerNode(n *corev1.Node) kubeNode {
	var out kubeNode
	out.Metadata.Name = n.Name
	out.Metadata.UID = string(n.UID)
	if len(n.Labels) > 0 {
		out.Metadata.Labels = cloneControllerStringMap(n.Labels)
	}
	out.Spec.Unschedulable = n.Spec.Unschedulable
	out.Spec.PodCIDR = n.Spec.PodCIDR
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

func convertCoreContainerToControllerContainer(c corev1.Container) kubeContainerSpec {
	out := kubeContainerSpec{
		Name:      c.Name,
		Image:     c.Image,
		Resources: convertCoreResources(c.Resources),
	}
	if c.RestartPolicy != nil {
		rp := string(*c.RestartPolicy)
		out.RestartPolicy = &rp
	}
	if len(c.Env) > 0 {
		out.Env = make([]kubeContainerEnvVar, len(c.Env))
		for i, e := range c.Env {
			out.Env[i] = kubeContainerEnvVar{Name: e.Name, Value: e.Value}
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
