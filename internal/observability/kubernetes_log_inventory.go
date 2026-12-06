package observability

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
)

const (
	logInventoryMaxPods                   = 8192
	logInventoryWatchTimeoutSeconds int64 = 90
)

// logPodInventory shares one ordered Pod watch across collection cycles.
// Never use a partial LIST, or the last snapshot of a disconnected watch.
// Only Pods allowed by the collector's namespace policy are retained.
type logPodInventory struct {
	mu        sync.RWMutex
	pods      map[string]*corev1.Pod
	available bool
	// Limit the complete receiver across all explicit namespaces without
	// letting each one allocate the old full-cluster cache budget.
	maxPods int
}

func (i *logPodInventory) capacity() int {
	if i.maxPods > 0 {
		return i.maxPods
	}
	return logInventoryMaxPods
}

func (i *logPodInventory) snapshot() ([]corev1.Pod, error) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	if !i.available {
		return nil, errors.New("Kubernetes Pod watch is not synchronized")
	}
	pods := make([]corev1.Pod, 0, len(i.pods))
	for _, pod := range i.pods {
		// The cache publishes immutable objects; collection makes local
		// copies and never modifies their nested fields.
		pods = append(pods, *pod)
	}
	return pods, nil
}

func (i *logPodInventory) setAvailable(available bool) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.available = available
}

func (i *logPodInventory) list(ctx context.Context, client coreclient.PodInterface, opts metav1.ListOptions, allowed func(*corev1.Pod) bool) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	pods := make(map[string]*corev1.Pod)
	rv := ""
	for {
		page, err := client.List(ctx, opts)
		if err != nil {
			return "", err
		}
		if page.ResourceVersion == "" || (rv != "" && page.ResourceVersion != rv) {
			return "", errors.New("inconsistent Pod inventory resource version")
		}
		rv = page.ResourceVersion
		for j := range page.Items {
			pod := &page.Items[j]
			if allowed(pod) {
				if len(pods) >= i.capacity() {
					return "", errors.New("Pod watch inventory exceeds its capacity")
				}
				pods[logInventoryKey(pod)] = compactLogInventoryPod(pod)
			}
		}
		if page.Continue == "" {
			break
		}
		if page.Continue == opts.Continue {
			return "", errors.New("Pod inventory pagination did not advance")
		}
		opts.Continue = page.Continue
	}
	i.mu.Lock()
	i.pods = pods
	i.mu.Unlock()
	return rv, nil
}

func logInventoryKey(pod *corev1.Pod) string { return pod.Namespace + "/" + pod.Name }

func compactLogInventoryPod(p *corev1.Pod) *corev1.Pod {
	// Do not keep complete Pod specs (environment, volume definitions, or
	// embedded config) in a long-lived cache. Readers only need identities,
	// labels, container names and state.
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: p.Name, Namespace: p.Namespace, UID: p.UID, Labels: make(map[string]string)},
		Spec:       corev1.PodSpec{NodeName: p.Spec.NodeName},
		Status: corev1.PodStatus{
			InitContainerStatuses:      compactLogContainerStatuses(p.Status.InitContainerStatuses),
			ContainerStatuses:          compactLogContainerStatuses(p.Status.ContainerStatuses),
			EphemeralContainerStatuses: compactLogContainerStatuses(p.Status.EphemeralContainerStatuses),
		},
	}
	for _, key := range []string{kubernetesLabelName, kubernetesLabelComponent, kubernetesLabelFugueAppID,
		kubernetesLabelFugueOwnerAppID, kubernetesLabelFugueTenantID, kubernetesLabelFugueProjectID,
		kubernetesLabelFugueRuntimeID, kubernetesLabelBackingServiceType, kubernetesLabelRolloutSubsystem} {
		if value, ok := p.Labels[key]; ok {
			pod.Labels[key] = value
		}
	}
	for _, c := range p.Spec.InitContainers {
		pod.Spec.InitContainers = append(pod.Spec.InitContainers, corev1.Container{Name: c.Name})
	}
	for _, c := range p.Spec.Containers {
		pod.Spec.Containers = append(pod.Spec.Containers, corev1.Container{Name: c.Name})
	}
	for _, c := range p.Spec.EphemeralContainers {
		pod.Spec.EphemeralContainers = append(pod.Spec.EphemeralContainers, corev1.EphemeralContainer{
			EphemeralContainerCommon: corev1.EphemeralContainerCommon{Name: c.Name},
		})
	}
	return pod
}

func compactLogContainerStatuses(in []corev1.ContainerStatus) []corev1.ContainerStatus {
	if len(in) == 0 {
		return nil
	}
	compactState := func(in corev1.ContainerState) corev1.ContainerState {
		out := corev1.ContainerState{Running: in.Running}
		if t := in.Terminated; t != nil {
			out.Terminated = &corev1.ContainerStateTerminated{ContainerID: t.ContainerID, FinishedAt: t.FinishedAt}
		}
		return out
	}
	out := make([]corev1.ContainerStatus, 0, len(in))
	for _, s := range in {
		out = append(out, corev1.ContainerStatus{
			Name: s.Name, RestartCount: s.RestartCount, ContainerID: s.ContainerID,
			State: compactState(s.State), LastTerminationState: compactState(s.LastTerminationState),
		})
	}
	return out
}

func (i *logPodInventory) consume(ctx context.Context, stream watch.Interface, allowed func(*corev1.Pod) bool) error {
	defer stream.Stop()
	defer i.setAvailable(false)
	i.setAvailable(true)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case event, ok := <-stream.ResultChan():
			if !ok {
				return nil
			}
			if event.Type == watch.Error {
				return apierrors.FromObject(event.Object)
			}
			pod, ok := event.Object.(*corev1.Pod)
			if !ok || pod.ResourceVersion == "" {
				return errors.New("invalid event from Kubernetes Pod watch")
			}
			if event.Type != watch.Bookmark {
				err := i.apply(event.Type, pod, allowed(pod))
				if err != nil {
					return err
				}
			}
		}
	}
}

func (i *logPodInventory) apply(event watch.EventType, pod *corev1.Pod, allowed bool) error {
	i.mu.Lock()
	defer i.mu.Unlock()
	key := logInventoryKey(pod)
	switch event {
	case watch.Added, watch.Modified:
		if !allowed {
			delete(i.pods, key)
			return nil
		}
		if _, found := i.pods[key]; !found && len(i.pods) >= i.capacity() {
			return errors.New("Pod watch inventory exceeds its capacity")
		}
		i.pods[key] = compactLogInventoryPod(pod)
	case watch.Deleted:
		if last := i.pods[key]; last != nil && last.UID == pod.UID {
			delete(i.pods, key)
		}
	default:
		return errors.New("unexpected event from Kubernetes Pod watch")
	}
	return nil
}

func (i *logPodInventory) run(ctx context.Context, client coreclient.PodInterface, opts metav1.ListOptions, allowed func(*corev1.Pod) bool, report func(error)) {
	delay := time.Second
	for ctx.Err() == nil {
		// Relist after a disconnect rather than blessing the previous
		// inventory while unread events are still queued for replay.
		rv, err := i.list(ctx, client, opts, allowed)
		if err == nil {
			next := opts
			next.Limit = 0
			next.ResourceVersion = rv
			next.AllowWatchBookmarks = true
			serverTimeout := logInventoryWatchTimeoutSeconds
			next.TimeoutSeconds = &serverTimeout
			bounded, cancel := context.WithTimeout(ctx, time.Duration(serverTimeout)*time.Second+5*time.Second)
			var stream watch.Interface
			started := time.Now()
			stream, err = client.Watch(bounded, next)
			if err == nil {
				err = i.consume(bounded, stream, allowed)
			}
			cancel()
			if time.Since(started) >= 10*time.Second {
				delay = time.Second
			}
		}
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			report(fmt.Errorf("Kubernetes log Pod inventory: %w", err))
		}
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return
		}
		// A successful, long-lived watch resets its own backoff; an
		// immediately closed transport is treated as a failing reconnect.
		delay = min(2*delay, 30*time.Second)
	}
}
