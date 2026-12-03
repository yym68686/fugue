package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
)

const (
	managedPostgresMainContainerName   = "postgres"
	kubeStrategicMergePatchContentType = "application/strategic-merge-patch+json"
)

type managedPostgresResizeCondition struct {
	Type    string
	Status  string
	Reason  string
	Message string
}

type kubeResizePolicy struct {
	ResourceName  string `json:"resourceName,omitempty"`
	RestartPolicy string `json:"restartPolicy,omitempty"`
}

type kubeResizeContainerSpec struct {
	Name          string                   `json:"name"`
	RestartPolicy *string                  `json:"restartPolicy,omitempty"`
	Resources     kubeResourceRequirements `json:"resources,omitempty"`
	ResizePolicy  []kubeResizePolicy       `json:"resizePolicy,omitempty"`
}

type kubeResizeOwnerReference struct {
	APIVersion string `json:"apiVersion,omitempty"`
	Kind       string `json:"kind,omitempty"`
	Name       string `json:"name,omitempty"`
	UID        string `json:"uid,omitempty"`
	Controller *bool  `json:"controller,omitempty"`
}

type kubeResizeContainerStatus struct {
	Name               string                    `json:"name"`
	Ready              bool                      `json:"ready,omitempty"`
	RestartCount       int                       `json:"restartCount,omitempty"`
	ContainerID        string                    `json:"containerID,omitempty"`
	Resources          *kubeResourceRequirements `json:"resources,omitempty"`
	AllocatedResources map[string]string         `json:"allocatedResources,omitempty"`
	State              struct {
		Running *struct {
			StartedAt string `json:"startedAt,omitempty"`
		} `json:"running,omitempty"`
	} `json:"state,omitempty"`
	LastState struct {
		Terminated *struct {
			Reason     string    `json:"reason,omitempty"`
			FinishedAt time.Time `json:"finishedAt,omitempty"`
		} `json:"terminated,omitempty"`
	} `json:"lastState,omitempty"`
}

type kubeResizePod struct {
	Metadata struct {
		Namespace         string                     `json:"namespace,omitempty"`
		Name              string                     `json:"name"`
		UID               string                     `json:"uid,omitempty"`
		ResourceVersion   string                     `json:"resourceVersion,omitempty"`
		Generation        int64                      `json:"generation,omitempty"`
		DeletionTimestamp string                     `json:"deletionTimestamp,omitempty"`
		Labels            map[string]string          `json:"labels,omitempty"`
		OwnerReferences   []kubeResizeOwnerReference `json:"ownerReferences,omitempty"`
	} `json:"metadata"`
	Spec struct {
		NodeName       string                    `json:"nodeName,omitempty"`
		Containers     []kubeResizeContainerSpec `json:"containers"`
		InitContainers []kubeResizeContainerSpec `json:"initContainers,omitempty"`
		Resources      *kubeResourceRequirements `json:"resources,omitempty"`
	} `json:"spec"`
	Status struct {
		ObservedGeneration int64                       `json:"observedGeneration,omitempty"`
		Phase              string                      `json:"phase,omitempty"`
		Conditions         []kubePodCondition          `json:"conditions,omitempty"`
		ContainerStatuses  []kubeResizeContainerStatus `json:"containerStatuses,omitempty"`
	} `json:"status"`
}

type kubeResizePodPatch struct {
	Metadata struct {
		ResourceVersion string `json:"resourceVersion"`
	} `json:"metadata"`
	Spec struct {
		Containers []kubeResizeContainerSpec `json:"containers"`
	} `json:"spec"`
}

type managedPostgresResizeObservation struct {
	Namespace          string
	PodName            string
	PodUID             string
	ResourceVersion    string
	Generation         int64
	ObservedGeneration int64
	DeletionTimestamp  string
	Labels             map[string]string
	OwnerReferences    []kubeResizeOwnerReference
	NodeName           string
	Phase              string
	PodReady           bool
	ContainerName      string
	ContainerReady     bool
	RestartCount       int
	ContainerStartedAt string
	DesiredResources   kubeResourceRequirements
	ActualResources    *kubeResourceRequirements
	AllocatedResources map[string]string
	ResizePolicy       []kubeResizePolicy
	Containers         []kubeResizeContainerSpec
	InitContainers     []kubeResizeContainerSpec
	PodResources       *kubeResourceRequirements
	Conditions         []managedPostgresResizeCondition
}

func observeManagedPostgresResize(pod kubeResizePod, containerName string) (managedPostgresResizeObservation, error) {
	containerName = strings.TrimSpace(containerName)
	if containerName == "" {
		return managedPostgresResizeObservation{}, fmt.Errorf("managed postgres resize observation requires a container name")
	}

	out := managedPostgresResizeObservation{
		Namespace:          strings.TrimSpace(pod.Metadata.Namespace),
		PodName:            strings.TrimSpace(pod.Metadata.Name),
		PodUID:             strings.TrimSpace(pod.Metadata.UID),
		ResourceVersion:    strings.TrimSpace(pod.Metadata.ResourceVersion),
		Generation:         pod.Metadata.Generation,
		ObservedGeneration: pod.Status.ObservedGeneration,
		DeletionTimestamp:  strings.TrimSpace(pod.Metadata.DeletionTimestamp),
		Labels:             cloneKubeResourceStringMap(pod.Metadata.Labels),
		OwnerReferences:    append([]kubeResizeOwnerReference(nil), pod.Metadata.OwnerReferences...),
		NodeName:           strings.TrimSpace(pod.Spec.NodeName),
		Phase:              strings.TrimSpace(pod.Status.Phase),
		ContainerName:      containerName,
		Containers:         cloneKubeResizeContainerSpecs(pod.Spec.Containers),
		InitContainers:     cloneKubeResizeContainerSpecs(pod.Spec.InitContainers),
	}
	if pod.Spec.Resources != nil {
		resources := cloneKubeResourceRequirements(*pod.Spec.Resources)
		out.PodResources = &resources
	}
	for _, condition := range pod.Status.Conditions {
		conditionType := strings.TrimSpace(condition.Type)
		if conditionType == "Ready" && strings.EqualFold(strings.TrimSpace(condition.Status), "True") {
			out.PodReady = true
		}
		if conditionType != "PodResizePending" && conditionType != "PodResizeInProgress" {
			continue
		}
		out.Conditions = append(out.Conditions, managedPostgresResizeCondition{
			Type:    conditionType,
			Status:  strings.TrimSpace(condition.Status),
			Reason:  strings.TrimSpace(condition.Reason),
			Message: strings.TrimSpace(condition.Message),
		})
	}

	foundSpec := false
	for _, container := range pod.Spec.Containers {
		if strings.TrimSpace(container.Name) != containerName {
			continue
		}
		foundSpec = true
		out.DesiredResources = cloneKubeResourceRequirements(container.Resources)
		out.ResizePolicy = append([]kubeResizePolicy(nil), container.ResizePolicy...)
		break
	}
	if !foundSpec {
		return managedPostgresResizeObservation{}, fmt.Errorf("managed postgres pod %s does not contain container %s", out.PodName, containerName)
	}

	foundStatus := false
	for _, status := range pod.Status.ContainerStatuses {
		if strings.TrimSpace(status.Name) != containerName {
			continue
		}
		foundStatus = true
		out.ContainerReady = status.Ready
		out.RestartCount = status.RestartCount
		out.AllocatedResources = cloneKubeResourceStringMap(status.AllocatedResources)
		if status.State.Running != nil {
			out.ContainerStartedAt = strings.TrimSpace(status.State.Running.StartedAt)
		}
		if status.Resources != nil {
			resources := cloneKubeResourceRequirements(*status.Resources)
			out.ActualResources = &resources
		}
		break
	}
	if !foundStatus {
		return managedPostgresResizeObservation{}, fmt.Errorf("managed postgres pod %s does not report status for container %s", out.PodName, containerName)
	}
	return out, nil
}

func cloneKubeResizeContainerSpecs(containers []kubeResizeContainerSpec) []kubeResizeContainerSpec {
	if len(containers) == 0 {
		return nil
	}
	out := make([]kubeResizeContainerSpec, 0, len(containers))
	for _, container := range containers {
		copy := container
		copy.Resources = cloneKubeResourceRequirements(container.Resources)
		copy.ResizePolicy = append([]kubeResizePolicy(nil), container.ResizePolicy...)
		if container.RestartPolicy != nil {
			restartPolicy := *container.RestartPolicy
			copy.RestartPolicy = &restartPolicy
		}
		out = append(out, copy)
	}
	return out
}

func (c *kubeClient) getPodResizeState(ctx context.Context, namespace, name string) (kubeResizePod, bool, error) {
	var pod kubeResizePod
	apiPath := "/api/v1/namespaces/" + c.effectiveNamespace(namespace) + "/pods/" + url.PathEscape(strings.TrimSpace(name))
	status, err := c.doJSON(ctx, http.MethodGet, apiPath, nil, &pod)
	if err != nil {
		if status == http.StatusNotFound {
			return kubeResizePod{}, false, nil
		}
		return kubeResizePod{}, false, err
	}
	return pod, true, nil
}

// patchPodContainerResources submits only CPU and memory resources through the
// Kubernetes Pod resize subresource. It deliberately requires the observed
// resourceVersion so a stale controller observation fails with a conflict
// instead of resizing a replacement Pod or overwriting a concurrent request.
// Callers must separately prove that the target workload and resize policy are
// eligible; this method is the narrow Kubernetes transport primitive only.
func (c *kubeClient) patchPodContainerResources(
	ctx context.Context,
	namespace, podName, podUID, resourceVersion, containerName string,
	observedResources, resources kubeResourceRequirements,
) (kubeResizePod, error) {
	namespace = strings.TrimSpace(namespace)
	podName = strings.TrimSpace(podName)
	podUID = strings.TrimSpace(podUID)
	resourceVersion = strings.TrimSpace(resourceVersion)
	containerName = strings.TrimSpace(containerName)
	if namespace == "" || podName == "" || podUID == "" || resourceVersion == "" || containerName == "" {
		return kubeResizePod{}, fmt.Errorf("pod resize requires namespace, pod name, pod UID, resource version, and container name")
	}
	if err := validatePodResizeResources(resources); err != nil {
		return kubeResizePod{}, err
	}
	mergedResources, err := mergePodResizeResources(observedResources, resources)
	if err != nil {
		return kubeResizePod{}, err
	}

	var patch kubeResizePodPatch
	patch.Metadata.ResourceVersion = resourceVersion
	patch.Spec.Containers = []kubeResizeContainerSpec{{
		Name:      containerName,
		Resources: mergedResources,
	}}
	payload, err := json.Marshal(patch)
	if err != nil {
		return kubeResizePod{}, fmt.Errorf("marshal pod resize request: %w", err)
	}
	apiPath := "/api/v1/namespaces/" + c.effectiveNamespace(namespace) + "/pods/" + url.PathEscape(podName) + "/resize"
	status, responseBody, err := c.doRaw(ctx, http.MethodPatch, apiPath, bytes.NewReader(payload), kubeStrategicMergePatchContentType)
	if err != nil {
		if status == http.StatusConflict {
			return kubeResizePod{}, fmt.Errorf("%w: %v", errKubeConflict, err)
		}
		return kubeResizePod{}, err
	}
	var pod kubeResizePod
	if err := json.Unmarshal(responseBody, &pod); err != nil {
		return kubeResizePod{}, fmt.Errorf("decode pod resize response: %w", err)
	}
	if gotUID := strings.TrimSpace(pod.Metadata.UID); gotUID == "" || gotUID != podUID {
		return kubeResizePod{}, fmt.Errorf("pod resize response changed pod identity: expected UID %s, got %s", podUID, gotUID)
	}
	return pod, nil
}

// mergePodResizeResources preserves resource dimensions that the resize caller
// does not own. In particular, a request-only resize must not accidentally
// remove an existing ephemeral-storage request or a limit. The Kubernetes
// resize subresource receives the complete resource maps for the target
// container, so replacing the maps blindly would be destructive.
func mergePodResizeResources(current, requested kubeResourceRequirements) (kubeResourceRequirements, error) {
	if err := validatePodResizeResources(requested); err != nil {
		return kubeResourceRequirements{}, err
	}
	merged := cloneKubeResourceRequirements(current)
	if merged.Requests == nil && len(requested.Requests) > 0 {
		merged.Requests = map[string]string{}
	}
	if merged.Limits == nil && len(requested.Limits) > 0 {
		merged.Limits = map[string]string{}
	}
	for name, value := range requested.Requests {
		merged.Requests[strings.TrimSpace(name)] = strings.TrimSpace(value)
	}
	for name, value := range requested.Limits {
		merged.Limits[strings.TrimSpace(name)] = strings.TrimSpace(value)
	}
	if err := validateMergedPodResourceRequirements(merged); err != nil {
		return kubeResourceRequirements{}, err
	}
	return merged, nil
}

func validateMergedPodResourceRequirements(resources kubeResourceRequirements) error {
	for field, values := range map[string]map[string]string{
		"requests": resources.Requests,
		"limits":   resources.Limits,
	} {
		for resourceName, raw := range values {
			if strings.TrimSpace(resourceName) == "" {
				return fmt.Errorf("pod resize %s contains an empty resource name", field)
			}
			quantity, err := resource.ParseQuantity(strings.TrimSpace(raw))
			if err != nil {
				return fmt.Errorf("parse pod resize %s.%s %q: %w", field, resourceName, raw, err)
			}
			if quantity.Sign() <= 0 {
				return fmt.Errorf("pod resize %s.%s must be positive", field, resourceName)
			}
		}
	}
	for _, resourceName := range []string{"cpu", "memory"} {
		request, hasRequest := parseResizeQuantity(resources.Requests[resourceName])
		limit, hasLimit := parseResizeQuantity(resources.Limits[resourceName])
		if hasRequest && hasLimit && request.Cmp(limit) > 0 {
			return fmt.Errorf("pod resize %s request must not exceed its limit", resourceName)
		}
	}
	return nil
}

func validatePodResizeResources(resources kubeResourceRequirements) error {
	if len(resources.Requests) == 0 && len(resources.Limits) == 0 {
		return fmt.Errorf("pod resize requires at least one CPU or memory request or limit")
	}
	quantities := map[string]map[string]resource.Quantity{
		"requests": {},
		"limits":   {},
	}
	for field, values := range map[string]map[string]string{
		"requests": resources.Requests,
		"limits":   resources.Limits,
	} {
		for resourceName, raw := range values {
			resourceName = strings.TrimSpace(resourceName)
			if resourceName != "cpu" && resourceName != "memory" {
				return fmt.Errorf("pod resize only supports CPU and memory, got %s.%s", field, resourceName)
			}
			quantity, err := resource.ParseQuantity(strings.TrimSpace(raw))
			if err != nil {
				return fmt.Errorf("parse pod resize %s.%s %q: %w", field, resourceName, raw, err)
			}
			if quantity.Sign() <= 0 {
				return fmt.Errorf("pod resize %s.%s must be positive", field, resourceName)
			}
			quantities[field][resourceName] = quantity
		}
	}
	for _, resourceName := range []string{"cpu", "memory"} {
		request, hasRequest := quantities["requests"][resourceName]
		limit, hasLimit := quantities["limits"][resourceName]
		if hasRequest && hasLimit && request.Cmp(limit) > 0 {
			return fmt.Errorf("pod resize %s request must not exceed its limit", resourceName)
		}
	}
	return nil
}

func cloneKubeResourceRequirements(in kubeResourceRequirements) kubeResourceRequirements {
	return kubeResourceRequirements{
		Requests: cloneKubeResourceStringMap(in.Requests),
		Limits:   cloneKubeResourceStringMap(in.Limits),
	}
}

func cloneKubeResourceStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}
