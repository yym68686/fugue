package controller

import (
	"context"
	"fmt"
	"strings"
	"time"
)

const (
	managedAppSchedulingBlockGracePeriod = 30 * time.Second
	managedAppVolumeBlockGracePeriod     = 2 * time.Minute
)

type podBlockKind string

const (
	schedulingBlock podBlockKind = "scheduling"
	volumeBlock     podBlockKind = "volume attachment"
)

type podBlockKey struct {
	name, uid string
	kind      podBlockKind
}

type podBlock struct {
	podBlockKey
	detail string
}

// Each observation replaces the previous set. Only an uninterrupted block
// of the same kind on the same Pod UID can exhaust a grace period. Replica
// order and changing scheduler diagnostics have no bearing on the timer.
type rolloutPodWaits map[podBlockKey]time.Time

func (waits *rolloutPodWaits) observe(now time.Time, blocks []podBlock) (podBlock, error) {
	previous := *waits
	*waits = nil
	if len(blocks) == 0 {
		return podBlock{}, nil
	}
	current := make(rolloutPodWaits, len(blocks))
	*waits = current
	for _, block := range blocks {
		if block.uid == "" || block.name == "" || now.IsZero() {
			// Incomplete identity may explain a wait, never prove failure.
			continue
		}
		since := previous[block.podBlockKey]
		if since.IsZero() || now.Before(since) {
			since = now
		}
		current[block.podBlockKey] = since
		grace, phase := managedAppSchedulingBlockGracePeriod, "scheduling_blocked"
		if block.kind == volumeBlock {
			grace, phase = managedAppVolumeBlockGracePeriod, "pod_failure"
		}
		if now.Sub(since) >= grace {
			return block, &rolloutFailure{phase: phase, cause: fmt.Errorf("rollout %s blocked for %s: %s", block.kind, grace, block.detail)}
		}
	}
	return blocks[0], nil
}

func podSchedulingBlock(pod kubePod) (podBlock, bool) {
	if pod.Metadata.DeletionTimestamp != "" {
		return podBlock{}, false
	}
	for _, condition := range pod.Status.Conditions {
		if !strings.EqualFold(strings.TrimSpace(condition.Type), "PodScheduled") ||
			!strings.EqualFold(strings.TrimSpace(condition.Status), "False") ||
			!strings.EqualFold(strings.TrimSpace(condition.Reason), "Unschedulable") {
			continue
		}
		return podBlock{
			podBlockKey: podBlockKey{pod.Metadata.Name, pod.ObservedUID, schedulingBlock},
			detail:      summarizeManagedAppProgressLine(podSummarySubject(pod), strings.TrimSpace(condition.Reason), strings.TrimSpace(condition.Message)),
		}, true
	}
	return podBlock{}, false
}

func deploymentPodBlocks(ctx context.Context, client *kubeClient, namespace string, pods []kubePod, deployment kubeDeployment, now time.Time) []podBlock {
	var blocks []podBlock
	for _, pod := range pods {
		if !podHasDeploymentTemplateIdentity(pod, deployment) {
			continue
		}
		if block, blocked := podSchedulingBlock(pod); blocked {
			blocks = append(blocks, block)
			continue
		}
		if !podWaitingForVolumes(pod) || pod.ObservedUID == "" || pod.Spec.NodeName == "" {
			continue
		}
		events, err := client.listEventsForObject(ctx, namespace, "Pod", pod.Metadata.Name)
		if err != nil {
			// An unavailable event stream cannot prove a volume failure.
			continue
		}
		if detail := podVolumeMountFailureMessage(pod, events, now); detail != "" {
			blocks = append(blocks, podBlock{podBlockKey{pod.Metadata.Name, pod.ObservedUID, volumeBlock}, detail})
		}
	}
	return blocks
}

func podWaitingForVolumes(pod kubePod) bool {
	if !strings.EqualFold(pod.Status.Phase, "Pending") || pod.Metadata.DeletionTimestamp != "" {
		return false
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == "PodReadyToStartContainers" && condition.Status == "True" {
			return false
		}
	}
	for _, statuses := range [][]kubeContainerStatus{pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses} {
		for _, status := range statuses {
			if status.State.Running != nil || status.State.Terminated != nil || status.LastState.Terminated != nil {
				return false
			}
		}
	}
	return true
}

func podVolumeMountFailureMessage(pod kubePod, events []kubeEvent, now time.Time) string {
	if !podWaitingForVolumes(pod) || pod.ObservedUID == "" {
		return ""
	}
	// Require current pod identity and recent events. Event names and pod names
	// alone are insufficient after recreation, and historical warnings must not
	// fail a rollout that has already recovered.
	var failed, recovered time.Time
	var failure kubeEvent
	for _, event := range events {
		if event.InvolvedObject.UID != pod.ObservedUID || event.InvolvedObject.Name != pod.Metadata.Name || event.InvolvedObject.Kind != "Pod" {
			continue
		}
		at := kubeEventTime(event)
		if at.IsZero() || at.Before(pod.Metadata.CreationTimestamp) || now.Sub(at) > 5*time.Minute || at.After(now.Add(time.Minute)) {
			continue
		}
		switch event.Reason {
		case "SuccessfulAttachVolume", "SuccessfulMountVolume":
			if at.After(recovered) {
				recovered = at
			}
		case "FailedMount", "FailedAttachVolume":
			if at.After(failed) {
				failed, failure = at, event
			}
		}
	}
	if !failed.After(recovered) {
		return ""
	}
	return fmt.Sprintf("pod %s on node %s: %s: %s", pod.Metadata.Name, pod.Spec.NodeName, failure.Reason, failure.Message)
}
