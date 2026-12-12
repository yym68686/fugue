package backendreader

import (
	"context"
	"slices"
	"time"

	"fugue/internal/edgequality"
	"fugue/internal/frontnetwork"
	"fugue/internal/model"
	"fugue/internal/observationdiagnostics"
	"fugue/internal/passiveasn/backendproof"
	"fugue/internal/servingidentity"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/validation"
)

const frontContainer = "edge-front"

type FrontResult struct {
	Identity edgequality.PassiveFrontIdentity
	Samples  []model.EdgeNetworkSample
	Status   string
	Stats    *frontnetwork.PassiveStats
}

func (r *Reader) front(ctx context.Context, node model.EdgeNode) (selected, error) {
	services, err := r.services(ctx, "")
	if err != nil {
		return selected{}, err
	}
	service, err := servingidentity.FrontService(services, node, r.namespace)
	if err != nil {
		return selected{}, ErrSelection
	}
	nonempty := make(labels.Set, len(service.Spec.Selector))
	for key, value := range service.Spec.Selector {
		if value != "" {
			nonempty[key] = value
		}
	}
	pods, err := r.pods(ctx, metav1.ListOptions{FieldSelector: fields.OneTermEqualSelector("spec.nodeName", node.ID).String(),
		LabelSelector: labels.SelectorFromSet(nonempty).String()})
	if err != nil {
		return selected{}, err
	}
	pod, _, err := servingidentity.FrontPod(*service, pods, node)
	if err != nil {
		return selected{}, ErrSelection
	}
	return r.bind(ctx, service, pod, frontContainer, observationdiagnostics.Front)
}

func (r *Reader) ReadFront(ctx context.Context, node model.EdgeNode) (FrontResult, error) {
	if node.ID == "" || len(validation.IsDNS1123Subdomain(node.ID)) != 0 {
		return FrontResult{}, ErrSelection
	}
	before, err := r.front(ctx, node)
	if err != nil {
		return FrontResult{}, err
	}
	var batch frontnetwork.PassiveBatch
	readErr := r.read.ReadFront(ctx, before.target, &batch)
	after, err := r.front(ctx, node)
	if err != nil || !before.matches(after) {
		return FrontResult{}, ErrChanged
	}
	backend, err := before.identity()
	if err != nil {
		return FrontResult{}, err
	}
	result := FrontResult{Identity: edgequality.PassiveFrontIdentity{Backend: backend}}
	for _, c := range before.pod.Status.ContainerStatuses {
		if c.Name == frontContainer && c.State.Running != nil {
			result.Identity.ProcessStartedAt = c.State.Running.StartedAt.Time
		}
	}
	if result.Identity.ProcessStartedAt.IsZero() {
		return FrontResult{}, ErrSelection
	}
	if slices.Contains(before.service.Spec.ExternalIPs, node.PublicIPv4) {
		result.Identity.IPv4 = node.PublicIPv4
	}
	if slices.Contains(before.service.Spec.ExternalIPs, node.PublicIPv6) {
		result.Identity.IPv6 = node.PublicIPv6
	}
	if readErr != nil {
		result.Status = "batch_unavailable"
		return result, ErrDiagnostics
	}
	result.Samples, result.Status = backendproof.BindFrontBatch(batch, node, &result.Identity, time.Now().UTC())
	if result.Status == "ready" && batch.Stats != nil {
		stats := *batch.Stats
		stats.LastForwardSuccess = time.Time{}
		if r.business != nil {
			code, success, err := r.business.ObserveBusiness(ctx, node, false)
			if err == nil && code.FrontPodUID == backend.PodUID && code.ServiceUID == backend.ServiceUID && success.After(result.Identity.ProcessStartedAt) {
				stats.LastForwardSuccess = success
			}
		}
		result.Stats = &stats
	}
	return result, nil
}
