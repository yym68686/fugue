package controller

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/store"
)

const appMemoryLimitDimension = "memory-limit"
const mebibyte = 1024 * 1024

func appResizeContainerStatus(pod kubeResizePod, name string) kubeResizeContainerStatus {
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == name {
			return status
		}
	}
	return kubeResizeContainerStatus{}
}

func verifyAppMemoryLimitContainerID(pod kubeResizePod, container string, baseline appRequestResizePodBaseline) error {
	if baseline.ContainerID != "" && appResizeContainerStatus(pod, container).ContainerID != baseline.ContainerID {
		return fmt.Errorf("%w: running container ID changed during memory limit resize", errAppRequestResizeDrift)
	}
	return nil
}

func appMemoryLimitOOMMatches(pod kubeResizePod, appID, container, actor string, now time.Time) bool {
	cs := appResizeContainerStatus(pod, container)
	last := cs.LastState.Terminated
	return cs.RestartCount > 0 && last != nil && last.Reason == "OOMKilled" &&
		!last.FinishedAt.IsZero() && !last.FinishedAt.After(now) && now.Sub(last.FinishedAt) <= model.AppOOMResizeLookback &&
		model.AppMemoryLimitOOMActor(appID, pod.Metadata.UID, last.FinishedAt) == actor
}

func (s *Service) preflightAppMemoryLimitResize(ctx context.Context, client *kubeClient, op model.Operation, app model.App, journal appRequestResizeJournal) error {
	target := journal.target()
	ns, container := runtime.NamespaceForTenant(app.TenantID), runtime.RuntimeResourceName(app.Name)
	restoring := op.Type == model.OperationTypeScale || op.RequestedByID == model.AppMemoryLimitRestoreActor
	currentLimit := model.EffectiveAppMemoryLimitMebibytes(app.Spec)
	current := strconv.FormatInt(currentLimit, 10) + "Mi"
	if !restoring && (!model.AppMemoryLimitAutoEnabled(app.Spec) || target.Value <= currentLimit ||
		target.Value != model.NextAutomaticAppMemoryLimitMebibytes(currentLimit)) {
		return fmt.Errorf("memory limit growth no longer matches the automatic policy")
	}
	var template string
	if p := app.Spec.MemoryLimitTemplateMebibytes; p != nil {
		template = strconv.FormatInt(*p, 10) + "Mi"
	}
	increases := make(map[string]uint64)
	matched := false
	for _, baseline := range journal.Pods {
		value := target.value(baseline.Resources)
		if !resizeQuantitiesEqual(value, current) && !resizeQuantitiesEqual(value, target.quantity()) &&
			(template == "" || !resizeQuantitiesEqual(value, template)) {
			return fmt.Errorf("Pod %s has a memory limit outside the verified template/target", baseline.Name)
		}
		if !restoring && !matched {
			pod, found, err := client.getPodResizeState(ctx, ns, baseline.Name)
			if err != nil {
				return err
			}
			matched = found && pod.Metadata.UID == baseline.UID && appMemoryLimitOOMMatches(pod, app.ID, container, op.RequestedByID, s.cpuResizeNow())
		}
		want, _ := parseResizeQuantity(target.quantity())
		before, ok := parseResizeQuantity(value)
		if !ok || before.Sign() <= 0 || before.Cmp(want) > 0 || baseline.Node == "" {
			return fmt.Errorf("missing safe limit or placement for Pod %s", baseline.Name)
		}
		if delta := want.Value() - before.Value(); delta > 0 {
			increases[baseline.Node] += uint64(delta)
		}
	}
	if !restoring && !matched {
		return fmt.Errorf("no matching recent OOM termination on the current serving app container")
	}
	for name, increase := range increases {
		if err := s.checkAppMemoryLimitHeadroom(ctx, client, name, target, increase); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) checkAppMemoryLimitHeadroom(ctx context.Context, client *kubeClient, name string, target appRequestResizeTarget, increase uint64) error {
	node, found, err := client.getNode(ctx, name)
	if err != nil {
		return err
	}
	allocatable, valid := parseResizeQuantity(node.Status.Allocatable["memory"])
	want, _ := parseResizeQuantity(target.quantity())
	if !found || !kubeNodeReady(node) || !valid || allocatable.Cmp(want) < 0 {
		return fmt.Errorf("memory limit resize requires a Ready node with adequate allocatable memory: %s", name)
	}
	healthy := false
	for _, cond := range node.Status.Conditions {
		if cond.Type == "MemoryPressure" {
			healthy = cond.Status == "False"
			break
		}
	}
	if !healthy {
		return fmt.Errorf("memory limit resize requires MemoryPressure=False on node %s", name)
	}
	stats, err := client.getNodeSummary(ctx, name)
	if err != nil {
		return err
	}
	now := s.cpuResizeNow()
	memory := stats.Node.Memory
	if memory == nil || memory.AvailableBytes == nil || memory.Time.IsZero() ||
		memory.Time.After(now.Add(5*time.Second)) || now.Sub(memory.Time) > time.Minute {
		return fmt.Errorf("fresh node memory headroom is unavailable on %s", name)
	}
	// This is a burst limit, not a reservation. Keep explicit headroom for
	// other workloads, and do not treat the API accepting a patch as capacity.
	reserve := uint64(allocatable.Value() / 10)
	if reserve < 256*mebibyte {
		reserve = 256 * mebibyte
	}
	if *memory.AvailableBytes < reserve || *memory.AvailableBytes-reserve < increase {
		return fmt.Errorf("insufficient observed memory headroom on node %s", name)
	}
	return nil
}

func (s *Service) reconcileAppMemoryLimitResizeTarget(ctx context.Context, client *kubeClient, app model.App) (bool, error) {
	if app.Spec.Replicas <= 0 || app.Spec.Resources == nil || app.Spec.MemoryLimitTemplateMebibytes == nil {
		return false, nil
	}
	target := appRequestResizeTarget{appMemoryLimitDimension, app.Spec.Resources.MemoryLimitMebibytes}
	_, fingerprint, needed, err := s.planAppRequestResize(ctx, client, app, target)
	if err != nil {
		var waiting *appRequestResizeWaiting
		if errors.As(err, &waiting) {
			if recordErr := s.recordAppCPUResizeWait(ctx, app, fingerprint, waiting.Error(), appMemoryLimitDimension); recordErr != nil {
				return false, recordErr
			}
		}
		return false, err
	}
	if !needed {
		return false, nil
	}
	admitted, err := s.admitAppCPUResizeReconcile(ctx, app, fingerprint, appMemoryLimitDimension)
	if err != nil || !admitted {
		return false, err
	}
	_, err = s.Store.CreateAppRequestResizeOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeAppMemoryLimitResize,
		RequestedByType: model.ActorTypeSystem, RequestedByID: model.AppMemoryLimitRestoreActor, DesiredSpec: &app.Spec}, app.Spec)
	if errors.Is(err, store.ErrConflict) {
		return true, nil
	}
	return err == nil, err
}
