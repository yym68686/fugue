package controller

import (
	"fmt"
	"strconv"

	"fugue/internal/model"
)

// The target owns exactly one request. Old CPU journals remain readable.
type appRequestResizeTarget struct {
	Resource string
	Value    int64
}

func (t appRequestResizeTarget) isMemoryLimit() bool { return t.Resource == "memory-limit" }

func (t appRequestResizeTarget) name() string {
	if t.isMemoryLimit() {
		return "memory limit"
	}
	return t.Resource + " request"
}

func (t appRequestResizeTarget) key() string {
	if t.isMemoryLimit() {
		return "memory"
	}
	return t.Resource
}

func (t appRequestResizeTarget) scope(r kubeResourceRequirements) map[string]string {
	if t.isMemoryLimit() {
		return r.Limits
	}
	return r.Requests
}

func (t appRequestResizeTarget) value(r kubeResourceRequirements) string {
	return t.scope(r)[t.key()]
}

func (t appRequestResizeTarget) quantity() string {
	if t.key() == "memory" {
		return strconv.FormatInt(t.Value, 10) + "Mi"
	}
	return strconv.FormatInt(t.Value, 10) + "m"
}
func (t appRequestResizeTarget) requested() kubeResourceRequirements {
	if t.isMemoryLimit() {
		return kubeResourceRequirements{Limits: map[string]string{"memory": t.quantity()}}
	}
	return kubeResourceRequirements{Requests: map[string]string{t.Resource: t.quantity()}}
}
func appOperationRequestResizeTarget(op model.Operation) appRequestResizeTarget {
	if op.Type == model.OperationTypeAppMemoryLimitResize {
		return appRequestResizeTarget{"memory-limit", op.DesiredSpec.Resources.MemoryLimitMebibytes}
	}
	if op.Type == model.OperationTypeAppMemoryResize {
		return appRequestResizeTarget{"memory", op.DesiredSpec.Resources.MemoryMebibytes}
	}
	return appRequestResizeTarget{"cpu", op.DesiredSpec.Resources.CPUMilliCores}
}
func (j appRequestResizeJournal) target() appRequestResizeTarget {
	if j.MemoryLimit > 0 {
		return appRequestResizeTarget{"memory-limit", j.MemoryLimit}
	}
	if j.Memory > 0 {
		return appRequestResizeTarget{"memory", j.Memory}
	}
	return appRequestResizeTarget{"cpu", j.CPU}
}
func appRequestResizeEnvelopeMatches(current, baseline kubeResourceRequirements, target appRequestResizeTarget) bool {
	a, b := cloneKubeResourceRequirements(current), cloneKubeResourceRequirements(baseline)
	if !resizeQuantitiesEqual(target.value(a), target.value(b)) && !resizeQuantitiesEqual(target.value(a), target.quantity()) {
		return false
	}
	delete(target.scope(a), target.key())
	delete(target.scope(b), target.key())
	return appRequestResizeResourcesEqual(a, b)
}

func assessAppRequestResize(ob managedPostgresResizeObservation, target appRequestResizeTarget, pending bool) error {
	if ob.PodUID == "" || ob.ResourceVersion == "" || ob.DeletionTimestamp != "" || target.Value <= 0 || ob.PodResources != nil {
		return fmt.Errorf("request resize requires a live container-scoped Pod")
	}
	merged := cloneKubeResourceRequirements(ob.DesiredResources)
	if target.value(merged) == "" {
		return fmt.Errorf("missing %s", target.name())
	}
	if target.isMemoryLimit() {
		q, ok := parseResizeQuantity(target.value(merged))
		want, parsed := parseResizeQuantity(target.quantity())
		if !ok || !parsed || q.Sign() <= 0 || q.Cmp(want) > 0 {
			return fmt.Errorf("memory limit resize requires an existing finite limit and must not lower it")
		}
	}
	target.scope(merged)[target.key()] = target.quantity()
	if appRequestResizeGuaranteed(ob, ob.DesiredResources) != appRequestResizeGuaranteed(ob, merged) {
		return fmt.Errorf("%s resize would change Pod QoS class", target.name())
	}
	if pending {
		if ob.Phase != "Pending" {
			return fmt.Errorf("replacement Pod is not Pending")
		}
		if err := validateMergedPodResourceRequirements(merged); err != nil {
			return err
		}
		return validateManagedPostgresResizePolicy(ob.ResizePolicy, merged, ob.DesiredResources)
	}
	if ob.ActualResources == nil || ob.ContainerStartedAt == "" {
		return fmt.Errorf("actual container resources/start time not observed")
	}
	if target.isMemoryLimit() && !appResizeActualResourcesMatch(ob.DesiredResources, *ob.ActualResources) {
		return fmt.Errorf("memory limit resize requires converged resource observations")
	}
	assessment := assessManagedPostgresResize(ob, target.requested(), managedPostgresResizeSafetyOptions{AllowRequestDownscale: !target.isMemoryLimit(), AllowLimitChanges: target.isMemoryLimit()})
	if assessment.State != managedPostgresResizeStateReady && assessment.State != managedPostgresResizeStateNoop {
		return fmt.Errorf("%s resize blocked: %s (%s)", target.Resource, assessment.Reason, assessment.Message)
	}
	return nil
}

func appRequestResizeConverged(ob managedPostgresResizeObservation, target appRequestResizeTarget) bool {
	return appResizeQuantityConverged(ob, target, target.quantity())
}

func appRequestResizeQuantityConverged(ob managedPostgresResizeObservation, resourceName, quantity string) bool {
	return appResizeQuantityConverged(ob, appRequestResizeTarget{Resource: resourceName}, quantity)
}

func appResizeQuantityConverged(ob managedPostgresResizeObservation, target appRequestResizeTarget, quantity string) bool {
	if ob.ActualResources == nil || !ob.PodReady || !ob.ContainerReady || ob.Phase != "Running" || resizePendingCondition(ob.Conditions) != nil ||
		(ob.Generation > 0 && ob.ObservedGeneration < ob.Generation) ||
		!resizeQuantitiesEqual(target.value(ob.DesiredResources), quantity) || !resizeQuantitiesEqual(target.value(*ob.ActualResources), quantity) {
		return false
	}
	if allocated := ob.AllocatedResources[target.key()]; !target.isMemoryLimit() && allocated != "" && !resizeQuantitiesEqual(allocated, quantity) {
		return false
	}
	return appResizeActualResourcesMatch(ob.DesiredResources, *ob.ActualResources)
}

func appResizeActualResourcesMatch(desired, actual kubeResourceRequirements) bool {
	for _, scope := range []struct{ desired, actual map[string]string }{{desired.Requests, actual.Requests}, {desired.Limits, actual.Limits}} {
		for _, name := range []string{"cpu", "memory"} {
			if scope.desired[name] == "" && scope.actual[name] == "" {
				continue
			}
			if !resizeQuantitiesEqual(scope.desired[name], scope.actual[name]) {
				return false
			}
		}
	}
	return true
}

func assessAppRequestResizeBaseline(ob managedPostgresResizeObservation, target appRequestResizeTarget, baseline appRequestResizePodBaseline) error {
	if baseline.Workload != "" && baseline.NotReady {
		if baseline.Restarts > 0 {
			return fmt.Errorf("revision container is not ready after restarts; wait for a stable observation")
		}
		ob.PodReady, ob.ContainerReady = true, true
	}
	return assessAppRequestResize(ob, target, baseline.Pending && ob.Phase == "Pending")
}
func appRequestResizeBaselineConverged(ob managedPostgresResizeObservation, baseline appRequestResizePodBaseline, target appRequestResizeTarget) bool {
	if !target.isMemoryLimit() && baseline.Workload != "" && baseline.Pending && ob.Phase == "Pending" && ob.ContainerStartedAt == "" && ob.RestartCount == 0 {
		return ob.DeletionTimestamp == "" && resizePendingCondition(ob.Conditions) == nil && resizeQuantitiesEqual(target.value(ob.DesiredResources), target.quantity())
	}
	if baseline.Workload != "" && baseline.NotReady {
		ob.PodReady, ob.ContainerReady = true, true
	}
	return appRequestResizeConverged(ob, target)
}
func appRequestResizeOriginalConverged(ob managedPostgresResizeObservation, baseline appRequestResizePodBaseline, resourceName string) bool {
	quantity := baseline.Resources.Requests[resourceName]
	if baseline.Workload != "" && baseline.Pending && ob.Phase == "Pending" && ob.ContainerStartedAt == "" && ob.RestartCount == 0 {
		return ob.DeletionTimestamp == "" && resizePendingCondition(ob.Conditions) == nil && resizeQuantitiesEqual(ob.DesiredResources.Requests[resourceName], quantity)
	}
	if baseline.Workload != "" && baseline.NotReady {
		ob.PodReady, ob.ContainerReady = true, true
	}
	return appRequestResizeQuantityConverged(ob, resourceName, quantity)
}
