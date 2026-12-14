package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"fugue/internal/model"
	"fugue/internal/runtime"
)

// Replacement Pods inherit the template. Restore a raised limit before a
// request that may no longer fit under the old limit.
type appRestoreTarget struct {
	template, target appRequestResizeTarget
}

func appRestoreTargets(spec model.AppSpec) ([]appRestoreTarget, error) {
	var changes []appRestoreTarget
	r := spec.Resources
	if r == nil {
		r = &model.ResourceSpec{}
	}
	for _, v := range []struct {
		key    string
		marker *int64
		value  int64
	}{
		{appMemoryLimitDimension, spec.MemoryLimitTemplateMebibytes, r.MemoryLimitMebibytes},
		{"memory", spec.MemoryRequestTemplateMebibytes, r.MemoryMebibytes},
		{"cpu", spec.CPURequestTemplateMilliCores, r.CPUMilliCores},
	} {
		if v.marker == nil {
			continue
		}
		if *v.marker <= 0 || v.value <= 0 {
			return nil, fmt.Errorf("invalid committed %s resize target", v.key)
		}
		changes = append(changes, appRestoreTarget{appRequestResizeTarget{v.key, *v.marker}, appRequestResizeTarget{v.key, v.value}})
	}
	return changes, nil
}

func podMatchesRestoreTemplate(pod kubePod, dep kubeDeployment, app model.App, changes []appRestoreTarget) bool {
	if pod.ObservedResizeState == nil {
		return false
	}
	name := runtime.RuntimeResourceName(app.Name)
	var actualResources kubeResourceRequirements
	for _, c := range pod.Spec.Containers {
		if c.Name == name {
			actualResources = c.Resources
			break
		}
	}
	// Compare every unrelated field as usual, even between two dimensions.
	containers := append([]kubeContainerSpec(nil), dep.Spec.Template.Spec.Containers...)
	for i, c := range containers {
		if c.Name != name {
			continue
		}
		resources := cloneKubeResourceRequirements(c.Resources)
		for _, change := range changes {
			target := change.target
			before := change.template.quantity()
			actual := target.value(actualResources)
			if !resizeQuantitiesEqual(target.value(resources), before) {
				return false
			}
			if !resizeQuantitiesEqual(actual, before) && !resizeQuantitiesEqual(actual, target.quantity()) {
				return false
			}
			target.scope(resources)[target.key()] = actual
		}
		containers[i].Resources = resources
		dep.Spec.Template.Spec.Containers = containers
		return podHasDeploymentTemplateIdentity(pod, dep)
	}
	return false
}

// The active scale excludes the idle resize reconciler. Use the same
// preflight and PATCH under this claim, never queue another operation.
// Each pass observes the remaining work from the durable targets.
func (s *Service) restoreScaleResources(ctx context.Context, client *kubeClient, op model.Operation, app model.App, dep kubeDeployment, pods []kubePod, changes []appRestoreTarget, scheduling runtime.SchedulingConstraints) (bool, error) {
	if !s.Config.KubectlApply || op.Type != model.OperationTypeScale || op.AppID != app.ID || op.TenantID != app.TenantID {
		return false, fmt.Errorf("invalid scale resource restoration owner")
	}
	if aligned, reason := deploymentSchedulingReadyForRollout(dep, app.Spec, scheduling); !aligned {
		return false, &appRequestResizeWaiting{reason: reason}
	}
	if op.DesiredReplicas == nil || *op.DesiredReplicas != app.Spec.Replicas || deploymentReleaseKey(dep) == "" || deploymentPrimaryContainerImage(dep) == "" {
		return false, fmt.Errorf("invalid scale resource restoration identity")
	}
	workload := runtime.RuntimeAppResourceName(app)
	if dep.Metadata.Name != workload || dep.Metadata.UID == "" || dep.Metadata.DeletionTimestamp != "" || dep.Spec.Replicas == nil || *dep.Spec.Replicas != app.Spec.Replicas || dep.Status.ObservedGeneration < dep.Metadata.Generation {
		return false, &appRequestResizeWaiting{reason: "waiting for the scaled deployment generation"}
	}
	cohort := make([]kubeResizePod, 0, len(pods))
	for _, p := range pods {
		if label := p.Metadata.Labels[runtime.FugueLabelAppWorkload]; label != "" && label != workload {
			continue
		}
		if !podMatchesRestoreTemplate(p, dep, app, changes) {
			return false, &appRequestResizeWaiting{reason: "waiting for scaled Pods to match the release and verified resources"}
		}
		for _, condition := range p.Status.Conditions {
			if condition.Type == "PodResizePending" && condition.Status == "True" && strings.EqualFold(condition.Reason, "Infeasible") {
				return false, fmt.Errorf("Pod %s cannot restore its verified resources: %s", p.Metadata.Name, condition.Reason)
			}
		}
		cohort = append(cohort, *p.ObservedResizeState)
	}
	for _, change := range changes {
		target := change.target
		plan, needed, err := s.planServingAppResize(ctx, client, app, target, workload, dep, cohort)
		if err != nil {
			return false, err
		}
		if !needed {
			// The kubelet may still be applying an accepted change. In particular
			// never submit another dimension over an outstanding allocation.
			for _, pod := range cohort {
				if pod.Status.Phase == "Pending" {
					continue
				}
				ob, err := observeAppRequestResizePod(pod, runtime.RuntimeResourceName(app.Name))
				if err != nil {
					return false, err
				}
				if !appRequestResizeConverged(ob, target) {
					return false, &appRequestResizeWaiting{reason: "waiting for verified " + target.name() + " allocation on Pod " + pod.Metadata.Name}
				}
			}
			continue
		}
		cpuDisabled := target.Resource == "cpu" && !s.Config.AppCPURequestResizeEnabled
		memoryDisabled := target.Resource == "memory" && !s.Config.AppMemoryRequestResizeEnabled
		if cpuDisabled || memoryDisabled {
			return false, fmt.Errorf("cannot restore %s during scale: in-place resize disabled", target.name())
		}
		serving, err := appRequestResizeWorkload(ctx, client, app)
		if err != nil {
			return false, err
		}
		if serving != workload {
			return false, fmt.Errorf("scale workload differs from serving workload")
		}
		capability, err := client.inspectManagedPostgresResizeCapability(ctx, runtime.NamespaceForTenant(app.TenantID))
		if err != nil {
			return false, err
		}
		if !capability.Available() {
			return false, fmt.Errorf("scale resource restoration unavailable: %s", capability.Reason)
		}
		if target.isMemoryLimit() {
			if err := s.preflightAppMemoryLimitResize(ctx, client, op, app, plan); err != nil {
				return false, err
			}
		}
		if err := s.ensureManagedPostgresLifecycleOperationOwned(op); err != nil {
			return false, err
		}
		if err := s.recordAppRequestResizeEvidence(op, app, appCPUResizePreflight, "scale restoring verified "+target.name(), plan); err != nil {
			return false, err
		}
		if err := s.applyAppRequestResize(ctx, client, op, app, runtime.RuntimeResourceName(app.Name), plan); err != nil {
			if errors.Is(err, errKubeConflict) {
				return false, &appRequestResizeWaiting{reason: "scaled Pod changed before resize; waiting for a fresh observation"}
			}
			return false, err
		}
		return true, nil
	}
	return false, nil
}

// A lost response does not prove failure. Resume observation only when the
// same Pod accepted this value. Readiness still checks the actual allocation.
func scalePatchObserved(ctx context.Context, c *kubeClient, ns, container string, baseline appRequestResizePodBaseline, target appRequestResizeTarget) bool {
	current, found, err := c.getPodResizeState(ctx, ns, baseline.Name)
	if err != nil || !found {
		return false
	}
	ob, err := observeAppRequestResizePod(current, container)
	if err != nil || validateAppRequestResizeIdentity(ob, baseline) != nil || verifyAppMemoryLimitContainerID(current, container, baseline) != nil {
		return false
	}
	return appRequestResizeEnvelopeMatches(ob.DesiredResources, baseline.Resources, target) &&
		resizeQuantitiesEqual(target.value(ob.DesiredResources), target.quantity())
}
