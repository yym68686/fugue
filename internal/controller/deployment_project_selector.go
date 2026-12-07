package controller

import (
	"context"
	"strings"

	"fugue/internal/runtime"
)

// preserveMovedProjectDeploymentSelector keeps an existing Deployment's
// immutable spec.selector.matchLabels[fugue.pro/project-id] (and matching
// Pod template label) when an app moved between projects within the same
// tenant. Kubernetes forbids mutating spec.selector in place; deleting and
// recreating a zero-downtime Deployment merely to change project metadata would
// cause unnecessary downtime, while Services already select on immutable
// app/tenant/workload labels.
//
// Only the project-id label is allowed to differ: tenant, app, owner-app,
// managed-by, workload/release role/id, and fencing epoch labels must still
// match exactly so unrelated or fenced selector changes remain rejected.
func (c *kubeClient) preserveMovedProjectDeploymentSelector(ctx context.Context, apiPath string, obj map[string]any) (bool, error) {
	if !isDeploymentObject(obj) {
		return false, nil
	}
	desiredSelector := objectStringMapValue(nestedObjectValue(obj, "spec", "selector", "matchLabels"))
	if strings.TrimSpace(desiredSelector[runtime.FugueLabelProjectID]) == "" ||
		strings.TrimSpace(desiredSelector[runtime.FugueLabelTenantID]) == "" ||
		strings.TrimSpace(desiredSelector[runtime.FugueLabelAppID]) == "" {
		return false, nil
	}
	current, found, err := c.getRawObject(ctx, apiPath)
	if err != nil || !found {
		return false, err
	}
	return preserveMovedProjectDeploymentSelectorFromLive(current, obj), nil
}

func preserveMovedProjectDeploymentSelectorFromLive(current, desired map[string]any) bool {
	if !isDeploymentObject(desired) || current == nil {
		return false
	}
	currentSelector := objectStringMapValue(nestedObjectValue(current, "spec", "selector", "matchLabels"))
	desiredSelector := objectStringMapValue(nestedObjectValue(desired, "spec", "selector", "matchLabels"))
	if len(currentSelector) == 0 || len(desiredSelector) == 0 {
		return false
	}
	liveProjectID := strings.TrimSpace(currentSelector[runtime.FugueLabelProjectID])
	desiredProjectID := strings.TrimSpace(desiredSelector[runtime.FugueLabelProjectID])
	if liveProjectID == "" || desiredProjectID == "" || liveProjectID == desiredProjectID {
		return false
	}
	if currentSelector[runtime.FugueLabelManagedBy] != runtime.FugueLabelManagedByValue ||
		desiredSelector[runtime.FugueLabelManagedBy] != runtime.FugueLabelManagedByValue {
		return false
	}
	for _, required := range []string{runtime.FugueLabelTenantID, runtime.FugueLabelAppID} {
		if strings.TrimSpace(currentSelector[required]) == "" || currentSelector[required] != desiredSelector[required] {
			return false
		}
	}
	if len(currentSelector) != len(desiredSelector) {
		return false
	}
	for key, want := range desiredSelector {
		if key == runtime.FugueLabelProjectID {
			continue
		}
		if currentSelector[key] != want {
			return false
		}
	}

	spec := objectMapField(desired, "spec")
	selector := objectMapField(spec, "selector")
	if selector == nil {
		return false
	}
	updatedSelector := make(map[string]string, len(desiredSelector))
	for key, value := range desiredSelector {
		updatedSelector[key] = value
	}
	updatedSelector[runtime.FugueLabelProjectID] = liveProjectID
	selector["matchLabels"] = updatedSelector

	templateMeta := objectMapValue(nestedObjectValue(desired, "spec", "template", "metadata"))
	if templateMeta != nil {
		templateLabels := objectStringMapValue(templateMeta["labels"])
		updatedTemplateLabels := make(map[string]string, len(templateLabels)+1)
		for key, value := range templateLabels {
			updatedTemplateLabels[key] = value
		}
		updatedTemplateLabels[runtime.FugueLabelProjectID] = liveProjectID
		templateMeta["labels"] = updatedTemplateLabels
	}
	return true
}
