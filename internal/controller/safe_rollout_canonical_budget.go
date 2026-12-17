package controller

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"fugue/internal/drainbudget"
)

type canonicalPodBudget struct {
	version, value string
}

func canonicalBudgetForAgent(meta, agent map[string]any) *canonicalPodBudget {
	for _, mount := range mapSlice(agent["volumeMounts"]) {
		if mount["name"] == drainbudget.VolumeName && mount["mountPath"] == drainbudget.MountPath && mount["readOnly"] == true && mount["subPath"] == nil {
			return &canonicalPodBudget{version: objectStringField(meta, "resourceVersion"), value: objectStringMapValue(meta["annotations"])[drainbudget.Annotation]}
		}
	}
	return nil // Older serving templates keep the original stop policy.
}

// The observation has already established the Deployment, ReplicaSet,
// release and Pod identities. Fence that exact Pod snapshot and include
// the new version in the subsequent quiet-period proof.
func (c *kubeClient) stageCanonicalBudget(ctx context.Context, namespace, name, uid string, budget *canonicalPodBudget, deadline time.Time) error {
	if budget == nil {
		return nil
	}
	if name == "" || uid == "" || budget.version == "" || deadline.IsZero() {
		return fmt.Errorf("canonical drain budget lacks a fenced Pod or deadline")
	}
	value := drainbudget.PodBudget(uid, deadline)
	if budget.value == value {
		return nil
	}
	path := "/api/v1/namespaces/" + url.PathEscape(namespace) + "/pods/" + url.PathEscape(name)
	patch := map[string]any{"metadata": map[string]any{
		"uid": uid, "resourceVersion": budget.version,
		"annotations": map[string]string{drainbudget.Annotation: value},
	}}
	var result map[string]any
	if _, err := c.doRequest(ctx, http.MethodPatch, path, "application/merge-patch+json", patch, &result); err != nil {
		return fmt.Errorf("stage canonical drain deadline: %w", err)
	}
	meta := objectMapField(result, "metadata")
	version := objectStringField(meta, "resourceVersion")
	if objectStringField(meta, "uid") != uid || version == "" || objectStringMapValue(meta["annotations"])[drainbudget.Annotation] != value {
		return fmt.Errorf("canonical Pod deadline was not persisted")
	}
	budget.version, budget.value = version, value
	return nil
}
