package controller

import (
	"context"
	"fmt"
	"net/http"

	"fugue/internal/controller/internal/releaseinventory"
	"fugue/internal/model"
)

func filterAbsentRetiredReleaseResources(ctx context.Context, client *kubeClient, ns string, releases []model.AppRelease) []model.AppRelease {
	presence, err := releaseinventory.ReadPresence(ctx, releaseInventoryReader{client}, ns)
	if err != nil {
		return releases
	}
	filtered := make([]model.AppRelease, 0, len(releases))
	for _, r := range releases {
		b := r.RevisionWorkload
		if r.Status == model.AppReleaseStatusRetired && b != nil && !presence.Has(b.DeploymentName, b.ServiceName) {
			continue
		}
		filtered = append(filtered, r)
	}
	return filtered
}

type releaseInventoryReader struct{ client *kubeClient }

func (r releaseInventoryReader) ListReleaseObjects(ctx context.Context, path string, full bool) ([]map[string]any, bool, error) {
	var list kubeObjectList
	if full {
		_, err := r.client.doJSON(ctx, http.MethodGet, path, nil, &list)
		return list.Items, list.Metadata.Continue != "", err
	}
	_, err := r.client.doMetadataList(ctx, path, &list)
	return list.Items, list.Metadata.Continue != "", err
}

func (r releaseInventoryReader) ReadReleaseObject(ctx context.Context, path string) (map[string]any, bool, error) {
	return r.client.getRawObject(ctx, path)
}

func captureReleaseApplicationContainers(pod map[string]any, requireReady bool, p *releaseDrainPod) error {
	statuses := map[string]map[string]any{}
	for _, c := range mapSlice(nestedObjectValue(pod, "status", "containerStatuses")) {
		name := objectStringField(c, "name")
		if name == "" || statuses[name] != nil {
			return fmt.Errorf("release container status identity is ambiguous")
		}
		statuses[name] = c
	}
	containers := mapSlice(nestedObjectValue(pod, "spec", "containers"))
	if len(statuses) != len(containers) {
		return fmt.Errorf("release container status set is incomplete")
	}
	for _, declared := range containers {
		name := objectStringField(declared, "name")
		if name == "fugue-drain-agent" {
			continue
		}
		c := statuses[name]
		id := objectStringField(c, "containerID")
		state := objectMapField(c, "state")
		if id == "" || len(state) != 1 || requireReady && (c["ready"] != true || state["running"] == nil) {
			return fmt.Errorf("release container has no stable executable identity")
		}
		kind := ""
		for _, candidate := range []string{"running", "waiting", "terminated"} {
			if state[candidate] != nil {
				kind = candidate
			}
		}
		if kind == "" {
			return fmt.Errorf("release container runtime state is unknown")
		}
		// Readiness alone is intentionally excluded. Restarts, state transitions,
		// runtime replacement and exit times invalidate the positive observation.
		p.Containers = append(p.Containers, fmt.Sprintf("%s:%s:%v:%s:%s:%s", name, id, c["restartCount"], kind,
			objectStringField(objectMapValue(state[kind]), "startedAt"), objectStringField(objectMapValue(state[kind]), "finishedAt")))
	}
	return nil
}
