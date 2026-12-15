package operationqueue

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"fugue/internal/model"
	"fugue/internal/operationqueue/policy"
)

func pendingDeployments(ops []model.Operation, lane Lane) map[string][]model.Operation {
	byApp := make(map[string][]model.Operation)
	for _, op := range ops {
		if op.Status != model.OperationStatusPending {
			continue
		}
		if policy.LaneFor(op) != lane || op.Type != model.OperationTypeDeploy {
			continue
		}
		appID := strings.TrimSpace(op.AppID)
		if appID == "" {
			continue
		}
		byApp[appID] = append(byApp[appID], op)
	}
	return byApp
}

func mergePendingOperationApps(directApps, projectApps []model.App) []model.App {
	if len(projectApps) == 0 {
		return directApps
	}

	apps := make([]model.App, 0, len(directApps)+len(projectApps))
	seen := make(map[string]struct{}, len(directApps)+len(projectApps))
	for _, group := range [][]model.App{directApps, projectApps} {
		for _, app := range group {
			appID := strings.TrimSpace(app.ID)
			if appID == "" {
				continue
			}
			if _, ok := seen[appID]; ok {
				continue
			}
			seen[appID] = struct{}{}
			apps = append(apps, app)
		}
	}
	return apps
}

func loadAppsForPendingOperationClaim(repo Repository, activeOps []model.Operation, lane Lane) ([]model.App, error) {
	deployments := pendingDeployments(activeOps, lane)
	if len(deployments) == 0 {
		return nil, nil
	}

	directApps, err := repo.ListAppsMetadataByIDs(slices.Sorted(maps.Keys(deployments)))
	if err != nil {
		return nil, fmt.Errorf("list pending deploy apps: %w", err)
	}

	return withDeploymentDependencies(repo, deployments, directApps)
}

// WithDependencyApps expands the pending deployments in the selected lane.
// Direct metadata is already scoped by the caller. Keep the same ordering
// when an app is present both directly and through a project lookup.
func WithDependencyApps(repo projectReader, activeOps []model.Operation, lane Lane, apps []model.App) ([]model.App, error) {
	return withDeploymentDependencies(repo, pendingDeployments(activeOps, lane), apps)
}

type projectReader interface {
	ListAppsMetadataByProjectIDs([]string) ([]model.App, error)
}

func withDeploymentDependencies(repo projectReader, deployments map[string][]model.Operation, apps []model.App) ([]model.App, error) {
	var directApps, other []model.App
	for _, app := range apps {
		if _, ok := deployments[app.ID]; ok {
			directApps = append(directApps, app)
		} else {
			other = append(other, app)
		}
	}
	projectIDs := make(map[string]struct{}, len(directApps))
	for _, app := range directApps {
		projectID := strings.TrimSpace(app.ProjectID)
		if projectID == "" {
			continue
		}
		for _, op := range deployments[app.ID] {
			if policy.NeedsProject(op, app) {
				projectIDs[projectID] = struct{}{}
				break
			}
		}
	}
	if len(projectIDs) == 0 {
		return apps, nil
	}

	projectApps, err := repo.ListAppsMetadataByProjectIDs(slices.Sorted(maps.Keys(projectIDs)))
	if err != nil {
		return nil, fmt.Errorf("list pending deploy project apps: %w", err)
	}
	return mergePendingOperationApps(directApps, append(projectApps, other...)), nil
}
