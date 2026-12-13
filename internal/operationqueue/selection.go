package operationqueue

import (
	"fmt"

	"sort"
	"strings"

	"fugue/internal/model"
	"fugue/internal/operationqueue/policy"
)

func pendingDeployAppIDsForLane(ops []model.Operation, lane Lane) map[string]struct{} {
	appIDs := make(map[string]struct{})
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
		appIDs[appID] = struct{}{}
	}
	return appIDs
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
	deployAppIDs := pendingDeployAppIDsForLane(activeOps, lane)
	if len(deployAppIDs) == 0 {
		return nil, nil
	}

	directApps, err := repo.ListAppsMetadataByIDs(sortedStringKeys(deployAppIDs))
	if err != nil {
		return nil, fmt.Errorf("list pending deploy apps: %w", err)
	}

	return WithDependencyApps(repo, activeOps, lane, directApps)
}

// WithDependencyApps expands the pending deployments in the selected lane.
// Direct metadata is already scoped by the caller. Keep the same ordering
// when an app is present both directly and through a project lookup.
func WithDependencyApps(repo interface {
	ListAppsMetadataByProjectIDs([]string) ([]model.App, error)
}, activeOps []model.Operation, lane Lane, apps []model.App) ([]model.App, error) {
	ids := pendingDeployAppIDsForLane(activeOps, lane)
	var directApps, other []model.App
	for _, app := range apps {
		if _, ok := ids[app.ID]; ok {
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
		projectIDs[projectID] = struct{}{}
	}
	if len(projectIDs) == 0 {
		return apps, nil
	}

	projectApps, err := repo.ListAppsMetadataByProjectIDs(sortedStringKeys(projectIDs))
	if err != nil {
		return nil, fmt.Errorf("list pending deploy project apps: %w", err)
	}
	return mergePendingOperationApps(directApps, append(projectApps, other...)), nil
}

func sortedStringKeys(values map[string]struct{}) []string {
	if len(values) == 0 {
		return nil
	}
	out := make([]string, 0, len(values))
	for value := range values {
		trimmed := strings.TrimSpace(value)
		if trimmed == "" {
			continue
		}
		out = append(out, trimmed)
	}
	sort.Strings(out)
	return out
}
