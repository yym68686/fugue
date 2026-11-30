package operationqueue

import (
	"fmt"
	"path"
	"slices"
	"sort"
	"strings"
	"time"

	"fugue/internal/model"
)

const deployImageReplicationOperationRetryInterval = 30 * time.Second

// Pending dependency releases hold no runtime capacity. Bound the time
// nevertheless so an abandoned revision cannot prevent later GitHub syncs.
const gitHubDependencyWaitLimit = 90 * time.Minute

func RetryReady(op model.Operation, now time.Time) bool {
	if (!model.OperationWaitingForImageReplication(op) && !model.OperationWaitingForTrafficConfirmation(op) && !model.OperationWaitingForCanonicalHandoff(op)) || op.UpdatedAt.IsZero() {
		return true
	}
	return !now.Before(op.UpdatedAt.Add(deployImageReplicationOperationRetryInterval))
}

func pendingOperationMatchesLane(op model.Operation, lane Lane) bool {
	restoring := model.IsAppRequestResize(op.Type) && op.RequestedByType == model.ActorTypeSystem && (op.RequestedByID == "app-cpu-resize-reconcile" || op.RequestedByID == "app-memory-resize-reconcile")
	if restoring || lane == CPURequestRestore {
		return restoring && lane == CPURequestRestore
	}
	requestedByBackgroundController := operationRequestedByBackgroundController(op.RequestedByID)
	switch lane {
	case ForegroundImport:
		return op.Type == model.OperationTypeImport && !requestedByBackgroundController
	case ForegroundActivate:
		return op.Type != model.OperationTypeImport && !requestedByBackgroundController
	case GitHubSyncImport:
		return op.Type == model.OperationTypeImport && requestedByBackgroundController
	case GitHubSyncActivate:
		return op.Type != model.OperationTypeImport && requestedByBackgroundController
	default:
		return false
	}
}

func operationRequestedByBackgroundController(requestedByID string) bool {
	switch strings.TrimSpace(requestedByID) {
	case model.OperationRequestedByGitHubSyncController, model.OperationRequestedByImageTracking:
		return true
	default:
		return false
	}
}

func indexAppsForPendingOperations(apps []model.App) (map[string]model.App, map[string]map[string]model.App) {
	appsByID := make(map[string]model.App, len(apps))
	composeAppsByProject := make(map[string]map[string]model.App)
	for _, app := range apps {
		appsByID[app.ID] = app
		if app.Source == nil {
			continue
		}
		projectID := strings.TrimSpace(app.ProjectID)
		composeService := strings.TrimSpace(app.Source.ComposeService)
		if projectID == "" || composeService == "" {
			continue
		}
		projectApps := composeAppsByProject[projectID]
		if projectApps == nil {
			projectApps = make(map[string]model.App)
			composeAppsByProject[projectID] = projectApps
		}
		projectApps[composeService] = app
	}
	return appsByID, composeAppsByProject
}

func indexActiveOperationsByApp(ops []model.Operation) map[string][]model.Operation {
	grouped := make(map[string][]model.Operation)
	for _, op := range ops {
		grouped[op.AppID] = append(grouped[op.AppID], op)
	}
	return grouped
}

func pendingDeployAppIDsForLane(ops []model.Operation, lane Lane) map[string]struct{} {
	appIDs := make(map[string]struct{})
	for _, op := range ops {
		if op.Status != model.OperationStatusPending {
			continue
		}
		if !pendingOperationMatchesLane(op, lane) || op.Type != model.OperationTypeDeploy {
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

func pendingOperationReadyForClaim(
	op model.Operation,
	app model.App,
	hasApp bool,
	activeOpsByApp map[string][]model.Operation,
	composeAppsByProject map[string]map[string]model.App,
	appsByID map[string]model.App,
	now time.Time,
) (bool, string) {
	if !pendingOperationHasClaimTurn(op, activeOpsByApp[op.AppID]) {
		return false, ""
	}
	if op.Type != model.OperationTypeDeploy || !hasApp {
		return true, ""
	}

	spec := app.Spec
	if op.DesiredSpec != nil {
		spec = *op.DesiredSpec
	}
	checks := spec.ComposeRuntime
	boundGitHubTopology := checks != nil && checks.GitHubTopologyManaged
	if boundGitHubTopology && op.RequestedByID == model.OperationRequestedByGitHubSyncController {
		return pendingGitHubTopologyActivation(op, app, checks, activeOpsByApp, appsByID, now)
	}
	dependencies := composeDependenciesForOperation(op, app)
	if len(dependencies) == 0 {
		return true, ""
	}
	projectApps := composeAppsByProject[strings.TrimSpace(app.ProjectID)]
	if !boundGitHubTopology && len(projectApps) == 0 {
		return false, missingComposeDependencyMessage(op, app, strings.TrimSpace(dependencies[0]))
	}
	for _, dependency := range dependencies {
		dependency = strings.TrimSpace(dependency)
		if dependency == "" {
			continue
		}
		dependencyApp, ok := projectApps[dependency]
		if boundGitHubTopology {
			dependencyApp, ok = appsByID[checks.GitHubDependencyApps[dependency]]
			ok = ok && dependencyApp.ProjectID == app.ProjectID && dependencyApp.TenantID == app.TenantID &&
				dependencyApp.Spec.RuntimeID == spec.RuntimeID && dependencyApp.Spec.Replicas > 0
		}
		if !ok {
			return false, missingComposeDependencyMessage(op, app, dependency)
		}
		if dependencyApp.ID == app.ID {
			continue
		}
		if len(activeOpsByApp[dependencyApp.ID]) > 0 {
			return false, ""
		}
		if !strings.EqualFold(strings.TrimSpace(dependencyApp.Status.Phase), "deployed") {
			return false, unavailableComposeDependencyMessage(op, app, dependency, dependencyApp)
		}
		if checks != nil && slices.Contains(checks.HealthyServices, dependency) {
			upstreamChecks := dependencyApp.Spec.ComposeRuntime
			if upstreamChecks == nil || upstreamChecks.Readiness == nil || dependencyApp.Status.CurrentReplicas <= 0 ||
				(boundGitHubTopology && dependencyApp.Status.CurrentReleaseReadyAt == nil) {
				return false, fmt.Sprintf("compose dependency %q for service %q has no deployed healthy replica with a topology readiness check", dependency, composeServiceNameForOperation(op, app))
			}
		}
	}
	return true, ""
}

func pendingGitHubTopologyActivation(
	op model.Operation, app model.App, checks *model.AppComposeRuntime,
	active map[string][]model.Operation, apps map[string]model.App, now time.Time,
) (bool, string) {
	target := op.DesiredSource
	origin := model.AppOriginSource(app)
	repo := model.GitHubRepositoryKey(target)
	if repo == "" || target.CommitSHA == "" || repo != model.GitHubRepositoryKey(origin) ||
		!gitHubTrackedBranchMatches(origin, target) || !gitHubBuildRecipeMatches(origin, target) {
		return false, "GitHub topology release no longer matches the application's tracked source"
	}
	dependencies := make(map[string]struct{}, len(checks.GitHubDependencyApps))
	for name := range checks.GitHubDependencyApps {
		dependencies[name] = struct{}{}
	}
	for _, name := range sortedStringKeys(dependencies) {
		id := checks.GitHubDependencyApps[name]
		provider, exists := apps[id]
		source := model.AppOriginSource(provider)
		if !exists || provider.ID == app.ID || provider.ProjectID != app.ProjectID || provider.TenantID != app.TenantID ||
			model.GitHubRepositoryKey(source) != repo || !gitHubTrackedBranchMatches(source, target) || provider.Spec.Replicas <= 0 {
			return false, fmt.Sprintf("GitHub topology dependency %q no longer tracks this project and branch", name)
		}
		if op.DesiredSpec != nil && op.DesiredSpec.RuntimeID != provider.Spec.RuntimeID {
			return false, fmt.Sprintf("GitHub topology dependency %q moved to a different runtime", name)
		}
		published := model.AppBuildSource(provider)
		upstreamChecks := provider.Spec.ComposeRuntime
		serving := published != nil && model.GitHubRepositoryKey(published) == repo && gitHubTrackedBranchMatches(published, target) &&
			gitHubBuildRecipeMatches(source, published) &&
			published.CommitSHA == target.CommitSHA && published.ComposeService == name && upstreamChecks != nil &&
			upstreamChecks.GitHubTopologyManaged && provider.Status.Phase == "deployed" && provider.Status.CurrentReplicas > 0
		if serving && slices.Contains(checks.HealthyServices, name) {
			serving = upstreamChecks.Readiness != nil && provider.Status.CurrentReleaseReadyAt != nil
		}
		if !serving || len(active[id]) != 0 {
			if hasNewerGitHubActivation(op, target.CommitSHA, active[id]) {
				return false, fmt.Sprintf("GitHub topology dependency %q is already releasing a different commit", name)
			}
			if !op.CreatedAt.IsZero() && !now.Before(op.CreatedAt.Add(gitHubDependencyWaitLimit)) {
				return false, fmt.Sprintf("GitHub topology dependency %q did not become ready for commit %.12s within %s", name, target.CommitSHA, gitHubDependencyWaitLimit)
			}
			return false, ""
		}
	}
	return true, ""
}

func gitHubBuildRecipeMatches(origin, desired *model.AppSource) bool {
	return origin.BuildStrategy == "" || origin.BuildStrategy == model.AppBuildStrategyAuto ||
		(origin.BuildStrategy == desired.BuildStrategy &&
			path.Clean(origin.SourceDir) == path.Clean(desired.SourceDir) &&
			path.Clean(origin.DockerfilePath) == path.Clean(desired.DockerfilePath) &&
			path.Clean(origin.BuildContextDir) == path.Clean(desired.BuildContextDir))
}

func gitHubTrackedBranchMatches(source, target *model.AppSource) bool {
	return source != nil && (model.GitHubBranchKey(source.RepoBranch) == "" ||
		model.GitHubBranchKey(source.RepoBranch) == model.GitHubBranchKey(target.RepoBranch))
}

func hasNewerGitHubActivation(op model.Operation, commit string, active []model.Operation) bool {
	for _, other := range active {
		if other.RequestedByID == model.OperationRequestedByGitHubSyncController && other.DesiredSource != nil &&
			other.DesiredSource.CommitSHA != "" && other.DesiredSource.CommitSHA != commit &&
			other.CreatedAt.After(op.CreatedAt) {
			return true
		}
	}
	return false
}

func pendingOperationHasClaimTurn(op model.Operation, appOps []model.Operation) bool {
	for _, other := range appOps {
		if other.ID == op.ID {
			continue
		}
		if other.Status == model.OperationStatusRunning || other.Status == model.OperationStatusWaitingAgent {
			return false
		}
		if other.Status == model.OperationStatusPending && operationCreatedBefore(other, op) {
			return false
		}
	}
	return true
}

func composeDependenciesForOperation(op model.Operation, app model.App) []string {
	if op.DesiredSource != nil {
		return op.DesiredSource.ComposeDependsOn
	}
	if app.Source != nil && len(app.Source.ComposeDependsOn) > 0 {
		return app.Source.ComposeDependsOn
	}
	return nil
}

func operationCreatedBefore(left, right model.Operation) bool {
	if left.CreatedAt.Equal(right.CreatedAt) {
		return left.ID < right.ID
	}
	return left.CreatedAt.Before(right.CreatedAt)
}

func composeServiceNameForOperation(op model.Operation, app model.App) string {
	if op.DesiredSource != nil {
		if service := strings.TrimSpace(op.DesiredSource.ComposeService); service != "" {
			return service
		}
	}
	if app.Source != nil {
		if service := strings.TrimSpace(app.Source.ComposeService); service != "" {
			return service
		}
	}
	return strings.TrimSpace(app.Name)
}

func missingComposeDependencyMessage(op model.Operation, app model.App, dependency string) string {
	service := composeServiceNameForOperation(op, app)
	if service == "" {
		return fmt.Sprintf("compose dependency %q is missing from the project", dependency)
	}
	return fmt.Sprintf("compose dependency %q for service %q is missing from the project", dependency, service)
}

func unavailableComposeDependencyMessage(op model.Operation, app model.App, dependency string, dependencyApp model.App) string {
	service := composeServiceNameForOperation(op, app)
	phase := strings.TrimSpace(dependencyApp.Status.Phase)
	if phase == "" {
		phase = "unknown"
	}
	message := strings.TrimSpace(dependencyApp.Status.LastMessage)

	base := fmt.Sprintf("compose dependency %q", dependency)
	if service != "" {
		base = fmt.Sprintf("%s for service %q", base, service)
	}
	base = fmt.Sprintf("%s cannot proceed because app %q is %q", base, strings.TrimSpace(dependencyApp.Name), phase)
	if message == "" {
		return base
	}
	return fmt.Sprintf("%s: %s", base, message)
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

	projectIDs := make(map[string]struct{}, len(directApps))
	for _, app := range directApps {
		projectID := strings.TrimSpace(app.ProjectID)
		if projectID == "" {
			continue
		}
		projectIDs[projectID] = struct{}{}
	}
	if len(projectIDs) == 0 {
		return directApps, nil
	}

	projectApps, err := repo.ListAppsMetadataByProjectIDs(sortedStringKeys(projectIDs))
	if err != nil {
		return nil, fmt.Errorf("list pending deploy project apps: %w", err)
	}
	return mergePendingOperationApps(directApps, projectApps), nil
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
