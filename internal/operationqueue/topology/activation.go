// Package topology evaluates Compose dependency readiness for operation scheduling and diagnosis.
package topology

import (
	"fmt"
	"maps"
	"path"
	"slices"
	"time"

	"fugue/internal/model"
)

// GitHubDependencyWaitLimit bounds how long an abandoned revision can block
// later GitHub releases. Pending dependency releases hold no runtime capacity.
const GitHubDependencyWaitLimit = 90 * time.Minute

// BoundDependency resolves a managed Compose dependency by its saved application ID.
func BoundDependency(app model.App, spec model.AppSpec, name string, apps map[string]model.App) (model.App, bool) {
	dependency, ok := apps[spec.ComposeRuntime.GitHubDependencyApps[name]]
	return dependency, ok && dependency.ProjectID == app.ProjectID && dependency.TenantID == app.TenantID &&
		dependency.Spec.RuntimeID == spec.RuntimeID && dependency.Spec.Replicas > 0
}

// GitHubActivationBlocker returns the first blocked dependency and any
// terminal failure. If both strings are empty, the activation can proceed.
func GitHubActivationBlocker(
	op model.Operation, app model.App, checks *model.AppComposeRuntime,
	active map[string][]model.Operation, apps map[string]model.App, now time.Time,
) (string, string) {
	target := op.DesiredSource
	origin := model.AppOriginSource(app)
	repo := model.GitHubRepositoryKey(target)
	if repo == "" || target.CommitSHA == "" || repo != model.GitHubRepositoryKey(origin) ||
		!gitHubTrackedBranchMatches(origin, target) || !gitHubBuildRecipeMatches(origin, target) {
		return "", "GitHub topology release no longer matches the application's tracked source"
	}
	for _, name := range slices.Sorted(maps.Keys(checks.GitHubDependencyApps)) {
		id := checks.GitHubDependencyApps[name]
		provider, exists := apps[id]
		source := model.AppOriginSource(provider)
		if !exists || provider.ID == app.ID || provider.ProjectID != app.ProjectID || provider.TenantID != app.TenantID ||
			model.GitHubRepositoryKey(source) != repo || !gitHubTrackedBranchMatches(source, target) || provider.Spec.Replicas <= 0 {
			return name, fmt.Sprintf("GitHub topology dependency %q no longer tracks this project and branch", name)
		}
		if op.DesiredSpec != nil && op.DesiredSpec.RuntimeID != provider.Spec.RuntimeID {
			return name, fmt.Sprintf("GitHub topology dependency %q moved to a different runtime", name)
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
				return name, fmt.Sprintf("GitHub topology dependency %q is already releasing a different commit", name)
			}
			if !op.CreatedAt.IsZero() && !now.Before(op.CreatedAt.Add(GitHubDependencyWaitLimit)) {
				return name, fmt.Sprintf("GitHub topology dependency %q did not become ready for commit %.12s within %s", name, target.CommitSHA, GitHubDependencyWaitLimit)
			}
			return name, ""
		}
	}
	return "", ""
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
