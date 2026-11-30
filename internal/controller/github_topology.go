package controller

import (
	"context"
	"errors"
	"fmt"
	"path"
	"reflect"
	"slices"
	"strings"

	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/sourceimport"
)

type gitHubTopologyFamily struct {
	tenant, project, repository, branch string
}

type gitHubTopologyInspection struct {
	family        gitHubTopologyFamily
	commit, token string
}

type gitHubTopologyRelease struct {
	preview      *model.AppSourceTopologyPreview
	checks       *model.AppComposeRuntime
	dependencies []string
}

func gitHubTopologyAlreadyApplied(app model.App, release gitHubTopologyRelease) bool {
	source := model.AppBuildSource(app)
	return source != nil && model.IsGitHubAppSourceType(source.Type) &&
		source.CommitSHA == release.preview.CommitSHA && source.ComposeService == release.preview.Service &&
		slices.Equal(source.ComposeDependsOn, release.dependencies) && reflect.DeepEqual(app.Spec.ComposeRuntime, release.checks)
}

func topologyFamilyOf(app model.App, source *model.AppSource, branch string) gitHubTopologyFamily {
	return gitHubTopologyFamily{app.TenantID, app.ProjectID, model.GitHubRepositoryKey(source), model.GitHubBranchKey(branch)}
}

// Only explicit Compose service identities or a unique, concrete build recipe
// are evidence of a binding. App display names and environment aren't.
func githubComposeServiceCandidates(source *model.AppSource, services []sourceimport.ComposeService) []string {
	if source == nil {
		return nil
	}
	var candidates []string
	for _, service := range services {
		if service.BuildStrategy == "" {
			continue
		}
		if explicit := strings.TrimSpace(source.ComposeService); explicit != "" {
			if explicit == service.Name {
				candidates = append(candidates, service.Name)
			}
			continue
		}
		strategy := strings.TrimSpace(source.BuildStrategy)
		matches := strategy == service.BuildStrategy && strategy != model.AppBuildStrategyAuto
		if strategy == model.AppBuildStrategyDockerfile {
			matches = matches && source.DockerfilePath != "" &&
				path.Clean(source.DockerfilePath) == path.Clean(service.DockerfilePath) &&
				path.Clean(source.BuildContextDir) == path.Clean(service.BuildContextDir)
		} else {
			matches = matches && path.Clean(source.SourceDir) == path.Clean(service.SourceDir)
		}
		if matches {
			candidates = append(candidates, service.Name)
		}
	}
	return candidates
}

func (s *Service) gitHubTopologyReleasePlans(
	ctx context.Context, app model.App, source *model.AppSource, branch, commit string,
	families map[gitHubTopologyFamily][]model.App, cache map[gitHubTopologyInspection]map[string]gitHubTopologyRelease,
) (gitHubTopologyRelease, bool) {
	family := topologyFamilyOf(app, source, branch)
	// Older sources can leave the default branch empty. Only group sources that
	// made that same selection until their branch has been resolved and saved.
	lookup := topologyFamilyOf(app, source, source.RepoBranch)
	members := families[lookup]
	managed := app.Spec.ComposeRuntime != nil && app.Spec.ComposeRuntime.GitHubTopologyManaged
	if s.inspectGitHubReleaseTopology == nil || family.repository == "" || family.project == "" ||
		(len(members) < 2 && !managed && source.ComposeService == "" && app.Spec.ComposeRuntime == nil) {
		return gitHubTopologyRelease{}, false
	}
	key := gitHubTopologyInspection{lookup, commit, source.RepoAuthToken}
	plans, cached := cache[key]
	if !cached {
		inspectCtx, cancel := context.WithTimeout(ctx, s.Config.GitHubSyncTimeout)
		defer cancel()
		topology, err := s.inspectGitHubReleaseTopology(inspectCtx, source.RepoURL, source.RepoAuthToken, branch, commit)
		switch {
		case errors.Is(err, sourceimport.ErrSourceTopologyNotFound):
			plans = make(map[string]gitHubTopologyRelease)
			for _, candidate := range members {
				if checks := candidate.Spec.ComposeRuntime; checks != nil && checks.GitHubTopologyManaged {
					plans[candidate.ID] = blockedGitHubTopology(commit, "", "The repository topology is missing. Restore it or explicitly reconfigure the app's source.")
				} else {
					plans[candidate.ID] = gitHubTopologyRelease{preview: &model.AppSourceTopologyPreview{CommitSHA: commit, Phase: "no_descriptor"}}
				}
			}
		case err != nil:
			// Inspection can fail transiently (including a branch advancing).
			// Retry on the next check and keep the currently serving release.
			plans = blockedGitHubTopologyFamily(members, commit, "Could not verify repository topology for this Git commit. Fugue will check again.")
			for _, release := range plans {
				release.preview.Phase = "retrying"
			}
			if s.Logger != nil {
				s.Logger.Printf("github topology inspection failed app=%s commit=%s: %s", app.ID, shortCommitSHA(commit), sanitizeGitHubSourceSyncError(err))
			}
		case topology.SourceKind == sourceimport.TopologySourceKindCompose:
			plan, planErr := sourceimport.AnalyzeNormalizedTopology(topology, "")
			if planErr != nil {
				plans = blockedGitHubTopologyFamily(members, commit, "Repository topology could not be applied: "+sanitizeGitHubSourceSyncError(planErr))
				break
			}
			projectApps, loadErr := s.Store.ListAppsByProjectIDs([]string{family.project})
			if loadErr != nil {
				plans = blockedGitHubTopologyFamily(members, commit, "Existing project applications could not be verified. Fugue will check again.")
				break
			}
			current := make(map[string]model.App, len(projectApps))
			for _, candidate := range projectApps {
				current[candidate.ID] = candidate
			}
			hydrated := make([]model.App, 0, len(members))
			for _, member := range members {
				candidate, ok := current[member.ID]
				candidateSource := model.AppOriginSource(candidate)
				if ok && candidateSource != nil && topologyFamilyOf(candidate, candidateSource, candidateSource.RepoBranch) == lookup {
					hydrated = append(hydrated, candidate)
				}
			}
			plans = planExistingGitHubTopology(plan, hydrated, projectApps, commit)
		default:
			plans = make(map[string]gitHubTopologyRelease)
			for _, candidate := range members {
				if checks := candidate.Spec.ComposeRuntime; checks != nil && checks.GitHubTopologyManaged {
					plans[candidate.ID] = blockedGitHubTopology(commit, "", "The repository switched topology formats. Review and explicitly reconfigure the existing applications.")
				}
			}
		}
		cache[key] = plans
	}
	release, found := plans[app.ID]
	return release, found
}

func blockedGitHubTopology(commit, service, message string) gitHubTopologyRelease {
	return gitHubTopologyRelease{preview: &model.AppSourceTopologyPreview{
		CommitSHA: commit, Phase: "needs_confirmation", Service: service, Message: message,
	}}
}

func blockedGitHubTopologyFamily(apps []model.App, commit, message string) map[string]gitHubTopologyRelease {
	plans := make(map[string]gitHubTopologyRelease, len(apps))
	for _, app := range apps {
		plans[app.ID] = blockedGitHubTopology(commit, "", message)
	}
	return plans
}

func planExistingGitHubTopology(plan sourceimport.TopologyPlan, apps, projectApps []model.App, commit string) map[string]gitHubTopologyRelease {
	results := make(map[string]gitHubTopologyRelease)
	appCandidates := make(map[string][]string)
	serviceCandidates := make(map[string][]model.App)
	services := make(map[string]sourceimport.ComposeService)
	neighbors := make(map[string][]string)
	dependencies := make(map[string][]string)
	for _, service := range plan.Deployable {
		services[service.Name] = service
		deps := sourceimport.TopologyDeployDependencies(plan, service.Name)
		dependencies[service.Name] = deps
		for _, dep := range deps {
			neighbors[service.Name] = append(neighbors[service.Name], dep)
			neighbors[dep] = append(neighbors[dep], service.Name)
		}
	}
	for _, app := range apps {
		source := model.AppOriginSource(app)
		names := githubComposeServiceCandidates(source, plan.Deployable)
		appCandidates[app.ID] = names
		for _, service := range names {
			serviceCandidates[service] = append(serviceCandidates[service], app)
		}
		if source != nil && len(names) == 0 && app.Spec.ComposeRuntime != nil &&
			(app.Spec.ComposeRuntime.GitHubTopologyManaged || source.ComposeService != "") {
			results[app.ID] = blockedGitHubTopology(commit, source.ComposeService, "The previously bound service no longer matches this repository topology.")
		}
	}
	// Runtime aliases are project-wide, including older explicit imports.
	aliasOwners := make(map[string][]string)
	for _, app := range projectApps {
		primary := runtime.RuntimeAppServiceName(app)
		aliasOwners[primary] = append(aliasOwners[primary], app.ID)
		legacy := runtime.RuntimeServiceName(app.Name)
		aliasOwners[legacy] = append(aliasOwners[legacy], app.ID)
		for _, source := range []*model.AppSource{model.AppOriginSource(app), model.AppBuildSource(app)} {
			if source != nil && source.ComposeService != "" {
				alias := runtime.ComposeServiceAliasName(app.ProjectID, source.ComposeService)
				aliasOwners[alias] = append(aliasOwners[alias], app.ID)
			}
		}
	}
	visited := make(map[string]bool)
	for _, service := range plan.Deployable {
		name := service.Name
		if visited[name] || len(serviceCandidates[name]) == 0 ||
			(len(neighbors[name]) == 0 && serviceCandidates[name][0].Spec.ComposeRuntime == nil) {
			continue
		}
		component := []string{name}
		visited[name] = true
		for i := 0; i < len(component); i++ {
			for _, adjacent := range neighbors[component[i]] {
				if !visited[adjacent] {
					visited[adjacent] = true
					component = append(component, adjacent)
				}
			}
		}
		slices.Sort(component)
		planned, err := planExistingGitHubComponent(plan, component, services, dependencies, serviceCandidates, appCandidates, aliasOwners, commit)
		if err != nil {
			for _, member := range component {
				for _, candidate := range serviceCandidates[member] {
					results[candidate.ID] = blockedGitHubTopology(commit, member, err.Error())
				}
			}
			continue
		}
		for id, release := range planned {
			if existing := results[id]; existing.preview == nil || existing.preview.Phase != "needs_confirmation" {
				results[id] = release
			}
		}
	}
	return results
}

func planExistingGitHubComponent(
	plan sourceimport.TopologyPlan, component []string, services map[string]sourceimport.ComposeService, deps map[string][]string,
	candidates map[string][]model.App, names map[string][]string, aliasOwners map[string][]string, commit string,
) (map[string]gitHubTopologyRelease, error) {
	bound := make(map[string]model.App, len(component))
	aliases := make(map[string]string, len(component))
	deployment := sourceimport.TopologyDeployment{
		ServiceHosts: map[string]string{}, ServicePorts: map[string]int{}, ManagedPostgresByOwner: map[string]model.AppPostgresSpec{},
	}
	for _, name := range component {
		apps := candidates[name]
		if len(apps) != 1 || len(names[apps[0].ID]) != 1 {
			return nil, fmt.Errorf("service %q requires an unambiguous match to one existing application", name)
		}
		app := apps[0]
		if !shouldAutoSyncGitHubApp(app) || strings.Contains(strings.ToLower(app.Status.Phase), "deleting") {
			return nil, fmt.Errorf("service %q requires an active application tracking this repository branch", name)
		}
		alias := runtime.ComposeServiceAliasName(app.ProjectID, name)
		if other := aliases[alias]; other != "" && other != app.ID {
			return nil, fmt.Errorf("service %q resolves to an alias already used by another service", name)
		}
		for _, other := range aliasOwners[alias] {
			if other != app.ID {
				return nil, fmt.Errorf("service %q resolves to an alias already used by another application", name)
			}
		}
		aliases[alias] = app.ID
		bound[name] = app
		if port := model.AppServicePort(app.Spec); port > 0 {
			deployment.ServiceHosts[name] = runtime.RuntimeAppServiceName(app)
			deployment.ServicePorts[name] = port
		}
	}
	for _, name := range component {
		for _, dep := range deps[name] {
			if bound[name].Spec.RuntimeID != bound[dep].Spec.RuntimeID {
				return nil, fmt.Errorf("services %q and %q use different runtimes and require an explicit topology review", name, dep)
			}
		}
		for _, dep := range services[name].DependsOn {
			rule := services[name].DependencyRule(dep)
			backing, isBacking := plan.ManagedBackings[dep]
			if !rule.Required || !isBacking {
				continue
			}
			if _, ok := deployment.ManagedPostgresByOwner[backing.OwnerService]; ok {
				continue
			}
			owner := bound[backing.OwnerService]
			var existing []model.AppPostgresSpec
			for _, service := range owner.BackingServices {
				if service.Type == model.BackingServiceTypePostgres && service.Spec.Postgres != nil && service.Spec.Postgres.ServiceName != "" {
					existing = append(existing, *service.Spec.Postgres)
				}
			}
			declared := 0
			for _, candidate := range plan.ManagedBackings {
				if candidate.OwnerService == backing.OwnerService {
					declared++
				}
			}
			if len(existing) != 1 || declared != 1 || bound[name].Spec.RuntimeID != owner.Spec.RuntimeID {
				return nil, fmt.Errorf("service %q requires confirmation of its existing database binding", name)
			}
			deployment.ManagedPostgresByOwner[backing.OwnerService] = existing[0]
		}
	}
	results := make(map[string]gitHubTopologyRelease, len(component))
	for _, name := range component {
		checks, err := sourceimport.ResolveTopologyServiceRuntime(plan, services[name], deployment)
		if err != nil {
			return nil, err
		}
		checks.GitHubTopologyManaged = true
		for _, dep := range checks.HealthyServices {
			if deployment.ServicePorts[dep] == 0 && services[dep].InternalPort > 0 {
				return nil, fmt.Errorf("service %q requires a service port on the existing application for %q", name, dep)
			}
		}
		refs := make(map[string]string, len(deps[name]))
		for _, dep := range deps[name] {
			refs[dep] = bound[dep].ID
		}
		if len(refs) == 0 {
			refs = nil
		}
		checks.GitHubDependencyApps = refs
		results[bound[name].ID] = gitHubTopologyRelease{
			preview: &model.AppSourceTopologyPreview{CommitSHA: commit, Phase: "ready", Service: name, DependencyApps: refs},
			checks:  checks, dependencies: deps[name],
		}
	}
	return results, nil
}
