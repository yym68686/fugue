package sourceimport

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"fugue/internal/model"
)

var ErrSourceTopologyNotFound = errors.New("source topology file not found")

type ComposeServiceEnvSuggestion struct {
	Env             map[string]string
	SourceKind      string
	ForceEnv        []string
	Runtime         *model.AppComposeRuntime
	DeployDependsOn []string
}

type GitHubComposeServiceEnvRequest struct {
	RepoURL                string
	RepoAuthToken          string
	Branch                 string
	CommitSHA              string
	ComposeService         string
	AppHosts               map[string]string
	AppPorts               map[string]int
	AppPublicHosts         map[string]string
	ManagedPostgresByOwner map[string]model.AppPostgresSpec
}

type UploadComposeServiceEnvRequest struct {
	ArchiveFilename        string
	ArchiveSHA256          string
	ArchiveSizeBytes       int64
	ArchiveData            []byte
	AppName                string
	ComposeService         string
	AppHosts               map[string]string
	AppPorts               map[string]int
	AppPublicHosts         map[string]string
	ManagedPostgresByOwner map[string]model.AppPostgresSpec
}

func (i *Importer) SuggestGitHubComposeServiceEnv(ctx context.Context, req GitHubComposeServiceEnvRequest) (ComposeServiceEnvSuggestion, error) {
	if strings.TrimSpace(req.ComposeService) == "" {
		return ComposeServiceEnvSuggestion{}, nil
	}
	repo, err := i.cloneGitHubRepo(ctx, req.RepoURL, req.RepoAuthToken, req.Branch, "github-compose-env-*")
	if err != nil {
		return ComposeServiceEnvSuggestion{}, err
	}
	defer releaseClonedRepo(repo)

	if commit := strings.TrimSpace(req.CommitSHA); commit != "" && !strings.EqualFold(commit, repo.CommitSHA) {
		return ComposeServiceEnvSuggestion{}, fmt.Errorf("source changed while reading configuration for the built commit")
	}
	return suggestComposeServiceEnvFromRepo(repo, req.ComposeService, req.AppHosts, req.AppPublicHosts, req.ManagedPostgresByOwner, req.AppPorts)
}

// InspectGitHubTopologyAtCommit uses the same descriptor resolution as the
// importer. A branch advancing during inspection invalidates the release plan.
func (i *Importer) InspectGitHubTopologyAtCommit(ctx context.Context, repoURL, token, branch, commit string) (NormalizedTopology, error) {
	repo, err := i.cloneGitHubRepo(ctx, repoURL, token, branch, "github-release-topology-*")
	if err != nil {
		return NormalizedTopology{}, err
	}
	defer releaseClonedRepo(repo)
	if commit == "" || commit != repo.CommitSHA {
		return NormalizedTopology{}, fmt.Errorf("source changed while reading the release topology")
	}
	return inspectImportableTopologyFromRepo(repo)
}

func (i *Importer) SuggestUploadedComposeServiceEnv(_ context.Context, req UploadComposeServiceEnvRequest) (ComposeServiceEnvSuggestion, error) {
	if strings.TrimSpace(req.ComposeService) == "" || len(req.ArchiveData) == 0 {
		return ComposeServiceEnvSuggestion{}, nil
	}
	src, err := i.extractUploadedArchive(UploadSourceImportRequest{
		UploadID:         "compose-env-sync",
		ArchiveFilename:  req.ArchiveFilename,
		ArchiveSHA256:    req.ArchiveSHA256,
		ArchiveSizeBytes: req.ArchiveSizeBytes,
		ArchiveData:      req.ArchiveData,
		AppName:          req.AppName,
	})
	if err != nil {
		return ComposeServiceEnvSuggestion{}, err
	}
	defer releaseExtractedUploadSource(src)

	return suggestComposeServiceEnvFromRepo(clonedGitHubRepo{
		RepoDir:        src.RootDir,
		DefaultAppName: src.DefaultAppName,
	}, req.ComposeService, req.AppHosts, req.AppPublicHosts, req.ManagedPostgresByOwner, req.AppPorts)
}

func suggestComposeServiceEnvFromRepo(repo clonedGitHubRepo, composeService string, appHosts, appPublicHosts map[string]string, managedPostgresByOwner map[string]model.AppPostgresSpec, appPorts map[string]int) (ComposeServiceEnvSuggestion, error) {
	topology, err := inspectImportableTopologyFromRepo(repo)
	if err != nil {
		return ComposeServiceEnvSuggestion{}, err
	}
	suggestion, err := suggestComposeServiceEnvForTopology(topology, composeService, appHosts, appPublicHosts, managedPostgresByOwner, appPorts)
	suggestion.SourceKind = topology.SourceKind
	return suggestion, err
}

func inspectImportableTopologyFromRepo(repo clonedGitHubRepo) (NormalizedTopology, error) {
	manifest, err := inspectFugueManifestFromRepo(repo)
	switch {
	case err == nil:
		return manifest.Topology(), nil
	case err != nil && !errors.Is(err, ErrFugueManifestNotFound):
		return NormalizedTopology{}, err
	}

	stack, err := inspectComposeStackFromRepo(repo)
	switch {
	case err == nil:
		return stack.Topology(), nil
	case err != nil && !errors.Is(err, ErrComposeNotFound):
		return NormalizedTopology{}, err
	default:
		return NormalizedTopology{}, ErrSourceTopologyNotFound
	}
}

func suggestComposeServiceEnvForTopology(topology NormalizedTopology, composeService string, appHosts, appPublicHosts map[string]string, managedPostgresByOwner map[string]model.AppPostgresSpec, appPorts map[string]int) (ComposeServiceEnvSuggestion, error) {
	composeService = slugifyOptional(composeService)
	if composeService == "" {
		return ComposeServiceEnvSuggestion{}, nil
	}
	plan, err := AnalyzeNormalizedTopology(topology, "")
	if err != nil {
		return ComposeServiceEnvSuggestion{}, err
	}
	deployment := TopologyDeployment{
		ServiceHosts:           appHosts,
		ServicePorts:           appPorts,
		ServicePublicHosts:     appPublicHosts,
		ManagedPostgresByOwner: managedPostgresByOwner,
	}
	env, _, err := ResolveTopologyServiceEnvironment(plan, composeService, deployment)
	if err != nil {
		return ComposeServiceEnvSuggestion{}, err
	}
	service, found := findTopologyService(plan.Deployable, composeService)
	if !found {
		return ComposeServiceEnvSuggestion{}, fmt.Errorf("service %q is no longer a deployable topology workload", composeService)
	}
	checks, err := ResolveTopologyServiceRuntime(plan, service, deployment)
	if err != nil {
		return ComposeServiceEnvSuggestion{}, err
	}
	return ComposeServiceEnvSuggestion{Env: env, ForceEnv: service.ForceEnv, Runtime: checks, DeployDependsOn: TopologyDeployDependencies(plan, composeService)}, nil
}
