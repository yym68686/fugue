package controller

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"

	"fugue/internal/buildadmission"
	"fugue/internal/controller/internal/githubsync"
	"fugue/internal/model"
	"fugue/internal/store"
)

type gitHubHeadKey struct {
	family            gitHubTopologyFamily
	sourceType, token string
}

func gitHubHeadFor(app model.App, source *model.AppSource) gitHubHeadKey {
	return gitHubHeadKey{topologyFamilyOf(app, source, source.RepoBranch), source.Type, source.RepoAuthToken}
}

func (s *Service) syncGitHubApps(ctx context.Context) error {
	apps, err := s.Store.ListAppsMetadata("", true)
	if err != nil {
		return fmt.Errorf("list apps for github sync: %w", err)
	}

	type headResult struct {
		commit, branch string
		err            error
	}
	families := make(map[gitHubTopologyFamily][]model.App)
	heads := make(map[gitHubHeadKey]headResult)
	topologies := make(map[gitHubTopologyInspection]map[string]gitHubTopologyRelease)
	for _, app := range apps {
		if source := model.AppOriginSource(app); source != nil {
			family := topologyFamilyOf(app, source, source.RepoBranch)
			if family.repository != "" {
				families[family] = append(families[family], app)
			}
		}
	}
	for _, app := range apps {
		if err := ctx.Err(); err != nil {
			return err
		}
		currentTime := s.gitHubSyncNow()
		wasOOMBlocked := app.Status.SourceSync != nil && app.Status.SourceSync.LastErrorCode == "builder_memory_not_increased"
		originSource := model.AppOriginSource(app)
		if !shouldAutoSyncGitHubApp(app) {
			continue
		}
		if !gitHubSourceSyncCheckReady(app.Status.SourceSync, currentTime) {
			continue
		}
		hasActiveOp, err := s.Store.HasActiveOperationByApp(app.TenantID, true, app.ID)
		if err != nil {
			s.Logger.Printf("github sync active operation check failed for app=%s: %v", app.ID, err)
			continue
		}
		if hasActiveOp {
			continue
		}

		key := gitHubHeadFor(app, originSource)
		head, checked := heads[key]
		if !checked || key.family.repository == "" {
			checkCtx, cancel := context.WithTimeout(ctx, s.Config.GitHubSyncTimeout)
			head.commit, head.branch, head.err = s.resolveLatestGitHubCommit(checkCtx, *originSource)
			cancel()
			heads[key] = head
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		currentTime = s.gitHubSyncNow()
		if head.err != nil {
			s.recordGitHubSourceSyncFailure(ctx, app, *originSource, head.err, currentTime)
			continue
		}
		latestCommit, resolvedBranch := strings.TrimSpace(head.commit), head.branch
		if latestCommit == "" {
			s.recordGitHubSourceSyncSuccess(ctx, app, currentTime, latestCommit)
			continue
		}
		var release gitHubTopologyRelease
		var planned bool
		if previous := app.Status.SourceSync; previous != nil && previous.Topology != nil && previous.Topology.CommitSHA == latestCommit {
			switch {
			case previous.Topology.Phase == "no_descriptor" && (app.Spec.ComposeRuntime == nil || !app.Spec.ComposeRuntime.GitHubTopologyManaged):
				release.preview = previous.Topology
			case latestCommit == originSource.CommitSHA && previous.Topology.Phase == "ready" &&
				app.Spec.ComposeRuntime != nil && app.Spec.ComposeRuntime.GitHubTopologyManaged:
				s.recordGitHubSourceSyncSuccess(ctx, app, currentTime, latestCommit)
				continue
			}
		}
		if release.preview == nil {
			release, planned = s.gitHubTopologyReleasePlans(ctx, app, originSource, resolvedBranch, latestCommit, families, topologies)
			planned = planned && release.preview.Phase != "no_descriptor"
		}
		if !s.recordGitHubSourceSyncWithTopology(ctx, app, currentTime, latestCommit, release.preview) {
			continue
		}
		if (planned && release.checks == nil) ||
			(latestCommit == strings.TrimSpace(originSource.CommitSHA) && (!planned || gitHubTopologyAlreadyApplied(app, release))) {
			continue
		}
		if build := model.AppBuildSource(app); latestCommit == originSource.CommitSHA && build != nil &&
			(model.GitHubRepositoryKey(build) != model.GitHubRepositoryKey(originSource) ||
				model.GitHubBranchKey(build.RepoBranch) != model.GitHubBranchKey(originSource.RepoBranch)) {
			// Discover the topology, but preserve an explicitly selected build
			// override until the tracked branch actually advances.
			continue
		}
		// Resolve configuration again after the remote check. Never enqueue a
		// build for a source rebind or a replica pause that happened meanwhile.
		current, loadErr := s.Store.GetAppMetadata(app.ID)
		if loadErr != nil || !shouldAutoSyncGitHubApp(current) || !reflect.DeepEqual(model.AppOriginSource(current), originSource) {
			continue
		}
		app = current
		if ctx.Err() != nil {
			return ctx.Err()
		}
		ops, err := s.Store.ListOperationsWithDesiredSourceByApp(app.TenantID, true, app.ID)
		if err != nil {
			s.Logger.Printf("github sync tracked commit lookup failed for app=%s latest_commit=%s: %v", app.ID, shortCommitSHA(latestCommit), err)
			continue
		}
		trackedCommitStates := githubsync.CollectRetryStates(ops)
		var retryBaseOperation *model.Operation
		state, found := trackedCommitStates.ForCommit(app.ID, latestCommit)
		if found {
			if strings.TrimSpace(state.LastManual.ID) != "" {
				retryBaseOperation = &state.LastManual
			}
		}
		buildSpec, buildSource := gitHubRetryInputs(app, retryBaseOperation)
		if planned {
			// Use the current service configuration when applying the topology.
			buildSpec, buildSource = gitHubRetryInputs(app, nil)
			buildSpec.ComposeRuntime = release.checks
			buildSource.ComposeService = release.preview.Service
			buildSource.ComposeDependsOn = release.dependencies
		}
		buildSource, err = queueableGitHubSource(buildSource, resolvedBranch, latestCommit)
		if err != nil {
			s.Logger.Printf("github sync invalid build source app=%s: %v", app.ID, err)
			continue
		}
		fingerprint := buildadmission.InputFingerprint(buildSource, buildSpec, s.effectiveImportBuilderPolicy(s.importBuilderMemoryCeilingBytes(app.TenantID)))
		ledger, historyErr := s.buildAdmission().ReadFailureLedger(ctx, app)
		if historyErr != nil {
			s.Logger.Printf("github sync build admission history unavailable app=%s: %v", app.ID, historyErr)
			continue
		}
		reuseFingerprint := importBuildReuseFingerprint(buildSource, buildSpec, s.effectiveImportBuilderPolicy(s.importBuilderMemoryCeilingBytes(app.TenantID)))
		reusable, reuseErr := s.reusableGitHubBuild(ctx, app, reuseFingerprint)
		if reuseErr != nil {
			s.recordGitHubReleaseDecision(ctx, app, latestCommit, fingerprint, "blocked_artifact_verification", state, len(ops))
			s.Logger.Printf("github release saved artifact verification failed app=%s: %v", app.ID, reuseErr)
			continue
		}
		deploySpec := buildSpec
		if reusable != nil {
			preview := *reusable
			preview.Type = model.OperationTypeDeploy
			preview, err = store.RebasedManagedDeploy(preview, app)
			if err != nil {
				s.recordGitHubReleaseDecision(ctx, app, latestCommit, fingerprint, "blocked_configuration_conflict", state, len(ops))
				continue
			}
			deploySpec = *preview.DesiredSpec
		}
		if billingErr := s.Store.CheckDeployBilling(ctx, app.ID, deploySpec); billingErr != nil {
			s.recordGitHubReleaseDecision(ctx, app, latestCommit, fingerprint, "blocked_deploy_admission", state, len(ops))
			s.Logger.Printf("github release waiting for deploy admission app=%s: %v", app.ID, billingErr)
			continue
		}
		if reusable == nil {
			if buildadmission.CachedRejection(ledger, fingerprint) != nil {
				s.recordGitHubReleaseDecision(ctx, app, latestCommit, fingerprint, "blocked_build_admission", state, len(ops))
				continue
			}
			admitted, admissionErr := s.githubBuildOOMAdmission(ctx, app, buildSource, buildSpec, s.effectiveImportBuilderPolicy(s.importBuilderMemoryCeilingBytes(app.TenantID)))
			if admissionErr != nil {
				s.Logger.Printf("github sync OOM admission check failed app=%s: %v", app.ID, admissionErr)
				continue
			}
			if !admitted {
				s.recordGitHubReleaseDecision(ctx, app, latestCommit, fingerprint, "blocked_build_memory", state, len(ops))
				continue
			}
		}
		if found && !wasOOMBlocked && !buildadmission.PolicyChangedSinceFailure(ledger, state.LastFailure, fingerprint) &&
			!(reusable != nil && githubsync.BillingFailure(state.LastFailure)) &&
			!githubsync.RetryReady(state, currentTime, s.Config.GitHubSyncRetryBaseDelay, s.Config.GitHubSyncRetryMaxDelay) {
			s.recordGitHubReleaseDecision(ctx, app, latestCommit, fingerprint, "blocked_retry_budget_or_backoff", state, len(ops))
			continue
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}
		var op model.Operation
		if reusable != nil {
			op, err = s.Store.CreateDeployOperationAfterImport(reusable.ID, model.Operation{
				TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeDeploy,
				RequestedByType: model.ActorTypeBootstrap, RequestedByID: model.OperationRequestedByGitHubSyncController,
				DesiredSpec: reusable.DesiredSpec, DesiredSource: reusable.DesiredSource, DesiredOriginSource: reusable.DesiredOriginSource,
			})
		} else {
			op, err = s.queueGitHubAutoRebuildWithInputs(app, buildSpec, buildSource)
		}
		if err != nil {
			if errors.Is(err, store.ErrConflict) {
				continue
			}
			s.Logger.Printf(
				"github sync queue failed for app=%s repo=%s branch=%s latest_commit=%s: %v",
				app.ID,
				strings.TrimSpace(originSource.RepoURL),
				resolvedBranch,
				shortCommitSHA(latestCommit),
				err,
			)
			continue
		}

		decision := "queued_build"
		if wasOOMBlocked {
			decision = "queued_build_after_memory_admission_recovered"
		}
		if buildadmission.PolicyChangedSinceFailure(ledger, state.LastFailure, fingerprint) {
			decision = "queued_build_after_input_policy_change"
		}
		if reusable != nil {
			decision = "queued_deploy_with_verified_build"
		}
		s.recordGitHubReleaseDecision(ctx, app, latestCommit, fingerprint, decision, state, len(ops))
		s.Logger.Printf(
			"github sync queued release for app=%s repo=%s branch=%s old_commit=%s latest_commit=%s op=%s",
			app.ID,
			strings.TrimSpace(originSource.RepoURL),
			resolvedBranch,
			shortCommitSHA(originSource.CommitSHA),
			shortCommitSHA(latestCommit),
			op.ID,
		)
	}

	return nil
}

func (s *Service) resolveLatestGitHubCommit(ctx context.Context, source model.AppSource) (string, string, error) {
	resolver := s.latestGitHubCommit
	if resolver == nil {
		return "", "", fmt.Errorf("github commit resolver is not configured")
	}
	return resolver(
		ctx,
		strings.TrimSpace(source.RepoURL),
		strings.TrimSpace(source.RepoAuthToken),
		strings.TrimSpace(source.RepoBranch),
	)
}

func queueableGitHubSource(source model.AppSource, branch string, commit string) (model.AppSource, error) {
	if !model.IsGitHubAppSourceType(source.Type) {
		return model.AppSource{}, fmt.Errorf("unsupported source type %q", source.Type)
	}
	if strings.TrimSpace(source.RepoURL) == "" {
		return model.AppSource{}, fmt.Errorf("repo_url is required")
	}

	buildStrategy := strings.TrimSpace(source.BuildStrategy)
	if buildStrategy == "" {
		buildStrategy = model.AppBuildStrategyStaticSite
	}

	return model.AppSource{
		Type:             model.ResolveGitHubAppSourceType(source.Type, strings.TrimSpace(source.RepoAuthToken) != ""),
		RepoURL:          strings.TrimSpace(source.RepoURL),
		RepoBranch:       strings.TrimSpace(branch),
		RepoAuthToken:    strings.TrimSpace(source.RepoAuthToken),
		SourceDir:        strings.TrimSpace(source.SourceDir),
		BuildStrategy:    buildStrategy,
		CommitSHA:        strings.TrimSpace(commit),
		DockerfilePath:   strings.TrimSpace(source.DockerfilePath),
		BuildContextDir:  strings.TrimSpace(source.BuildContextDir),
		ImageNameSuffix:  strings.TrimSpace(source.ImageNameSuffix),
		ComposeService:   strings.TrimSpace(source.ComposeService),
		ComposeDependsOn: append([]string(nil), source.ComposeDependsOn...),
		DetectedProvider: strings.TrimSpace(source.DetectedProvider),
		DetectedStack:    strings.TrimSpace(source.DetectedStack),
	}, nil
}

func (s *Service) queueGitHubAutoRebuild(app model.App, branch string, commit string, retryBaseOperation *model.Operation) (model.Operation, error) {
	originSource := model.AppOriginSource(app)
	if originSource == nil {
		return model.Operation{}, fmt.Errorf("app does not have github origin source")
	}
	spec, sourceBase := gitHubRetryInputs(app, retryBaseOperation)
	source, err := queueableGitHubSource(sourceBase, branch, commit)
	if err != nil {
		return model.Operation{}, err
	}

	return s.queueGitHubAutoRebuildWithInputs(app, spec, source)
}

func (s *Service) queueGitHubAutoRebuildWithInputs(app model.App, spec model.AppSpec, source model.AppSource) (model.Operation, error) {
	return s.Store.CreateOperation(model.Operation{
		TenantID:            app.TenantID,
		Type:                model.OperationTypeImport,
		RequestedByType:     model.ActorTypeBootstrap,
		RequestedByID:       model.OperationRequestedByGitHubSyncController,
		AppID:               app.ID,
		DesiredSpec:         &spec,
		DesiredSource:       &source,
		DesiredOriginSource: model.CloneAppSource(&source),
	})
}

func gitHubRetryInputs(app model.App, retryBaseOperation *model.Operation) (model.AppSpec, model.AppSource) {
	spec := cloneImportSpec(app.Spec)
	sourceBase := *model.AppOriginSource(app)
	if retryBaseOperation != nil {
		if retryBaseOperation.DesiredSpec != nil {
			spec = cloneImportSpec(*retryBaseOperation.DesiredSpec)
			if strings.TrimSpace(spec.RuntimeID) == "" {
				spec.RuntimeID = "runtime_managed_shared"
			}
		}
		if retryBaseOperation.DesiredSource != nil && model.IsGitHubAppSourceType(retryBaseOperation.DesiredSource.Type) {
			sourceBase = *retryBaseOperation.DesiredSource
		}
	}
	if strings.TrimSpace(spec.RuntimeID) == "" {
		spec.RuntimeID = "runtime_managed_shared"
	}
	return spec, sourceBase
}

func shouldAutoSyncGitHubApp(app model.App) bool {
	originSource := model.AppOriginSource(app)
	if originSource == nil {
		return false
	}
	if !model.IsGitHubAppSourceType(originSource.Type) {
		return false
	}
	if strings.TrimSpace(originSource.RepoURL) == "" {
		return false
	}
	return app.Spec.Replicas > 0
}

func shortCommitSHA(value string) string {
	value = strings.TrimSpace(value)
	if len(value) > 12 {
		return value[:12]
	}
	return value
}
