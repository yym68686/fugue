package controller

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"

	"fugue/internal/appimages"
	"fugue/internal/buildadmission"
	"fugue/internal/controller/internal/githubsync"
	"fugue/internal/model"
	"fugue/internal/operationexecution"
	"fugue/internal/runtime"
	"fugue/internal/sourceimport"
	"fugue/internal/store"
)

func (s *Service) executeManagedImportOperation(ctx context.Context, op model.Operation, app model.App) (err error) {
	timer := operationexecution.NewTimer(s.now)
	defer func() {
		s.recordOperationControllerTiming(op.ID, timer.Segments())
		timer.Log(s.Logger, "managed_import_operation", op, err, managedOperationWait(op, err).Reason != "")
	}()

	if op.DesiredSpec == nil {
		return fmt.Errorf("import operation %s missing desired spec", op.ID)
	}
	if op.DesiredSource == nil {
		return fmt.Errorf("import operation %s missing desired source", op.ID)
	}
	if strings.TrimSpace(s.registryPushBase) == "" {
		return fmt.Errorf("controller registry push base is not configured")
	}

	importCtx, cancel := context.WithTimeout(ctx, importSourceTimeout())
	defer cancel()
	recordBuildEvidence := func(fact model.BuilderAttemptEvidence, diagnostics map[string]any) {
		severity := model.OperationEvidenceSeverityInfo
		if fact.Outcome == "failed" || fact.Outcome == "rejected" {
			severity = model.OperationEvidenceSeverityError
		}
		confidence := model.OperationEvidenceConfidenceConfirmed
		if len(fact.MissingEvidence) > 0 {
			confidence = model.OperationEvidenceConfidenceEvidenceBacked
		}
		payload := sourceimport.BuilderAttemptPayload(fact)
		payload["builder_diagnostics"] = diagnostics
		s.recordOperationEvidenceBestEffort(model.OperationEvidence{
			TenantID: app.TenantID, ProjectID: app.ProjectID, AppID: app.ID, OperationID: op.ID,
			Type: model.OperationEvidenceTypeBuildAttempt, Source: model.OperationEvidenceSourceImportController,
			Severity: severity, Confidence: confidence, ObservedAt: fact.FinishedAt,
			Summary: fmt.Sprintf("Build attempt %d %s", fact.Attempt, fact.Outcome),
			Payload: payload, PayloadVersion: 1,
			RedactionStatus: model.OperationEvidenceRedactionRedacted,
		})
	}
	importCtx = sourceimport.WithBuilderEvidenceRecorder(importCtx, recordBuildEvidence)
	admission := s.buildAdmission()
	memoryScope := buildadmission.MemoryScope(*op.DesiredSource, *op.DesiredSpec)
	importCtx = sourceimport.WithBuilderMemoryHistory(importCtx, func(readCtx context.Context, profile string) (int64, error) {
		return admission.MemoryTarget(readCtx, app, buildadmission.MemoryProfile(memoryScope, profile))
	}, func(writeCtx context.Context, profile, uid string, peak int64) error {
		return admission.RecordMemoryPeak(writeCtx, app, buildadmission.MemoryProfile(memoryScope, profile), uid, peak)
	})

	jobLabels := map[string]string{
		"fugue.pro/operation-id": op.ID,
		"fugue.pro/app-id":       app.ID,
		"fugue.pro/tenant-id":    app.TenantID,
	}
	stateful := op.DesiredSpec.Workspace != nil || op.DesiredSpec.PersistentStorage != nil || op.DesiredSpec.Postgres != nil
	placementNodeSelector := s.importBuildPlacementNodeSelector(ctx, app, op)
	builderMemoryCeiling := s.importBuilderMemoryCeilingBytes(app.TenantID)
	builderPolicy := s.effectiveImportBuilderPolicy(builderMemoryCeiling)
	failureFingerprint := ""
	oomFingerprint := buildadmission.OOMInputFingerprint(*op.DesiredSource, *op.DesiredSpec)
	importCtx = sourceimport.WithBuilderOOMGuard(importCtx, func(readCtx context.Context, profile string) (int64, error) {
		history, err := admission.ResolveOOMProfile(readCtx, app, oomFingerprint, profile)
		return history.MemoryLimitBytes, err
	}, func(writeCtx context.Context, fact sourceimport.BuilderOOMObservation) error {
		return admission.RecordOOM(writeCtx, app, op.ID, oomFingerprint, fact)
	})
	guardRejected := false
	importCtx = sourceimport.WithBuildInputGuard(importCtx, func(actualCommit string) error {
		pinned := githubsync.Requested(op) || op.DesiredSpec.ComposeRuntime != nil
		if expected := strings.TrimSpace(op.DesiredSource.CommitSHA); pinned && model.IsGitHubAppSourceType(op.DesiredSource.Type) && expected != "" && actualCommit != expected {
			return fmt.Errorf("source commit changed before build: expected=%s actual=%s; wait for a fresh source decision", expected, actualCommit)
		}
		source := *op.DesiredSource
		source.CommitSHA = actualCommit
		oomFingerprint = buildadmission.OOMInputFingerprint(source, *op.DesiredSpec)
		failureFingerprint = buildadmission.InputFingerprint(source, *op.DesiredSpec, builderPolicy)
		ledger, loadErr := admission.ReadFailureLedger(importCtx, app)
		if loadErr != nil {
			return fmt.Errorf("read build admission history: %w", loadErr)
		}
		if rejection := buildadmission.CachedRejection(ledger, failureFingerprint); rejection != nil {
			guardRejected = true
			failure := rejection.(*sourceimport.BuilderResourceFailure)
			now := time.Now().UTC()
			recordBuildEvidence(model.BuilderAttemptEvidence{Attempt: 1, Outcome: "rejected", StartedAt: now, FinishedAt: now,
				Causes: []string{failure.Code()}, MissingEvidence: []string{}}, map[string]any{"execution_started": false, "input_fingerprint": failureFingerprint, "reason": "previous_permanent_failure"})
			return rejection
		}
		return nil
	})
	defer func() {
		var failure *sourceimport.BuilderResourceFailure
		if guardRejected || failureFingerprint == "" || !errors.As(err, &failure) {
			return
		}
		writeCtx, done := context.WithTimeout(context.WithoutCancel(ctx), 8*time.Second)
		defer done()
		if persistErr := admission.RecordPermanentFailure(writeCtx, app, op.ID, failureFingerprint, failure); persistErr != nil {
			err = errors.Join(err, fmt.Errorf("persist permanent build failure: %w", persistErr))
		}
	}()
	imageDestination := s.importImageDestination(importCtx, app, op)
	artifacts := importArtifacts{destination: imageDestination}
	importCtx = sourceimport.WithBuildArtifactRecorder(importCtx, func(buildCtx context.Context, job, ref string, complete bool) error {
		var recordErr error
		artifacts.receipt, recordErr = s.recordBuildArtifact(buildCtx, app, op, job, ref, complete, artifacts.destination)
		return recordErr
	})
	if s.shareGitHubBuild(op) {
		importCtx = sourceimport.WithBuildArtifactReuse(importCtx, func(buildCtx context.Context, recipe, ref string, build func() error) error {
			if failureFingerprint == "" || guardRejected {
				return build()
			}
			return s.buildOrReuse(buildCtx, app, op, &artifacts, recipe, ref, builderPolicy, build)
		})
	}
	if strings.TrimSpace(imageDestination.RegistryPushBase) == "" {
		if running, checkErr := s.registryGCInProgress(ctx); checkErr != nil {
			return fmt.Errorf("check registry garbage collection state: %w", checkErr)
		} else if running {
			return errRegistryGCRunning
		}
	}
	var output sourceimport.GitHubSourceImportOutput
	queuedDockerImageRef := ""
	stopImportProgress := s.startImportOperationProgressHeartbeat(importCtx, op.ID)
	defer stopImportProgress()
	switch strings.TrimSpace(op.DesiredSource.Type) {
	case model.AppSourceTypeDockerImage:
		queuedDockerImageRef = strings.TrimSpace(op.DesiredSource.ImageRef)
		if queuedDockerImageRef == "" {
			return fmt.Errorf("import operation %s missing image_ref", op.ID)
		}
		// Internal references belong to node-local caches, not a central registry.
		// Verify an authorized source before queuing deploy; the selected runtime
		// need not already hold the image. Deploy prepares its own target replica.
		if managedRef, _, internal := configuredManagedImportImageRefs(queuedDockerImageRef, s.registryPushBase, s.registryPullBase); internal && s.verifyDestinationImageCache != nil && (s.nodeLocalBuilderRegistryEnabled() || s.imageStoreDistributedMode()) {
			output, imageDestination, err = s.importInternalCachedImage(importCtx, app, op, managedRef, imageDestination)
			if err != nil {
				return err
			}
			break
		}
		if reusedOutput, reusedDestination, reused := s.reuseExistingManagedImageImportOutput(app, *op.DesiredSource, queuedDockerImageRef, imageDestination.Target); reused {
			output = reusedOutput
			if strings.TrimSpace(reusedDestination.CacheEndpoint) != "" {
				imageDestination = reusedDestination
			}
		} else {
			output, err = s.importer.ImportDockerImageSource(importCtx, sourceimport.DockerImageSourceImportRequest{
				AppName:                     app.Name,
				ImageNameSuffix:             strings.TrimSpace(op.DesiredSource.ImageNameSuffix),
				ImageRef:                    controllerReachableImportImageRef(queuedDockerImageRef, s.registryPushBase, s.registryPullBase),
				RegistryPushBase:            s.registryPushBase,
				DestinationRegistryPushBase: imageDestination.RegistryPushBase,
				ImageRepository:             "fugue-apps",
			})
		}
	case model.AppSourceTypeGitHubPublic, model.AppSourceTypeGitHubPrivate:
		if strings.TrimSpace(op.DesiredSource.RepoURL) == "" {
			return fmt.Errorf("import operation %s missing repo_url", op.ID)
		}
		output, err = s.importer.ImportGitHubSource(importCtx, sourceimport.GitHubSourceImportRequest{
			SourceType:                  strings.TrimSpace(op.DesiredSource.Type),
			RepoURL:                     strings.TrimSpace(op.DesiredSource.RepoURL),
			RepoAuthToken:               strings.TrimSpace(op.DesiredSource.RepoAuthToken),
			Branch:                      strings.TrimSpace(op.DesiredSource.RepoBranch),
			SourceDir:                   strings.TrimSpace(op.DesiredSource.SourceDir),
			DockerfilePath:              strings.TrimSpace(op.DesiredSource.DockerfilePath),
			BuildContextDir:             strings.TrimSpace(op.DesiredSource.BuildContextDir),
			BuildStrategy:               strings.TrimSpace(op.DesiredSource.BuildStrategy),
			RegistryPushBase:            s.registryPushBase,
			DestinationRegistryPushBase: imageDestination.RegistryPushBase,
			ImageRepository:             "fugue-apps",
			ImageNameSuffix:             strings.TrimSpace(op.DesiredSource.ImageNameSuffix),
			ComposeService:              strings.TrimSpace(op.DesiredSource.ComposeService),
			JobLabels:                   jobLabels,
			PlacementNodeSelector:       placementNodeSelector,
			BuilderMemoryCeiling:        builderMemoryCeiling,
			Stateful:                    stateful,
		})
	case model.AppSourceTypeUpload:
		if strings.TrimSpace(op.DesiredSource.UploadID) == "" {
			return fmt.Errorf("import operation %s missing upload_id", op.ID)
		}
		upload, archiveBytes, loadErr := s.Store.GetSourceUploadArchive(strings.TrimSpace(op.DesiredSource.UploadID))
		if loadErr != nil {
			return fmt.Errorf("load source upload %s: %w", op.DesiredSource.UploadID, loadErr)
		}
		if upload.TenantID != app.TenantID {
			return fmt.Errorf("source upload %s is not visible to tenant %s", upload.ID, app.TenantID)
		}
		resolvedSource := *op.DesiredSource
		resolvedSource.ArchiveSHA256 = upload.SHA256
		oomFingerprint = buildadmission.OOMInputFingerprint(resolvedSource, *op.DesiredSpec)
		archiveURL, archiveURLErr := sourceUploadDownloadURL(s.Config.SourceUploadBaseURL, upload.ID, upload.DownloadToken)
		if archiveURLErr != nil {
			return archiveURLErr
		}
		output, err = s.importer.ImportUploadedArchiveSource(importCtx, sourceimport.UploadSourceImportRequest{
			UploadID:                    upload.ID,
			ArchiveFilename:             upload.Filename,
			ArchiveSHA256:               upload.SHA256,
			ArchiveSizeBytes:            upload.SizeBytes,
			ArchiveData:                 archiveBytes,
			ArchiveDownloadURL:          archiveURL,
			AppName:                     app.Name,
			SourceDir:                   strings.TrimSpace(op.DesiredSource.SourceDir),
			DockerfilePath:              strings.TrimSpace(op.DesiredSource.DockerfilePath),
			BuildContextDir:             strings.TrimSpace(op.DesiredSource.BuildContextDir),
			BuildStrategy:               strings.TrimSpace(op.DesiredSource.BuildStrategy),
			RegistryPushBase:            s.registryPushBase,
			DestinationRegistryPushBase: imageDestination.RegistryPushBase,
			ImageRepository:             "fugue-apps",
			ImageNameSuffix:             strings.TrimSpace(op.DesiredSource.ImageNameSuffix),
			ComposeService:              strings.TrimSpace(op.DesiredSource.ComposeService),
			JobLabels:                   jobLabels,
			PlacementNodeSelector:       placementNodeSelector,
			BuilderMemoryCeiling:        builderMemoryCeiling,
			Stateful:                    stateful,
		})
	default:
		return fmt.Errorf("import operation %s only supports github-backed, image-backed, or upload source", op.ID)
	}
	stopImportProgress()
	if err != nil {
		return err
	}
	if queuedDockerImageRef != "" {
		output.Source.ImageRef = queuedDockerImageRef
	}
	if artifacts.reusedRef != "" {
		imageDestination = artifacts.destination
		if output.ImportResult.ImageRef != artifacts.reusedRef {
			return fmt.Errorf("shared build output does not match import")
		}
		output.ImportResult.BuildJobName = ""
		output.ImportResult.DestinationImageRef = cacheEndpointImageRef(imageDestination.CacheEndpoint, artifacts.reusedRef)
	}
	timer.Mark("import_source")
	s.updateOperationProgress(op.ID, "import build completed; validating image output")
	if err := s.ensureOperationStillActive(op.ID); err != nil {
		return err
	}
	if s.Logger != nil {
		s.Logger.Printf(
			"import operation %s importer output source_type=%s build_strategy=%s import_image=%s resolved_image=%s build_job=%s compose_service=%s detected_provider=%s",
			op.ID,
			importOutputSourceType(output, *op.DesiredSource),
			importOutputBuildStrategy(output, *op.DesiredSource),
			strings.TrimSpace(output.ImportResult.ImageRef),
			strings.TrimSpace(output.Source.ResolvedImageRef),
			strings.TrimSpace(output.ImportResult.BuildJobName),
			importOutputComposeService(output, *op.DesiredSource),
			strings.TrimSpace(output.Source.DetectedProvider),
		)
	}
	if err := validateImportedManagedImageOutput(op, *op.DesiredSource, output); err != nil {
		return err
	}
	timer.Mark("validate_import")
	s.updateOperationProgress(op.ID, "import image built; preparing deploy spec")

	var composeSuggestion sourceimport.ComposeServiceEnvSuggestion
	var composeEnvErr error
	// An operation may use a different build source without transferring source
	// ownership. It has no authority to refresh the queued topology settings.
	// GitHub topology operations and rebuilds of bound apps already carry the
	// dependency IDs and checks that apply to their existing configuration.
	plannedGitHubTopology := op.DesiredSpec.ComposeRuntime != nil && op.DesiredSpec.ComposeRuntime.GitHubTopologyManaged
	if !plannedGitHubTopology && (op.DesiredOriginSource == nil || originSourceShouldAdoptImportedBuild(*op.DesiredOriginSource, *op.DesiredSource)) {
		composeSuggestion, composeEnvErr = s.suggestComposeServiceEnv(importCtx, app, *op.DesiredSource, output.ImportResult.CommitSHA)
	}
	topologyBuild := op.DesiredSpec.ComposeRuntime != nil || isLegacyTopologyBuild(*op.DesiredSource)
	// An uploaded application archive can omit the project's topology even
	// when it becomes the new build source. Keep the queued topology in that case.
	missingUploadTopology := op.DesiredSource.Type == model.AppSourceTypeUpload && errors.Is(composeEnvErr, sourceimport.ErrSourceTopologyNotFound)
	if composeEnvErr != nil && topologyBuild && !missingUploadTopology {
		return fmt.Errorf("refresh topology configuration for built source: %w", composeEnvErr)
	}
	if composeEnvErr != nil && s.Logger != nil {
		s.Logger.Printf("skip compose env refresh for app %s source=%s compose_service=%s: %v", app.ID, op.DesiredSource.Type, op.DesiredSource.ComposeService, composeEnvErr)
	}
	output.ImportResult.SuggestedEnv = mergeSuggestedImportEnv(output.ImportResult.SuggestedEnv, composeSuggestion.Env)
	timer.Mark("suggest_env")

	finalSpec := cloneImportSpec(*op.DesiredSpec)
	finalSource := restoreQueuedSourceMetadata(output.Source, *op.DesiredSource)
	deployOriginSource := persistedOriginSourceAfterImport(op.DesiredOriginSource, *op.DesiredSource, finalSource)
	if composeSuggestion.Runtime != nil && topologyBuild {
		// An explicit topology import has already planned the final endpoints,
		// including desired ports which existing siblings have not applied yet.
		if op.DesiredSpec.ComposeRuntime == nil || githubsync.Requested(op) ||
			(model.IsGitHubAppSourceType(op.DesiredSource.Type) && op.DesiredSource.CommitSHA == "") {
			finalSpec.ComposeRuntime = composeSuggestion.Runtime
		}
		finalSource.ComposeDependsOn = composeSuggestion.DeployDependsOn
		if deployOriginSource != nil && originSourceShouldAdoptImportedBuild(*deployOriginSource, *op.DesiredSource) {
			deployOriginSource.ComposeDependsOn = append([]string(nil), finalSource.ComposeDependsOn...)
		}
	}
	managedImageRef, runtimeImageRef, err := s.resolveImportedManagedImageRef(
		importCtx,
		app,
		*op.DesiredSource,
		finalSource,
		strings.TrimSpace(output.ImportResult.ImageRef),
		s.importUsedNodeLocalBuilderRegistry(output),
	)
	if err != nil {
		return err
	}
	timer.Mark("resolve_image")
	s.updateOperationProgress(op.ID, "import image resolved; queueing deploy")
	finalSource.ResolvedImageRef = managedImageRef
	if deployOriginSource != nil && originSourceShouldAdoptImportedBuild(*deployOriginSource, *op.DesiredSource) {
		deployOriginSource.ResolvedImageRef = managedImageRef
		if detected := strings.TrimSpace(finalSource.DetectedProvider); detected != "" {
			deployOriginSource.DetectedProvider = detected
		}
		if stack := strings.TrimSpace(finalSource.DetectedStack); stack != "" {
			deployOriginSource.DetectedStack = stack
		}
	}
	finalSpec.Image = runtimeImageRef
	if finalSpec.Replicas <= 0 {
		finalSpec.Replicas = 1
	}
	if strings.TrimSpace(finalSpec.RuntimeID) == "" {
		finalSpec.RuntimeID = "runtime_managed_shared"
	}
	if plannedGitHubTopology {
		// Keep the currently authorized ports and startup settings.
	} else if model.AppUsesBackgroundNetwork(finalSpec) {
		finalSpec.Ports = nil
		// An older staged GitHub app may carry the historic provisional port 80.
		// Prefer a concrete source-detected port in that case; explicit non-default
		// ports remain authoritative.
	} else if requestedPort := firstPositivePort(finalSpec.Ports); requestedPort > 0 && (len(finalSpec.Ports) > 1 || !(requestedPort == 80 && output.ImportResult.DetectedPort > 0 && output.ImportResult.DetectedPort != 80)) {
		// Explicit multi-port configuration is authoritative. Detection describes
		// the primary service, not a request to remove secondary listeners.
	} else if shouldAutoBackgroundImportedApp(*op.DesiredSource, output.ImportResult) {
		finalSpec.NetworkMode = model.AppNetworkModeBackground
		finalSpec.Ports = nil
	} else if detectedPort := effectiveImportPort(output.ImportResult.DetectedPort, output.ImportResult.BuildStrategy); detectedPort > 0 {
		finalSpec.Ports = []int{detectedPort}
	}
	var envSummary string
	if !plannedGitHubTopology {
		if composeSuggestion.SourceKind == sourceimport.TopologySourceKindFugue {
			finalSpec.Env, err = sourceimport.MergeManifestEnvironment(finalSpec.Env, output.ImportResult.SuggestedEnv, composeSuggestion.ForceEnv)
			if err != nil {
				return fmt.Errorf("refresh manifest environment: %w", err)
			}
			if err := sourceimport.ValidateNoMissingRequiredComposeEnv(op.DesiredSource.ComposeService, finalSpec.Env); err != nil {
				return err
			}
			envSummary = sourceimport.EnvironmentSummary(app.Spec.Env, finalSpec.Env)
			s.updateOperationProgress(op.ID, envSummary)
			s.logOperationAppEvent("running", "info", op, app, envSummary, nil)
		} else {
			finalSpec.Env = mergeImportEnv(finalSpec.Env, output.ImportResult.SuggestedEnv)
		}
		finalSpec.Command = mergeImportCommand(finalSpec.Command, finalSpec.Args, output.ImportResult.SuggestedStartupCommand)
	}
	finalSpec.RestartToken = model.NewID("restart")
	// A shared runtime need not choose an application node before a build. In
	// that case the builder's successful Pod identifies the local registry that
	// actually received the image; the deployment placement is not that evidence.
	if s.imageStoreStrictDistributedMode() && imageDestination.CacheEndpoint == "" && output.ImportResult.BuildJobName != "" {
		imageDestination, err = s.completedBuilderImageDestination(importCtx, app, op, output.ImportResult)
		if err != nil {
			return fmt.Errorf("resolve completed builder image destination: %w", err)
		}
	}
	// Materialize the distributed image identity before publishing any
	// node-local Present location. A location report may identify a tag, but it
	// must be enriched from the verified image record rather than creating an
	// empty-digest Present row.
	if err := s.recordImportedDistributedImage(importCtx, app, op, managedImageRef, runtimeImageRef, imageDestination); err != nil {
		return err
	}
	s.recordImportedImageLocation(app, op, managedImageRef, runtimeImageRef)
	if imageDestination.CacheEndpoint != "" {
		s.recordImportedImageLocationOnTarget(app, op, imageDestination.Target, imageDestination.CacheEndpoint, managedImageRef, runtimeImageRef)
	}
	hydrateApp := app
	hydrateApp.Spec = finalSpec
	if scheduling, scheduleErr := s.managedSchedulingConstraintsForApp(ctx, hydrateApp); scheduleErr == nil {
		s.scheduleImageHydration(ctx, hydrateApp, s.deployImageTarget(hydrateApp, scheduling), runtimeImageRef)
	} else if s.Logger != nil {
		s.Logger.Printf("skip post-import image hydration app=%s op=%s image=%s: %v", app.ID, op.ID, runtimeImageRef, scheduleErr)
	}

	if err := s.ensureOperationStillActive(op.ID); err != nil {
		return err
	}

	if model.IsGitHubAppSourceType(op.DesiredSource.Type) {
		inputSource := *op.DesiredSource
		inputSource.CommitSHA = finalSource.CommitSHA
		fingerprint := importBuildReuseFingerprint(inputSource, *op.DesiredSpec, builderPolicy)
		saved, saveErr := s.Store.RecordImportBuildResult(op, finalSpec, finalSource, deployOriginSource)
		if saveErr != nil {
			return fmt.Errorf("save verified import result: %w", saveErr)
		}
		if saveErr = s.saveImportBuildLocator(importCtx, app, saved, fingerprint, imageDestination); saveErr != nil {
			return fmt.Errorf("save reusable import result: %w", saveErr)
		}
		op = saved
	}
	deployOp, err := s.Store.CreateDeployOperationAfterImport(op.ID, model.Operation{
		TenantID:            app.TenantID,
		Type:                model.OperationTypeDeploy,
		RequestedByType:     op.RequestedByType,
		RequestedByID:       op.RequestedByID,
		AppID:               app.ID,
		DesiredSpec:         &finalSpec,
		DesiredSource:       &finalSource,
		DesiredOriginSource: deployOriginSource,
	})
	if err != nil {
		return fmt.Errorf("queue deploy after import: %w", err)
	}
	finalSpec = cloneImportSpec(*deployOp.DesiredSpec)
	s.recordImportQueuedDeployReleaseSteps(op, app, deployOp)
	timer.Mark("queue_deploy")
	s.updateOperationProgress(op.ID, fmt.Sprintf("import build completed; queued deploy operation %s", deployOp.ID))

	message := fmt.Sprintf("import build completed; queued deploy operation %s", deployOp.ID)
	if envSummary != "" {
		message += ", " + sourceimport.EnvironmentSummary(app.Spec.Env, finalSpec.Env)
	}
	completed, err := s.Store.CompleteManagedOperationGuarded(op, nil, "", message, &finalSpec, &finalSource, nil)
	if err != nil {
		return fmt.Errorf("complete import operation %s: %w", op.ID, err)
	}
	timer.Mark("complete_import")
	s.logOperationAppEvent("completed", "info", completed, app, message, map[string]any{
		"queued_deploy_operation_id": strings.TrimSpace(deployOp.ID),
		"elapsed_ms":                 operationElapsedMilliseconds(completed, time.Now().UTC()),
	})
	runPostOperationMaintenance(ctx, s.Logger, fmt.Sprintf("billing image storage sync after import op=%s tenant=%s", op.ID, app.TenantID), func(ctx context.Context) error {
		return s.syncTenantBillingImageStorage(ctx, app.TenantID)
	})
	timer.Mark("billing_sync")

	s.Logger.Printf("operation %s completed import build; managed_image=%s runtime_image=%s deploy=%s", op.ID, managedImageRef, finalSpec.Image, deployOp.ID)
	return nil
}

func (s *Service) importBuilderMemoryCeilingBytes(_ string) int64 {
	// Builder memory is temporary pool capacity, not tenant-resident quota. The
	// scheduler derives the actual allocation from live node headroom and Pod
	// requests; this global cap only prevents an individual build from consuming
	// an unbounded amount of memory while it is being placed.
	return sourceimport.MaxBuilderHeavyMemoryLimitBytes()
}

func (s *Service) importBuildPlacementNodeSelector(ctx context.Context, app model.App, op model.Operation) map[string]string {
	// Source builds run in the platform builder pool and push to the registry.
	// The imported image is hydrated to the app runtime after the build succeeds.
	// Do not inherit the app runtime node selector here: location/runtime labels can
	// exclude every shared builder node and leave otherwise healthy builds stuck.
	return nil
}

type importImageDestination struct {
	RegistryPushBase string
	CacheEndpoint    string
	Target           deployImageTarget
}

func (s *Service) importImageDestination(ctx context.Context, app model.App, op model.Operation) importImageDestination {
	if s == nil || s.Store == nil {
		return importImageDestination{}
	}
	if !s.nodeLocalBuilderRegistryEnabled() && !s.imageStoreDistributedMode() {
		return importImageDestination{}
	}
	runtimeID := importOperationRuntimeID(app, op)
	if runtimeID == "" {
		return importImageDestination{}
	}
	runtimeObj, err := s.Store.GetRuntime(runtimeID)
	if err != nil {
		if s.Logger != nil {
			s.Logger.Printf("import image cache destination lookup failed app=%s runtime=%s: %v", app.ID, runtimeID, err)
		}
		return importImageDestination{}
	}
	if runtimeObj.Type == model.RuntimeTypeManagedShared {
		return s.managedSharedImportImageDestination(ctx, app, op, runtimeObj)
	}
	return s.importImageDestinationForRuntime(runtimeObj)
}

func (s *Service) managedSharedImportImageDestination(ctx context.Context, app model.App, op model.Operation, sharedRuntime model.Runtime) importImageDestination {
	scheduledApp := app
	if op.DesiredSpec != nil {
		scheduledApp.Spec = cloneImportSpec(*op.DesiredSpec)
	}
	scheduledApp.Spec.RuntimeID = strings.TrimSpace(sharedRuntime.ID)
	if scheduledApp.Spec.RuntimeID == "" {
		scheduledApp.Spec.RuntimeID = strings.TrimSpace(importOperationRuntimeID(app, op))
	}
	scheduling, err := s.managedSchedulingConstraintsForApp(ctx, scheduledApp)
	if err != nil {
		if s.Logger != nil {
			s.Logger.Printf("import image shared cache placement failed app=%s runtime=%s: %v", app.ID, sharedRuntime.ID, err)
		}
		return importImageDestination{}
	}
	target := s.deployImageTarget(scheduledApp, scheduling)
	if strings.TrimSpace(target.ClusterNodeName) == "" {
		return importImageDestination{}
	}
	runtimeObj, found := s.runtimeForClusterNode(ctx, target.ClusterNodeName)
	if !found {
		if s.Logger != nil {
			s.Logger.Printf("import image shared cache runtime lookup missed app=%s runtime=%s node=%s", app.ID, sharedRuntime.ID, target.ClusterNodeName)
		}
		return importImageDestination{}
	}
	destination := s.importImageDestinationForRuntime(runtimeObj)
	if destination.Target.ClusterNodeName == "" {
		destination.Target.ClusterNodeName = strings.TrimSpace(target.ClusterNodeName)
	}
	return destination
}

func (s *Service) importImageDestinationForRuntime(runtimeObj model.Runtime) importImageDestination {
	registryBase, cacheEndpoint := s.controllerReachableImageCacheEndpoint(runtimeObj)
	if registryBase == "" || cacheEndpoint == "" {
		return importImageDestination{}
	}
	return importImageDestination{
		RegistryPushBase: registryBase,
		CacheEndpoint:    cacheEndpoint,
		Target: deployImageTarget{
			RuntimeID:       strings.TrimSpace(runtimeObj.ID),
			ClusterNodeName: strings.TrimSpace(runtimeObj.ClusterNodeName),
		},
	}
}

func (s *Service) reuseExistingManagedImageImportOutput(
	app model.App,
	queuedSource model.AppSource,
	imageRef string,
	target deployImageTarget,
) (sourceimport.GitHubSourceImportOutput, importImageDestination, bool) {
	if s == nil || s.Store == nil {
		return sourceimport.GitHubSourceImportOutput{}, importImageDestination{}, false
	}
	if !s.nodeLocalBuilderRegistryEnabled() && !s.imageStoreDistributedMode() {
		return sourceimport.GitHubSourceImportOutput{}, importImageDestination{}, false
	}
	managedRef, runtimeRef, ok := configuredManagedImportImageRefs(imageRef, s.registryPushBase, s.registryPullBase)
	if !ok {
		return sourceimport.GitHubSourceImportOutput{}, importImageDestination{}, false
	}
	locations, err := s.presentImageLocations(app, managedRef, runtimeRef)
	if err != nil {
		if s.Logger != nil {
			s.Logger.Printf("lookup reusable managed image locations app=%s image=%s failed: %v", app.ID, imageRef, err)
		}
		return sourceimport.GitHubSourceImportOutput{}, importImageDestination{}, false
	}
	location, ok := reusableManagedImageLocation(locations, target)
	if !ok {
		return sourceimport.GitHubSourceImportOutput{}, importImageDestination{}, false
	}
	destinationRef := cacheEndpointImageRef(location.CacheEndpoint, managedRef)
	if destinationRef == "" {
		destinationRef = runtimeRef
	}
	reusedDestination := importImageDestination{
		CacheEndpoint: strings.TrimRight(strings.TrimSpace(location.CacheEndpoint), "/"),
		Target: deployImageTarget{
			RuntimeID:       strings.TrimSpace(location.RuntimeID),
			ClusterNodeName: strings.TrimSpace(location.ClusterNodeName),
		},
	}
	if s.Logger != nil {
		s.Logger.Printf(
			"reuse existing managed image for import app=%s image=%s managed_image=%s runtime_image=%s cache_endpoint=%s runtime=%s node=%s",
			app.ID,
			imageRef,
			managedRef,
			runtimeRef,
			strings.TrimSpace(location.CacheEndpoint),
			strings.TrimSpace(location.RuntimeID),
			strings.TrimSpace(location.ClusterNodeName),
		)
	}
	return sourceimport.GitHubSourceImportOutput{
		ImportResult: sourceimport.GitHubImportResult{
			DetectedProvider:     model.AppSourceTypeDockerImage,
			ImageRef:             managedRef,
			DestinationImageRef:  destinationRef,
			DetectedPort:         80,
			ExposesPublicService: false,
		},
		Source: model.AppSource{
			Type:             model.AppSourceTypeDockerImage,
			ImageRef:         strings.TrimSpace(imageRef),
			ResolvedImageRef: managedRef,
			ImageNameSuffix:  strings.TrimSpace(queuedSource.ImageNameSuffix),
			ComposeService:   strings.TrimSpace(queuedSource.ComposeService),
			DetectedProvider: model.AppSourceTypeDockerImage,
		},
	}, reusedDestination, true
}

func configuredManagedImportImageRefs(imageRef, pushBase, pullBase string) (string, string, bool) {
	imageRef = strings.TrimSpace(imageRef)
	pushBase = strings.Trim(strings.TrimSpace(pushBase), "/")
	pullBase = strings.Trim(strings.TrimSpace(pullBase), "/")
	if imageRef == "" || pushBase == "" {
		return "", "", false
	}
	managedRef := ""
	if strings.HasPrefix(imageRef, pushBase+"/") {
		managedRef = imageRef
	} else if pullBase != "" && pullBase != pushBase && strings.HasPrefix(imageRef, pullBase+"/") {
		managedRef = pushBase + "/" + strings.TrimPrefix(imageRef, pullBase+"/")
	} else {
		return "", "", false
	}
	runtimeRef := appimages.RuntimeImageRefFromManagedRef(managedRef, pushBase, pullBase)
	if strings.TrimSpace(runtimeRef) == "" {
		runtimeRef = imageRef
	}
	return managedRef, runtimeRef, true
}

func reusableManagedImageLocation(locations []model.ImageLocation, target deployImageTarget) (model.ImageLocation, bool) {
	for _, location := range locations {
		if strings.TrimSpace(location.CacheEndpoint) == "" {
			continue
		}
		if imageLocationPresentOnTarget([]model.ImageLocation{location}, target) {
			return location, true
		}
	}
	for _, location := range locations {
		if strings.TrimSpace(location.CacheEndpoint) != "" {
			return location, true
		}
	}
	return model.ImageLocation{}, false
}

func cacheEndpointImageRef(cacheEndpoint, managedRef string) string {
	cacheEndpoint = strings.TrimRight(strings.TrimSpace(cacheEndpoint), "/")
	managedRef = strings.TrimSpace(managedRef)
	if cacheEndpoint == "" || managedRef == "" {
		return ""
	}
	host := cacheEndpoint
	if parsed, err := url.Parse(cacheEndpoint); err == nil && strings.TrimSpace(parsed.Host) != "" {
		host = strings.TrimSpace(parsed.Host)
	}
	index := strings.Index(managedRef, "/")
	if host == "" || index < 0 || index+1 >= len(managedRef) {
		return ""
	}
	return strings.Trim(host, "/") + "/" + strings.TrimPrefix(managedRef[index+1:], "/")
}

func (s *Service) runtimeForClusterNode(ctx context.Context, nodeName string) (model.Runtime, bool) {
	nodeName = strings.TrimSpace(nodeName)
	if s == nil || s.Store == nil || nodeName == "" {
		return model.Runtime{}, false
	}
	if runtimes, err := s.Store.ListRuntimes("", true); err == nil {
		for _, runtimeObj := range runtimes {
			if runtimeObj.Type != model.RuntimeTypeManagedOwned {
				continue
			}
			if strings.TrimSpace(runtimeObj.Status) != model.RuntimeStatusActive {
				continue
			}
			if !strings.EqualFold(strings.TrimSpace(runtimeObj.ClusterNodeName), nodeName) {
				continue
			}
			if registryBase, _ := s.controllerReachableImageCacheEndpoint(runtimeObj); registryBase == "" {
				continue
			}
			return runtimeObj, true
		}
	} else if s.Logger != nil {
		s.Logger.Printf("list runtimes for cluster node cache lookup failed node=%s: %v", nodeName, err)
	}
	client, err := s.kubeClient()
	if err != nil {
		if s.Logger != nil {
			s.Logger.Printf("initialize kubernetes client for cluster node cache lookup failed node=%s: %v", nodeName, err)
		}
		return model.Runtime{}, false
	}
	nodeRuntimeIDs, err := client.listNodeRuntimeIDs(ctx)
	if err != nil {
		if s.Logger != nil {
			s.Logger.Printf("list kubernetes node runtime ids for cache lookup failed node=%s: %v", nodeName, err)
		}
		return model.Runtime{}, false
	}
	runtimeID := strings.TrimSpace(nodeRuntimeIDs[nodeName])
	if runtimeID == "" {
		return model.Runtime{}, false
	}
	runtimeObj, err := s.Store.GetRuntime(runtimeID)
	if err != nil {
		if s.Logger != nil {
			s.Logger.Printf("load runtime %s for cluster node cache lookup failed node=%s: %v", runtimeID, nodeName, err)
		}
		return model.Runtime{}, false
	}
	if runtimeObj.Type != model.RuntimeTypeManagedOwned || strings.TrimSpace(runtimeObj.Status) != model.RuntimeStatusActive {
		return model.Runtime{}, false
	}
	if registryBase, _ := s.controllerReachableImageCacheEndpoint(runtimeObj); registryBase == "" {
		return model.Runtime{}, false
	}
	return runtimeObj, true
}

func importOperationRuntimeID(app model.App, op model.Operation) string {
	if op.DesiredSpec != nil {
		if runtimeID := strings.TrimSpace(op.DesiredSpec.RuntimeID); runtimeID != "" {
			return runtimeID
		}
	}
	if runtimeID := strings.TrimSpace(op.TargetRuntimeID); runtimeID != "" {
		return runtimeID
	}
	return strings.TrimSpace(app.Spec.RuntimeID)
}

func (s *Service) controllerReachableImageCacheEndpoint(runtimeObj model.Runtime) (string, string) {
	host := endpointHost(runtimeObj.Endpoint)
	if !controllerReachableImageCacheHost(host) {
		return "", ""
	}
	port := registryBasePort(s.builderRegistryPushBase)
	if port == "" {
		port = registryBasePort(s.registryPullBase)
	}
	if port == "" {
		return "", ""
	}
	base := net.JoinHostPort(host, port)
	return base, "http://" + base
}

func controllerReachableImageCacheHost(host string) bool {
	host = strings.Trim(strings.ToLower(strings.TrimSpace(host)), "[]")
	if host == "" || host == "in-cluster" || host == "localhost" {
		return false
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return false
	}
	return true
}

func endpointHost(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if strings.Contains(raw, "://") {
		if parsed, err := url.Parse(raw); err == nil && parsed.Host != "" {
			raw = parsed.Host
		}
	}
	raw = strings.TrimRight(raw, "/")
	if idx := strings.Index(raw, "/"); idx >= 0 {
		raw = raw[:idx]
	}
	if host, _, err := net.SplitHostPort(raw); err == nil {
		return strings.Trim(host, "[]")
	}
	return strings.Trim(raw, "[]")
}

func registryBasePort(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if strings.Contains(raw, "://") {
		if parsed, err := url.Parse(raw); err == nil && parsed.Host != "" {
			raw = parsed.Host
		}
	}
	if _, port, err := net.SplitHostPort(raw); err == nil {
		return port
	}
	return ""
}

func (s *Service) startImportOperationProgressHeartbeat(ctx context.Context, operationID string) func() {
	ctx, cancel := context.WithCancel(ctx)
	now := time.Now
	if s != nil && s.now != nil {
		now = s.now
	}
	startedAt := now()
	if startedAt.IsZero() {
		startedAt = time.Now().UTC()
	}
	s.updateOperationProgress(operationID, importOperationProgressMessage(0))

	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if ctx.Err() != nil {
					return
				}
				elapsed := now().Sub(startedAt)
				if elapsed < 0 {
					elapsed = time.Since(startedAt)
				}
				s.updateOperationProgress(operationID, importOperationProgressMessage(elapsed))
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

func importOperationProgressMessage(elapsed time.Duration) string {
	if elapsed < time.Second {
		return "import started; waiting for source build or image push"
	}
	return fmt.Sprintf("import still running (%s); waiting for source build or image push", formatOperationProgressDuration(elapsed))
}

func formatOperationProgressDuration(value time.Duration) string {
	value = value.Round(time.Second)
	if value < time.Minute {
		return fmt.Sprintf("%ds", int(value.Seconds()))
	}
	if value < time.Hour {
		minutes := int(value / time.Minute)
		seconds := int((value % time.Minute) / time.Second)
		if seconds == 0 {
			return fmt.Sprintf("%dm", minutes)
		}
		return fmt.Sprintf("%dm%02ds", minutes, seconds)
	}
	hours := int(value / time.Hour)
	minutes := int((value % time.Hour) / time.Minute)
	if minutes == 0 {
		return fmt.Sprintf("%dh", hours)
	}
	return fmt.Sprintf("%dh%02dm", hours, minutes)
}

func (s *Service) updateOperationProgress(operationID, message string) {
	if s == nil || s.Store == nil {
		return
	}
	if _, err := s.Store.UpdateOperationProgress(operationID, message); err != nil {
		if errors.Is(err, store.ErrConflict) || errors.Is(err, store.ErrNotFound) || errors.Is(err, store.ErrInvalidInput) {
			return
		}
		if s.Logger != nil {
			s.Logger.Printf("update operation %s progress failed: %v", operationID, err)
		}
	}
}

func importSourceTimeout() time.Duration {
	return 25 * time.Minute
}

func sourceUploadDownloadURL(baseURL, uploadID, token string) (string, error) {
	baseURL = strings.TrimSpace(baseURL)
	if baseURL == "" {
		return "", fmt.Errorf("source upload base url is empty")
	}
	parsed, err := url.Parse(baseURL)
	if err != nil {
		return "", fmt.Errorf("parse source upload base url: %w", err)
	}
	parsed.Path = strings.TrimRight(parsed.Path, "/") + "/v1/source-uploads/" + strings.TrimSpace(uploadID) + "/archive"
	query := parsed.Query()
	query.Set("download_token", strings.TrimSpace(token))
	parsed.RawQuery = query.Encode()
	return parsed.String(), nil
}

func effectiveImportPort(detected int, buildStrategy string) int {
	if detected > 0 {
		return detected
	}
	switch strings.TrimSpace(buildStrategy) {
	case model.AppBuildStrategyStaticSite:
		return 80
	case model.AppBuildStrategyBuildpacks, model.AppBuildStrategyWorkers:
		return 8080
	case model.AppBuildStrategyNixpacks:
		return 3000
	default:
		return 80
	}
}

func shouldAutoBackgroundImportedApp(source model.AppSource, result sourceimport.GitHubImportResult) bool {
	if strings.TrimSpace(source.ComposeService) != "" {
		return false
	}
	return !result.ExposesPublicService
}

func firstPositivePort(ports []int) int {
	for _, port := range ports {
		if port > 0 {
			return port
		}
	}
	return 0
}

func mergeImportEnv(current, suggested map[string]string) map[string]string {
	if len(current) == 0 && len(suggested) == 0 {
		return nil
	}
	merged := make(map[string]string, len(current)+len(suggested))
	for key, value := range current {
		merged[key] = value
	}
	for key, value := range suggested {
		if strings.TrimSpace(merged[key]) != "" {
			continue
		}
		merged[key] = value
	}
	if len(merged) == 0 {
		return nil
	}
	return merged
}

func mergeImportCommand(current, args []string, suggested string) []string {
	if len(current) > 0 || len(args) > 0 {
		return current
	}
	suggested = strings.TrimSpace(suggested)
	if suggested == "" {
		return nil
	}
	return []string{"sh", "-lc", suggested}
}

func mergeSuggestedImportEnv(base, override map[string]string) map[string]string {
	if len(base) == 0 && len(override) == 0 {
		return nil
	}
	merged := make(map[string]string, len(base)+len(override))
	for key, value := range base {
		merged[key] = value
	}
	for key, value := range override {
		merged[key] = value
	}
	if len(merged) == 0 {
		return nil
	}
	return merged
}

func validateImportedManagedImageOutput(op model.Operation, queuedSource model.AppSource, output sourceimport.GitHubSourceImportOutput) error {
	sourceType := importOutputSourceType(output, queuedSource)
	buildStrategy := importOutputBuildStrategy(output, queuedSource)
	composeService := importOutputComposeService(output, queuedSource)
	if strings.TrimSpace(output.ImportResult.ImageRef) != "" || strings.TrimSpace(output.Source.ResolvedImageRef) != "" {
		if !importRequiresBuilderJobEvidence(sourceType, buildStrategy) || strings.TrimSpace(output.ImportResult.BuildJobName) != "" {
			return nil
		}
		return fmt.Errorf(
			"import operation %s importer did not report builder job evidence (source_type=%s build_strategy=%s compose_service=%s); refusing to continue with an unverified image build",
			op.ID,
			sourceType,
			buildStrategy,
			composeService,
		)
	}
	return fmt.Errorf(
		"import operation %s importer did not report a managed image reference (source_type=%s build_strategy=%s compose_service=%s); refusing to infer one from queued metadata",
		op.ID,
		sourceType,
		buildStrategy,
		composeService,
	)
}

func importRequiresBuilderJobEvidence(sourceType, buildStrategy string) bool {
	sourceType = strings.TrimSpace(sourceType)
	buildStrategy = strings.TrimSpace(buildStrategy)
	if sourceType != model.AppSourceTypeUpload {
		return false
	}
	switch buildStrategy {
	case model.AppBuildStrategyDockerfile, model.AppBuildStrategyBuildpacks, model.AppBuildStrategyNixpacks, model.AppBuildStrategyWorkers:
		return true
	default:
		return false
	}
}

func importOutputSourceType(output sourceimport.GitHubSourceImportOutput, queuedSource model.AppSource) string {
	if sourceType := strings.TrimSpace(output.Source.Type); sourceType != "" {
		return sourceType
	}
	return strings.TrimSpace(queuedSource.Type)
}

func importOutputBuildStrategy(output sourceimport.GitHubSourceImportOutput, queuedSource model.AppSource) string {
	if buildStrategy := strings.TrimSpace(output.ImportResult.BuildStrategy); buildStrategy != "" {
		return buildStrategy
	}
	if buildStrategy := strings.TrimSpace(output.Source.BuildStrategy); buildStrategy != "" {
		return buildStrategy
	}
	return strings.TrimSpace(queuedSource.BuildStrategy)
}

func importOutputComposeService(output sourceimport.GitHubSourceImportOutput, queuedSource model.AppSource) string {
	if composeService := strings.TrimSpace(output.Source.ComposeService); composeService != "" {
		return composeService
	}
	return strings.TrimSpace(queuedSource.ComposeService)
}

const (
	defaultImportImageInspectRetryDelay  = 250 * time.Millisecond
	defaultImportImageInspectMaxAttempts = 4
)

func (s *Service) resolveImportedManagedImageRef(
	ctx context.Context,
	app model.App,
	queuedSource model.AppSource,
	importedSource model.AppSource,
	importResultImageRef string,
	allowBuilderRegistryEvidence bool,
) (string, string, error) {
	seen := make(map[string]struct{})
	orderedCandidates := make([]string, 0, 4)
	appendCandidate := func(candidate string) {
		candidate = strings.TrimSpace(candidate)
		if candidate == "" {
			return
		}
		if _, ok := seen[candidate]; ok {
			return
		}
		seen[candidate] = struct{}{}
		orderedCandidates = append(orderedCandidates, candidate)
	}
	appendCandidate(importResultImageRef)
	appendCandidate(importedSource.ResolvedImageRef)

	importedForInference := importedSource
	importedForInference.ResolvedImageRef = ""
	queuedForInference := queuedSource
	queuedForInference.ResolvedImageRef = ""

	appendInferredCandidate := func(source model.AppSource) {
		candidate := strings.TrimSpace(appimages.ManagedImageRefForSource(app, &source, "", s.registryPushBase, s.registryPullBase))
		if candidate == "" {
			return
		}
		appendCandidate(candidate)
	}
	appendInferredCandidate(importedForInference)
	appendInferredCandidate(queuedForInference)

	if len(orderedCandidates) == 0 {
		return "", "", fmt.Errorf("import completed without an image reference and no managed image candidate could be inferred")
	}
	if s.imageStoreStrictDistributedMode() {
		if !allowBuilderRegistryEvidence {
			return "", "", fmt.Errorf("import completed but strict distributed image store requires verified node-local image-cache evidence for: %s", strings.Join(orderedCandidates, ", "))
		}
		for _, candidate := range orderedCandidates {
			runtimeImageRef, err := s.rewriteImportedRuntimeImageRef(ctx, candidate)
			if err != nil {
				if s.Logger != nil {
					s.Logger.Printf("ignore invalid imported managed image ref for app %s candidate=%s: %v", app.ID, candidate, err)
				}
				continue
			}
			if s.Logger != nil {
				s.Logger.Printf("accept imported managed image from strict distributed builder evidence app=%s candidate=%s runtime_image=%s", app.ID, candidate, runtimeImageRef)
			}
			return candidate, runtimeImageRef, nil
		}
		return "", "", fmt.Errorf("import completed but strict distributed image store could not normalize any managed image candidate: %s", strings.Join(orderedCandidates, ", "))
	}
	if s.inspectManagedImage == nil {
		if s.imageStoreDistributedMode() && allowBuilderRegistryEvidence {
			for _, candidate := range orderedCandidates {
				runtimeImageRef, err := s.rewriteImportedRuntimeImageRef(ctx, candidate)
				if err != nil {
					if s.Logger != nil {
						s.Logger.Printf("ignore invalid imported managed image ref for app %s candidate=%s: %v", app.ID, candidate, err)
					}
					continue
				}
				if s.Logger != nil {
					s.Logger.Printf("accept imported managed image from distributed builder evidence app=%s candidate=%s runtime_image=%s", app.ID, candidate, runtimeImageRef)
				}
				return candidate, runtimeImageRef, nil
			}
		}
		return "", "", fmt.Errorf("import completed but controller image inspection is not configured, so image availability could not be confirmed for: %s", strings.Join(orderedCandidates, ", "))
	}

	var inspectErr error
	for _, candidate := range orderedCandidates {
		runtimeImageRef, err := s.rewriteImportedRuntimeImageRef(ctx, candidate)
		if err != nil {
			if s.Logger != nil {
				s.Logger.Printf("ignore invalid imported managed image ref for app %s candidate=%s: %v", app.ID, candidate, err)
			}
			continue
		}
		exists, lastErr := s.inspectManagedImageWithRetry(ctx, candidate)
		if lastErr != nil && s.Logger != nil {
			s.Logger.Printf("inspect imported managed image failed for app %s candidate=%s: %v", app.ID, candidate, lastErr)
		}
		if lastErr != nil && inspectErr == nil {
			inspectErr = fmt.Errorf("inspect image %s: %w", candidate, lastErr)
		}
		if !exists {
			if allowBuilderRegistryEvidence {
				if s.Logger != nil {
					s.Logger.Printf("accept imported managed image from builder registry evidence app=%s candidate=%s runtime_image=%s", app.ID, candidate, runtimeImageRef)
				}
				return candidate, runtimeImageRef, nil
			}
			continue
		}
		return candidate, runtimeImageRef, nil
	}
	if inspectErr != nil {
		return "", "", fmt.Errorf("import completed but managed image availability could not be confirmed: %w", inspectErr)
	}
	return "", "", fmt.Errorf(
		"import completed but managed image candidates were not confirmed in the registry after %d attempts: %s",
		s.importImageInspectAttempts(),
		strings.Join(orderedCandidates, ", "),
	)
}

func (s *Service) importUsedNodeLocalBuilderRegistry(output sourceimport.GitHubSourceImportOutput) bool {
	if strings.TrimSpace(output.ImportResult.BuildJobName) != "" {
		return true
	}
	destinationRef := strings.TrimSpace(output.ImportResult.DestinationImageRef)
	return destinationRef != "" && destinationRef != strings.TrimSpace(output.ImportResult.ImageRef)
}

func (s *Service) rewriteImportedRuntimeImageRef(ctx context.Context, imageRef string) (string, error) {
	candidate := strings.TrimSpace(imageRef)
	if candidate == "" {
		return "", fmt.Errorf("imported image reference is empty")
	}

	if s != nil && s.resolveManagedImageDigestRef != nil && !s.imageStoreStrictDistributedMode() {
		digestRef, err := s.resolveManagedImageDigestRef(ctx, candidate)
		if err != nil {
			if s.Logger != nil {
				s.Logger.Printf("skip digest pin for imported managed image %s: %v", candidate, err)
			}
		} else if strings.TrimSpace(digestRef) != "" {
			candidate = strings.TrimSpace(digestRef)
		}
	}

	return rewriteImportedImageRef(candidate, s.registryPushBase, s.registryPullBase)
}

func (s *Service) inspectManagedImageWithRetry(ctx context.Context, candidate string) (bool, error) {
	attempts := s.importImageInspectAttempts()
	delay := s.importImageInspectDelay()
	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		exists, _, err := s.inspectManagedImage(ctx, candidate)
		if err == nil && exists {
			return true, nil
		}
		if err != nil {
			lastErr = err
		} else {
			lastErr = nil
		}
		if attempt == attempts {
			break
		}
		if !sleepContext(ctx, delay) {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return false, ctxErr
			}
			return false, lastErr
		}
	}
	return false, lastErr
}

func (s *Service) importImageInspectAttempts() int {
	if s == nil || s.importImageInspectMaxAttempts <= 0 {
		return defaultImportImageInspectMaxAttempts
	}
	return s.importImageInspectMaxAttempts
}

func (s *Service) importImageInspectDelay() time.Duration {
	if s == nil || s.importImageInspectRetryDelay <= 0 {
		return defaultImportImageInspectRetryDelay
	}
	return s.importImageInspectRetryDelay
}

func restoreQueuedSourceMetadata(imported model.AppSource, queued model.AppSource) model.AppSource {
	if strings.TrimSpace(imported.Type) == "" {
		imported.Type = strings.TrimSpace(queued.Type)
	}
	if strings.TrimSpace(imported.RepoURL) == "" {
		imported.RepoURL = strings.TrimSpace(queued.RepoURL)
	}
	if strings.TrimSpace(imported.RepoBranch) == "" {
		imported.RepoBranch = strings.TrimSpace(queued.RepoBranch)
	}
	if strings.TrimSpace(imported.RepoAuthToken) == "" {
		imported.RepoAuthToken = strings.TrimSpace(queued.RepoAuthToken)
	}
	if strings.TrimSpace(imported.ImageRef) == "" {
		imported.ImageRef = strings.TrimSpace(queued.ImageRef)
	}
	if strings.TrimSpace(imported.UploadID) == "" {
		imported.UploadID = strings.TrimSpace(queued.UploadID)
	}
	if strings.TrimSpace(imported.UploadFilename) == "" {
		imported.UploadFilename = strings.TrimSpace(queued.UploadFilename)
	}
	if strings.TrimSpace(imported.ArchiveSHA256) == "" {
		imported.ArchiveSHA256 = strings.TrimSpace(queued.ArchiveSHA256)
	}
	if imported.ArchiveSizeBytes <= 0 {
		imported.ArchiveSizeBytes = queued.ArchiveSizeBytes
	}
	if strings.TrimSpace(imported.SourceDir) == "" {
		imported.SourceDir = strings.TrimSpace(queued.SourceDir)
	}
	if strings.TrimSpace(imported.BuildStrategy) == "" {
		imported.BuildStrategy = strings.TrimSpace(queued.BuildStrategy)
	}
	if strings.TrimSpace(imported.CommitSHA) == "" {
		imported.CommitSHA = strings.TrimSpace(queued.CommitSHA)
	}
	if strings.TrimSpace(imported.CommitCommittedAt) == "" {
		imported.CommitCommittedAt = strings.TrimSpace(queued.CommitCommittedAt)
	}
	if strings.TrimSpace(imported.DockerfilePath) == "" {
		imported.DockerfilePath = strings.TrimSpace(queued.DockerfilePath)
	}
	if strings.TrimSpace(imported.BuildContextDir) == "" {
		imported.BuildContextDir = strings.TrimSpace(queued.BuildContextDir)
	}
	if strings.TrimSpace(imported.DetectedProvider) == "" {
		imported.DetectedProvider = strings.TrimSpace(queued.DetectedProvider)
	}
	if strings.TrimSpace(imported.DetectedStack) == "" {
		imported.DetectedStack = strings.TrimSpace(queued.DetectedStack)
	}
	imported.ImageNameSuffix = strings.TrimSpace(queued.ImageNameSuffix)
	imported.ComposeService = strings.TrimSpace(queued.ComposeService)
	if len(queued.ComposeDependsOn) > 0 {
		imported.ComposeDependsOn = append([]string(nil), queued.ComposeDependsOn...)
	} else {
		imported.ComposeDependsOn = nil
	}
	return imported
}

func persistedOriginSourceAfterImport(desiredOrigin *model.AppSource, queuedBuild model.AppSource, importedBuild model.AppSource) *model.AppSource {
	if desiredOrigin == nil {
		origin := importedBuild
		return &origin
	}
	if originSourceShouldAdoptImportedBuild(*desiredOrigin, queuedBuild) {
		origin := restoreQueuedSourceMetadata(importedBuild, *desiredOrigin)
		return &origin
	}
	return model.CloneAppSource(desiredOrigin)
}

func originSourceShouldAdoptImportedBuild(origin model.AppSource, queuedBuild model.AppSource) bool {
	originType := strings.TrimSpace(origin.Type)
	queuedType := strings.TrimSpace(queuedBuild.Type)
	if originType == "" || queuedType == "" || originType != queuedType {
		return false
	}
	switch originType {
	case model.AppSourceTypeGitHubPublic, model.AppSourceTypeGitHubPrivate:
		return strings.EqualFold(normalizeImportSourceRepoURL(origin.RepoURL), normalizeImportSourceRepoURL(queuedBuild.RepoURL))
	case model.AppSourceTypeUpload:
		return strings.TrimSpace(origin.UploadID) != "" &&
			strings.EqualFold(strings.TrimSpace(origin.UploadID), strings.TrimSpace(queuedBuild.UploadID))
	case model.AppSourceTypeDockerImage:
		return strings.EqualFold(strings.TrimSpace(origin.ImageRef), strings.TrimSpace(queuedBuild.ImageRef))
	default:
		return false
	}
}

func normalizeImportSourceRepoURL(raw string) string {
	raw = strings.TrimSpace(strings.TrimSuffix(raw, ".git"))
	lower := strings.ToLower(raw)
	lower = strings.TrimPrefix(lower, "https://")
	lower = strings.TrimPrefix(lower, "http://")
	lower = strings.TrimPrefix(lower, "ssh://")
	lower = strings.TrimPrefix(lower, "git@github.com:")
	lower = strings.TrimPrefix(lower, "github.com/")
	return lower
}

func isLegacyTopologyBuild(source model.AppSource) bool {
	// Topology imports use a service-specific build suffix. A standalone
	// Dockerfile app can carry a Compose name solely for env suggestions.
	service := strings.TrimSpace(source.ComposeService)
	return service != "" && (source.ImageNameSuffix == service || len(source.ComposeDependsOn) > 0)
}

func (s *Service) suggestComposeServiceEnv(ctx context.Context, app model.App, source model.AppSource, builtCommit string) (sourceimport.ComposeServiceEnvSuggestion, error) {
	composeService := strings.TrimSpace(source.ComposeService)
	if composeService == "" {
		return sourceimport.ComposeServiceEnvSuggestion{}, nil
	}

	appHosts, appPorts, appPublicHosts, managedPostgresByOwner, err := s.projectComposeServiceState(app)
	if err != nil {
		return sourceimport.ComposeServiceEnvSuggestion{}, err
	}

	switch strings.TrimSpace(source.Type) {
	case model.AppSourceTypeGitHubPublic, model.AppSourceTypeGitHubPrivate:
		return s.importer.SuggestGitHubComposeServiceEnv(ctx, sourceimport.GitHubComposeServiceEnvRequest{
			RepoURL:                strings.TrimSpace(source.RepoURL),
			RepoAuthToken:          strings.TrimSpace(source.RepoAuthToken),
			Branch:                 strings.TrimSpace(source.RepoBranch),
			CommitSHA:              builtCommit,
			ComposeService:         composeService,
			AppHosts:               appHosts,
			AppPorts:               appPorts,
			AppPublicHosts:         appPublicHosts,
			ManagedPostgresByOwner: managedPostgresByOwner,
		})
	case model.AppSourceTypeUpload:
		if strings.TrimSpace(source.UploadID) == "" {
			return sourceimport.ComposeServiceEnvSuggestion{}, nil
		}
		upload, archiveBytes, err := s.Store.GetSourceUploadArchive(strings.TrimSpace(source.UploadID))
		if err != nil {
			return sourceimport.ComposeServiceEnvSuggestion{}, fmt.Errorf("load source upload %s for compose env refresh: %w", source.UploadID, err)
		}
		return s.importer.SuggestUploadedComposeServiceEnv(ctx, sourceimport.UploadComposeServiceEnvRequest{
			ArchiveFilename:        upload.Filename,
			ArchiveSHA256:          upload.SHA256,
			ArchiveSizeBytes:       upload.SizeBytes,
			ArchiveData:            archiveBytes,
			AppName:                app.Name,
			ComposeService:         composeService,
			AppHosts:               appHosts,
			AppPorts:               appPorts,
			AppPublicHosts:         appPublicHosts,
			ManagedPostgresByOwner: managedPostgresByOwner,
		})
	default:
		return sourceimport.ComposeServiceEnvSuggestion{}, nil
	}
}

func (s *Service) projectComposeServiceState(app model.App) (map[string]string, map[string]int, map[string]string, map[string]model.AppPostgresSpec, error) {
	apps, err := s.Store.ListApps(app.TenantID, false)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("list project apps for compose env refresh: %w", err)
	}

	appHosts := make(map[string]string)
	appPorts := make(map[string]int)
	appPublicHosts := make(map[string]string)
	managedPostgresByOwner := make(map[string]model.AppPostgresSpec)
	activeServices := make(map[string]bool)
	for _, candidate := range apps {
		if candidate.ProjectID != app.ProjectID || candidate.Source == nil {
			continue
		}
		composeService := strings.TrimSpace(candidate.Source.ComposeService)
		if composeService == "" {
			continue
		}
		if candidate.Spec.Replicas <= 0 && activeServices[composeService] {
			continue
		}
		if candidate.Spec.Replicas > 0 && !activeServices[composeService] {
			delete(appHosts, composeService)
			delete(appPorts, composeService)
			delete(appPublicHosts, composeService)
			delete(managedPostgresByOwner, composeService)
			activeServices[composeService] = true
		}
		if model.AppHasClusterService(candidate.Spec) {
			serviceHost := runtime.ComposeServiceAliasName(candidate.ProjectID, composeService)
			if checks := candidate.Spec.ComposeRuntime; checks != nil && checks.GitHubCanonicalServiceOnly {
				serviceHost = runtime.RuntimeAppServiceName(candidate)
			}
			if serviceHost != "" {
				appHosts[composeService] = serviceHost
				appPorts[composeService] = model.AppServicePort(candidate.Spec)
			}
		}
		if candidate.Route != nil && strings.TrimSpace(candidate.Route.Hostname) != "" {
			appPublicHosts[composeService] = strings.TrimSpace(candidate.Route.Hostname)
		}
		if postgres := appOwnedPostgresSpec(candidate); postgres != nil {
			managedPostgresByOwner[composeService] = *postgres
		}
	}
	if len(appHosts) == 0 {
		appHosts = nil
	}
	if len(managedPostgresByOwner) == 0 {
		managedPostgresByOwner = nil
	}
	if len(appPublicHosts) == 0 {
		appPublicHosts = nil
	}
	if appHosts == nil && appPublicHosts == nil && managedPostgresByOwner == nil {
		return nil, nil, nil, nil, nil
	}
	return appHosts, appPorts, appPublicHosts, managedPostgresByOwner, nil
}

func appOwnedPostgresSpec(app model.App) *model.AppPostgresSpec {
	for _, service := range app.BackingServices {
		if service.Type != model.BackingServiceTypePostgres || service.Spec.Postgres == nil {
			continue
		}
		return model.CloneAppPostgresSpec(service.Spec.Postgres)
	}
	return nil
}

func cloneImportSpec(spec model.AppSpec) model.AppSpec {
	out := spec
	out.ComposeRuntime = spec.ComposeRuntime.DeepCopy()
	if len(spec.Command) > 0 {
		out.Command = append([]string(nil), spec.Command...)
	}
	if len(spec.Args) > 0 {
		out.Args = append([]string(nil), spec.Args...)
	}
	if len(spec.Ports) > 0 {
		out.Ports = append([]int(nil), spec.Ports...)
	}
	if len(spec.Env) > 0 {
		out.Env = make(map[string]string, len(spec.Env))
		for key, value := range spec.Env {
			out.Env[key] = value
		}
	}
	if len(spec.Files) > 0 {
		out.Files = append([]model.AppFile(nil), spec.Files...)
	}
	if spec.Workspace != nil {
		workspace := *spec.Workspace
		out.Workspace = &workspace
	}
	if spec.PersistentStorage != nil {
		storage := *spec.PersistentStorage
		if len(spec.PersistentStorage.Mounts) > 0 {
			storage.Mounts = append([]model.AppPersistentStorageMount(nil), spec.PersistentStorage.Mounts...)
		}
		out.PersistentStorage = &storage
	}
	if spec.Postgres != nil {
		out.Postgres = model.CloneAppPostgresSpec(spec.Postgres)
	}
	return out
}

func rewriteImportedImageRef(imageRef, pushBase, pullBase string) (string, error) {
	imageRef = strings.TrimSpace(imageRef)
	pushBase = strings.Trim(strings.TrimSpace(pushBase), "/")
	pullBase = strings.Trim(strings.TrimSpace(pullBase), "/")
	if imageRef == "" {
		return "", fmt.Errorf("imported image reference is empty")
	}
	if pullBase == "" || pullBase == pushBase {
		return imageRef, nil
	}
	if pushBase == "" {
		return imageRef, nil
	}
	prefix := pushBase + "/"
	if !strings.HasPrefix(imageRef, prefix) {
		return "", fmt.Errorf("imported image %q does not match configured registry push base %q", imageRef, pushBase)
	}
	return pullBase + "/" + strings.TrimPrefix(imageRef, prefix), nil
}

func controllerReachableImportImageRef(imageRef, pushBase, pullBase string) string {
	imageRef = strings.TrimSpace(imageRef)
	pushBase = strings.Trim(strings.TrimSpace(pushBase), "/")
	pullBase = strings.Trim(strings.TrimSpace(pullBase), "/")
	if imageRef == "" || pushBase == "" || pullBase == "" || pullBase == pushBase {
		return imageRef
	}
	prefix := pullBase + "/"
	if !strings.HasPrefix(imageRef, prefix) {
		return imageRef
	}
	return pushBase + "/" + strings.TrimPrefix(imageRef, prefix)
}
