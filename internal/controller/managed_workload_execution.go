package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/operationexecution"
	"fugue/internal/releaseflow"
	"fugue/internal/runtime"
	"fugue/internal/store"
)

// The plan lives for one execution attempt. The final write still checks the
// operation identity and records migration evidence in the durable ledger.
type managedWorkloadPlan struct {
	current, desired              model.App
	currentScheduling, scheduling runtime.SchedulingConstraints
	postgresPlacements            map[string][]runtime.SchedulingConstraints
	completionDesiredSpec         *model.AppSpec
	imagePreflightVerified        bool
	safeRollout                   *safeRolloutState
}

func (s *Service) prepareManagedWorkload(ctx context.Context, op model.Operation, currentApp model.App, timer *operationexecution.Timer) (*managedWorkloadPlan, error) {
	app := currentApp
	var completionDesiredSpec *model.AppSpec
	// A migration cutover may only be recorded after the same operation's
	// target-image preflight succeeded. The boolean is deliberately ephemeral;
	// the durable proof is written into the migration ledger by the gate below.
	imagePreflightVerified := false
	switch op.Type {
	case model.OperationTypeDeploy:
		app.Spec = *op.DesiredSpec
		buildSource := model.AppBuildSource(app)
		if op.DesiredSource != nil {
			buildSource = model.CloneAppSource(op.DesiredSource)
		}
		originSource := model.AppOriginSource(app)
		if op.DesiredOriginSource != nil {
			originSource = model.CloneAppSource(op.DesiredOriginSource)
		}
		model.SetAppSourceState(&app, originSource, buildSource)
		// Live PostgreSQL placement is persisted only by the idle managed-app
		// reconciliation path. An active deploy must not fold a separately
		// observed placement into its generic completion transaction.
	case model.OperationTypeScale:
		if op.DesiredReplicas == nil {
			return nil, fmt.Errorf("scale operation %s missing desired replicas", op.ID)
		}
		app.Spec.Replicas = *op.DesiredReplicas
	case model.OperationTypeDelete:
	case model.OperationTypeMigrate:
		if op.DesiredSpec != nil {
			if model.AppPersistentStorageSpecUsesMovableRWO(op.DesiredSpec.PersistentStorage) &&
				currentApp.Spec.PersistentStorage != nil && !model.AppPersistentStorageSpecIsMigratable(currentApp.Spec.PersistentStorage) &&
				!store.PermitsStoppedDedicatedPVCMigration(currentApp, op.DesiredSpec) {
				return nil, fmt.Errorf("offline migration source changed since preflight; refusing volume copy")
			}
			app.Spec = migrateDesiredSpecForManagedOperation(currentApp, *op.DesiredSpec)
			completionDesiredSpec = cloneControllerAppSpec(&app.Spec)
		} else {
			if op.TargetRuntimeID == "" {
				return nil, fmt.Errorf("migrate operation %s missing target runtime", op.ID)
			}
			app.Spec.RuntimeID = op.TargetRuntimeID
		}
		// A move owns placement only. Rebase it onto the latest stable source so
		// a queued migration cannot roll back an intervening deploy or build.
		model.SetAppSourceState(&app, model.AppOriginSource(currentApp), model.AppBuildSource(currentApp))

	}
	if op.Type != model.OperationTypeDelete {
		if normalized, changed := s.normalizeManagedAppRuntimeImageRefs(app); changed {
			app = normalized
			if op.Type == model.OperationTypeDeploy || op.Type == model.OperationTypeMigrate {
				completionDesiredSpec = cloneControllerAppSpec(&app.Spec)
			}
		}
	}
	if ps := app.Spec.PersistentStorage; ps != nil && ps.StorageReservation != "" && !s.Config.KubectlApply && op.Type != model.OperationTypeDelete {
		return nil, fmt.Errorf("storage capacity requires a controller with Kubernetes apply and claim verification")
	}
	timer.Mark("prepare_operation")

	if err := s.ensureOperationStillActiveContext(ctx, op.ID); err != nil {
		return nil, err
	}
	timer.Mark("operation_active_check")

	app, err := store.OverlayDesiredManagedPostgres(app)
	if err != nil {
		return nil, fmt.Errorf("overlay desired managed postgres state for app %s: %w", app.ID, err)
	}
	timer.Mark("overlay_postgres")
	postgresPlacements, err := s.managedPostgresPlacements(ctx, app)
	if err != nil {
		return nil, fmt.Errorf("resolve managed postgres placements for app %s: %w", app.ID, err)
	}
	timer.Mark("postgres_placement")
	if s.Config.KubectlApply && op.Type == model.OperationTypeMigrate {
		prepared, changed, prepareErr := s.prepareMigrationStoragePlacement(ctx, op, currentApp, app)
		if prepareErr != nil {
			return nil, prepareErr
		}
		app = prepared
		if changed {
			completionDesiredSpec = cloneControllerAppSpec(&app.Spec)
		}
	}

	scheduling, err := s.managedSchedulingConstraintsForApp(ctx, app)
	if err != nil {
		return nil, err
	}
	currentScheduling := scheduling
	if op.Type == model.OperationTypeMigrate {
		currentScheduling, err = s.managedSchedulingConstraintsForApp(ctx, currentApp)
		if err != nil {
			return nil, err
		}
	}
	baseScheduling := scheduling
	app = s.appWithResolvedLaunchOverride(ctx, app)

	timer.Mark("scheduling")
	scheduling, err = s.validateWorkloadScheduling(ctx, op, currentApp, &app, currentScheduling, baseScheduling)
	if err != nil {
		return nil, err
	}
	timer.Mark("zero_downtime_rollout_preflight")
	// Starting a stopped workload (including after an offline volume move)
	// needs the same asynchronous image prerequisite as deploy/migrate. Run it
	// with the operation identity before the lower-level reconcile, which has
	// no operation to requeue. ensureDeployableImage skips replicas <= 0, so a
	// stop never depends on registry/cache availability.
	if op.Type == model.OperationTypeDeploy || op.Type == model.OperationTypeMigrate || op.Type == model.OperationTypeScale {
		if err := s.ensureDeployableImage(ctx, op, app, scheduling); err != nil {
			return nil, err
		}
		if op.Type == model.OperationTypeMigrate && app.Spec.Replicas > 0 &&
			s.deployImageAvailabilityCheckEnabled() && strings.TrimSpace(s.managedDeployImageRef(app)) != "" {
			// ensureDeployableImage is a no-op when no registry/distributed
			// inspector is configured. Do not mislabel that path as verified
			// image replication in the migration ledger.
			imagePreflightVerified = true
		}
		timer.Mark("image_ready")
	}

	if s.Config.KubectlApply && (op.Type == model.OperationTypeDeploy || op.Type == model.OperationTypeMigrate) {
		preparedApp, changed, err := s.prepareMovableRWOStorageForOperation(ctx, op, currentApp, app, scheduling)
		if err != nil {
			return nil, fmt.Errorf("prepare movable RWO storage for app %s: %w", app.ID, err)
		}

		app = preparedApp
		if changed {
			completionDesiredSpec = cloneControllerAppSpec(&app.Spec)
		}
	}
	timer.Mark("movable_rwo_storage")
	// Storage preparation can change placement. Re-evaluate the same safety
	// policy against the resulting app before creating a candidate.
	scheduling, err = s.validateWorkloadScheduling(ctx, op, currentApp, &app, currentScheduling, baseScheduling)
	if err != nil {
		return nil, err
	}
	timer.Mark("zero_downtime_rollout_revalidation")

	if err := s.refuseRightSizingDowntimeIfNeeded(ctx, op, app, scheduling, postgresPlacements); err != nil {
		return nil, err
	}
	timer.Mark("right_sizing_downtime_guard")

	safeRollout, err := s.prepareSafeZeroDowntimeRollout(ctx, op, currentApp, app, scheduling)
	if err != nil {
		return nil, err
	}
	timer.Mark("safe_rollout_prepare")
	return &managedWorkloadPlan{
		current: currentApp, desired: app, currentScheduling: currentScheduling, scheduling: scheduling,
		postgresPlacements: postgresPlacements, completionDesiredSpec: completionDesiredSpec,
		imagePreflightVerified: imagePreflightVerified, safeRollout: safeRollout,
	}, nil
}

func (s *Service) validateWorkloadScheduling(ctx context.Context, op model.Operation, current model.App, desired *model.App, previous, base runtime.SchedulingConstraints) (runtime.SchedulingConstraints, error) {
	desired.Spec.RolloutIntent = rolloutIntentForManagedOperation(op, current, *desired)
	if err := s.applyManagedMigrationOnlineRolloutIntent(op, current, desired); err != nil {
		return base, err
	}
	scheduling := s.onlineDurableRolloutScheduling(ctx, current, *desired, base)
	return scheduling, s.refuseNonZeroDowntimeRolloutWithScheduling(ctx, op, current, *desired, previous, scheduling, "")
}

func (s *Service) executeManagedWorkload(ctx context.Context, op model.Operation, plan *managedWorkloadPlan, timer *operationexecution.Timer) error {
	app, scheduling := plan.desired, plan.scheduling
	safeRollout := plan.safeRollout
	bundle, err := s.Renderer.RenderAppBundleWithPlacements(app, scheduling, plan.postgresPlacements)
	if err != nil {
		return fmt.Errorf("render manifest for app %s: %w", app.ID, err)
	}
	timer.Mark("render_bundle")
	var unlockCapacityDomain func()
	var releaseCapacity func(string)
	if s.Config.KubectlApply && app.Spec.Replicas > 0 &&
		(op.Type == model.OperationTypeDeploy || op.Type == model.OperationTypeMigrate) {
		unlockCapacityDomain, err = s.lockManagedRolloutCapacityDomainContext(ctx, scheduling, op.ID)
		if err != nil {
			return err
		}
		heldAt := time.Now()
		releaseCapacity = func(reason string) {
			if unlockCapacityDomain == nil {
				return
			}
			unlockCapacityDomain()
			unlockCapacityDomain = nil
			if s.Logger != nil {
				s.Logger.Printf("rollout capacity lock released operation=%s app=%s reason=%s hold_ms=%d", op.ID, app.ID, reason, time.Since(heldAt).Milliseconds())
			}
		}
		defer releaseCapacity("operation_exit")
		timer.Mark("rollout_capacity_lock")
	}

	if s.Config.KubectlApply && op.Type == model.OperationTypeDelete {
		if err := s.deleteManagedAppDesiredState(ctx, app); err != nil {
			return fmt.Errorf("delete managed app desired state %s: %w", app.ID, err)
		}
		timer.Mark("delete_desired_state")
	} else if s.Config.KubectlApply {
		bundle, err = s.Renderer.RenderManagedAppBundle(app, scheduling)
		if err != nil {
			return fmt.Errorf("render managed app manifest for app %s: %w", app.ID, err)
		}

		if err := s.applyManagedWorkload(ctx, op, plan, timer, releaseCapacity); err != nil {
			return err
		}
		if safeRollout != nil && safeRollout.StableAlignmentAllowed {
			if releaseCapacity != nil && unlockCapacityDomain == nil {
				releaseAlign, lockErr := s.lockManagedRolloutCapacityDomainContext(ctx, scheduling, op.ID)
				if lockErr != nil {
					return fmt.Errorf("wait for alignment admission after safe rollout %s: %w", app.ID, lockErr)
				}
				defer releaseAlign()
				if err := s.ensureOperationStillActiveContext(ctx, op.ID); err != nil {
					return err
				}
			}

			if err := s.alignManagedWorkload(ctx, op, plan, timer); err != nil {
				return err
			}
		} else if safeRollout != nil {
			return safeRolloutTrafficPending(ctx)
		}
	}
	if safeRollout != nil && s.Config.KubectlApply && !safeRollout.ServingVerified {
		return safeRolloutTrafficPending(ctx)
	}

	return s.finishManagedWorkload(ctx, op, plan, timer, bundle)
}

func (s *Service) applyManagedWorkload(ctx context.Context, op model.Operation, plan *managedWorkloadPlan, timer *operationexecution.Timer, releaseCapacity func(string)) error {
	app, currentApp := plan.desired, plan.current
	scheduling, postgresPlacements := plan.scheduling, plan.postgresPlacements
	safeRollout := plan.safeRollout
	if (op.Type == model.OperationTypeDeploy || op.Type == model.OperationTypeMigrate) &&
		(safeRollout == nil || !safeRollout.AlreadyPromoted) {
		// A resumed promotion already consumed the candidate surge.
		// The canonical apply has its own live admission guard.
		if err := s.preflightManagedAppZeroDowntimeRolloutCapacity(ctx, app, scheduling); err != nil {
			return fmt.Errorf("preflight managed app rollout capacity %s: %w", app.ID, err)
		}
		timer.Mark("capacity_preflight")
	}
	applyCtx := withManagedAppApplySource(ctx, managedAppApplySourceOperation, op.ID)
	if safeRollout != nil {
		if err := s.applySafeZeroDowntimeCandidateRevision(applyCtx, op, safeRollout, scheduling, postgresPlacements); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if safeRollout.Resumed {
				return fmt.Errorf("verify resumed revision without changing traffic: %w", err)
			}
			if rollbackErr := s.abortSafeZeroDowntimeRollout(ctx, op, safeRollout, err.Error()); rollbackErr != nil {
				return fmt.Errorf("apply safe rollout candidate revision %s: %w; safe rollout restore failed: %v", app.ID, err, rollbackErr)
			}
			return fmt.Errorf("apply safe rollout candidate revision %s: %w", app.ID, err)
		}
	} else {
		appliedApp, err := s.applyManagedAppDesiredStateResult(applyCtx, app, scheduling)
		if safeRolloutPolicyUpdateCanComplete(op, currentApp, err) {
			s.recordSafeRolloutReleaseStep(op, app, "stable_alignment", model.ReleaseStepStatusSkipped, "rollout policy recorded while promoted executable serves and original connections drain", "", map[string]any{"error": err.Error()})
			return nil
		}
		if err != nil {
			return fmt.Errorf("apply managed app desired state %s: %w", app.ID, err)
		}
		app = appliedApp
		plan.desired = appliedApp
	}
	timer.Mark("apply_desired_state")
	if op.Type == model.OperationTypeDeploy || op.Type == model.OperationTypeMigrate {
		s.markReleaseAttemptRolloutWaiting(op, app)
	}
	var rolloutResult releaseflow.RolloutReadinessResult
	var handoff *rolloutCapacityHandoff
	if safeRollout != nil {
		rolloutResult = s.waitForManagedAppRevisionRolloutResultWithScheduling(ctx, app, op.ID, scheduling, safeRolloutCandidateRevision(safeRollout.Candidate.ID))
	} else {
		waitCtx := ctx
		if releaseCapacity != nil && canHandOffRolloutCapacity(op, currentApp, app) {
			waitCtx, handoff = withRolloutCapacityHandoff(ctx, releaseCapacity)
		}
		rolloutResult = s.waitForManagedAppRolloutResultWithScheduling(waitCtx, app, op, scheduling)
	}
	s.recordRolloutReadinessResultStep(op, app, rolloutResult)

	if err := rolloutResult.Error(); err != nil {
		return s.restoreManagedWorkload(ctx, op, plan, err, handoff != nil && handoff.done)
	}
	timer.Mark("rollout_wait")
	if op.Type == model.OperationTypeDeploy || op.Type == model.OperationTypeMigrate {
		backingServiceDeployments := runtime.ManagedBackingServiceDeploymentsWithPlacements(
			app,
			scheduling,
			postgresPlacements,
		)
		backingServiceDeployments = managedPostgresStorageConvergenceDeployments(
			currentApp,
			backingServiceDeployments,
		)
		if err := s.waitForManagedPostgresStorageConvergenceForDeployments(
			ctx,
			op.ID,
			runtime.NamespaceForTenant(app.TenantID),
			backingServiceDeployments,
		); err != nil {
			if safeRollout != nil {
				if rollbackErr := s.abortSafeZeroDowntimeRollout(ctx, op, safeRollout, err.Error()); rollbackErr != nil {
					return fmt.Errorf("wait for managed postgres storage convergence %s: %w; safe rollout restore failed: %v", app.ID, err, rollbackErr)
				}
			}
			return fmt.Errorf("wait for managed postgres storage convergence %s: %w", app.ID, err)
		}
		timer.Mark("postgres_storage_convergence")
	}
	if safeRollout != nil && safeRollout.Candidate.RevisionWorkload != nil && releaseCapacity != nil {
		releaseCapacity("traffic_publication_wait")
	}
	rolloutErr := s.completeSafeZeroDowntimeRollout(ctx, op, safeRollout)
	timer.Mark("traffic_publication_wait")
	if rolloutErr != nil {
		return rolloutErr
	}
	return nil
}

func (s *Service) restoreManagedWorkload(ctx context.Context, op model.Operation, plan *managedWorkloadPlan, err error, capacityReleased bool) error {
	app, currentApp := plan.desired, plan.current
	safeRollout, currentScheduling := plan.safeRollout, plan.currentScheduling
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if safeRollout != nil {
		if rollbackErr := s.abortSafeZeroDowntimeRollout(ctx, op, safeRollout, err.Error()); rollbackErr != nil {
			return fmt.Errorf("wait for managed app rollout %s: %w; safe rollout restore failed: %v", app.ID, err, rollbackErr)
		}
	} else if failedManagedAppRolloutNeedsRestore(op, currentApp) {
		// A compensating Deployment update can create its own surge.
		// Rejoin normal admission serialization before restoring.
		if capacityReleased {
			releaseRestore, lockErr := s.lockManagedRolloutCapacityDomainContext(ctx, currentScheduling, op.ID)
			if lockErr != nil {
				return fmt.Errorf("wait for restore admission after managed app rollout %s: %w", app.ID, lockErr)
			}
			defer releaseRestore()
			if err := s.ensureOperationStillActiveContext(ctx, op.ID); err != nil {
				return err
			}
		}
		if rollbackErr := s.restoreFailedManagedAppRollout(ctx, op, currentApp, currentScheduling, err); rollbackErr != nil {
			return fmt.Errorf("wait for managed app rollout %s: %w; previous release restore failed: %v", app.ID, err, rollbackErr)
		}
	}
	return fmt.Errorf("wait for managed app rollout %s: %w", app.ID, err)
}

func (s *Service) alignManagedWorkload(ctx context.Context, op model.Operation, plan *managedWorkloadPlan, timer *operationexecution.Timer) error {
	app, scheduling, safeRollout := plan.desired, plan.scheduling, plan.safeRollout
	applyCtx := withManagedAppApplySource(ctx, managedAppApplySourceOperation, op.ID)
	s.retireHistoricalRevisionsDuringHandoff(ctx, op, safeRollout)
	alignedApp, err := s.applyManagedAppDesiredStateResult(applyCtx, app, scheduling)
	if errors.Is(err, errSafeCanonicalHandoffPending) {
		return s.waitForSafeRolloutCanonicalHandoff(ctx, op, app, safeRollout.Candidate.ID, err)
	}
	if err != nil {
		return fmt.Errorf("align managed app desired state after safe rollout %s: %w", app.ID, err)
	}
	app = alignedApp
	plan.desired = alignedApp
	alignmentResult := s.waitForManagedAppRolloutResultWithScheduling(ctx, app, op, scheduling)
	if err := alignmentResult.Error(); err != nil {
		if ctx.Err() == nil && alignmentResult.SchedulingReason != "" && alignmentResult.PodFailureReason == "" &&
			s.verifyPromotedServingDuringCanonicalWait(ctx, app, safeRollout, scheduling) == nil {
			s.recordSafeRolloutReleaseStep(op, app, "stable_alignment", model.ReleaseStepStatusSkipped,
				"promoted revision serves all endpoints; canonical replica scheduling deferred to reconciliation", safeRollout.Candidate.ID,
				map[string]any{"scheduling_reason": alignmentResult.SchedulingReason})
			return nil
		}
		s.recordRolloutReadinessResultStep(op, app, alignmentResult)
		return fmt.Errorf("wait for managed app alignment after safe rollout %s: %w", app.ID, err)
	}
	s.recordRolloutReadinessResultStep(op, app, alignmentResult)
	timer.Mark("stable_alignment_wait")
	// The first apply keeps Services on the independent revision
	// while the drained canonical Deployment rolls. A second pass
	// restores canonical selectors only once it is ready.
	if _, err := s.applyManagedAppDesiredStateResult(applyCtx, app, scheduling); err != nil {
		if errors.Is(err, errSafeCanonicalHandoffPending) {
			return s.waitForSafeRolloutCanonicalHandoff(ctx, op, app, safeRollout.Candidate.ID, err)
		}
		return fmt.Errorf("finish canonical service handoff: %w", err)
	}

	if err := s.recordSafeRolloutCanonicalEdgeWait(ctx, op); err != nil {
		return err
	}
	stableReleaseAligned, err := s.alignSafeRolloutPromotedStableRelease(ctx, op, safeRollout)
	if err != nil {
		return err
	}
	if !stableReleaseAligned {
		s.recordSafeRolloutReleaseStep(op, app, "stable_alignment", model.ReleaseStepStatusRunning, "stable desired state aligned but edge route bundle has not confirmed canonical stable release yet", safeRollout.Candidate.ID, nil)
		return errSafeRolloutCanonicalEdgePending
	}
	s.recordSafeRolloutReleaseStep(op, app, "stable_alignment", model.ReleaseStepStatusCompleted, "stable desired state aligned after edge route confirmation", safeRollout.Candidate.ID, nil)
	s.finalizeSafeZeroDowntimePreviousRetire(ctx, op, safeRollout)

	return nil
}

func (s *Service) finishManagedWorkload(ctx context.Context, op model.Operation, plan *managedWorkloadPlan, timer *operationexecution.Timer, bundle runtime.Bundle) error {
	app := plan.desired
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.ensureOperationStillActiveContext(ctx, op.ID); err != nil {
		return err
	}
	timer.Mark("final_active_check")
	if op.Type == model.OperationTypeMigrate {
		if _, gateErr := s.verifyManagedAppMigrationCutover(ctx, op, app, plan.imagePreflightVerified); gateErr != nil {
			return fmt.Errorf("migration cutover gate for app %s: %w", app.ID, gateErr)
		}
		timer.Mark("migration_cutover_gate")
	}

	message := fmt.Sprintf("managed app reconciled in namespace %s", bundle.TenantNamespace)
	if op.Type == model.OperationTypeDelete {
		message = fmt.Sprintf("managed app deleted from namespace %s", bundle.TenantNamespace)
	}
	completed, err := s.finalizeManagedOperation(ctx, op, model.OperationStatusCompleted, func() (model.Operation, error) {
		return s.Store.CompleteManagedOperationGuarded(op, nil, bundle.ManifestPath, message, plan.completionDesiredSpec, op.DesiredSource, nil)
	})
	if err != nil {
		if op.Type == model.OperationTypeMigrate {
			s.recordManagedMigrationCompletionFailure(op, app, "migration operation completion failed: "+err.Error())
		}
		return fmt.Errorf("complete operation %s: %w", op.ID, err)
	}
	timer.Mark("complete_operation")
	s.logOperationAppEvent("completed", "info", completed, app, message, map[string]any{
		"elapsed_ms": operationElapsedMilliseconds(completed, time.Now().UTC()),
	})
	if op.Type == model.OperationTypeDeploy {
		s.completeReleaseAttemptForOperation(completed, app, message)
		deployedApp, appErr := s.Store.GetApp(app.ID)
		if appErr != nil {
			if s.Logger != nil {
				s.Logger.Printf("reload deployed app %s after completion failed: %v", app.ID, appErr)
			}
		} else {
			runPostOperationMaintenance(ctx, s.Logger, fmt.Sprintf("post-deploy image maintenance for app=%s tenant=%s", deployedApp.ID, deployedApp.TenantID), func(ctx context.Context) error {
				var errs []error
				if err := s.pruneExcessManagedAppImages(ctx, deployedApp); err != nil {
					errs = append(errs, fmt.Errorf("prune excess managed app images: %w", err))
				}
				if err := s.syncTenantBillingImageStorage(ctx, deployedApp.TenantID); err != nil {
					errs = append(errs, fmt.Errorf("sync billing image storage: %w", err))
				}
				return errors.Join(errs...)
			})
		}
		timer.Mark("post_deploy_cleanup")
	}
	if op.Type == model.OperationTypeDelete {
		runPostOperationMaintenance(ctx, s.Logger, fmt.Sprintf("post-delete image maintenance for app=%s tenant=%s", app.ID, app.TenantID), func(ctx context.Context) error {
			var errs []error
			if err := s.cleanupDeletedAppImages(ctx, app); err != nil {
				errs = append(errs, fmt.Errorf("cleanup deleted app images: %w", err))
			}
			if err := s.syncTenantBillingImageStorage(ctx, app.TenantID); err != nil {
				errs = append(errs, fmt.Errorf("sync billing image storage: %w", err))
			}
			return errors.Join(errs...)
		})
		timer.Mark("post_delete_cleanup")
	}
	s.Logger.Printf("operation %s completed on managed runtime; manifest=%s", op.ID, bundle.ManifestPath)
	return nil
}
