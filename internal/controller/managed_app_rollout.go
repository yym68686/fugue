package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/releaseflow"
	"fugue/internal/runtime"
)

const (
	managedAppEvictedPodRetention        = 24 * time.Hour
	managedAppEvictedPodBatchLimit       = 8
	managedAppSchedulingBlockGracePeriod = 30 * time.Second
)

type rolloutSchedulingBlockTracker struct {
	firstObservedAt time.Time
}

func (tracker *rolloutSchedulingBlockTracker) observe(now time.Time, message string) error {
	message = strings.TrimSpace(message)
	if message == "" {
		tracker.firstObservedAt = time.Time{}
		return nil
	}
	if now.IsZero() {
		now = time.Now()
	}
	if tracker.firstObservedAt.IsZero() || now.Before(tracker.firstObservedAt) {
		tracker.firstObservedAt = now
		return nil
	}
	if now.Sub(tracker.firstObservedAt) < managedAppSchedulingBlockGracePeriod {
		return nil
	}
	return fmt.Errorf(
		"rollout scheduling blocked for %s: %s",
		managedAppSchedulingBlockGracePeriod,
		message,
	)
}

func (s *Service) rolloutObservationTime() time.Time {
	if s != nil && s.now != nil {
		return s.now()
	}
	return time.Now()
}

func (s *Service) waitForManagedAppRollout(ctx context.Context, app model.App, operationID string) error {
	scheduling, err := s.managedSchedulingConstraintsForApp(ctx, app)
	if err != nil {
		return err
	}
	return s.waitForManagedAppRolloutWithScheduling(ctx, app, operationID, scheduling)
}

func (s *Service) waitForManagedAppRolloutWithScheduling(
	ctx context.Context,
	app model.App,
	operationID string,
	scheduling runtime.SchedulingConstraints,
) error {
	result := s.waitForManagedAppRolloutResultWithScheduling(ctx, app, operationID, scheduling)
	return result.Error()
}

func (s *Service) waitForManagedAppRolloutResultWithScheduling(
	ctx context.Context,
	app model.App,
	operationID string,
	scheduling runtime.SchedulingConstraints,
) releaseflow.RolloutReadinessResult {
	app = s.Renderer.PrepareApp(app)
	result := releaseflow.RolloutReadinessResult{
		AppID:              app.ID,
		OperationID:        operationID,
		ExpectedReleaseKey: s.expectedManagedAppReleaseKey(app, scheduling),
		Phase:              "rollout_wait",
	}
	err := retryRolloutPersistenceObservation(ctx, func() error { return s.waitForManagedAppRolloutErrorWithScheduling(ctx, app, operationID, scheduling) })
	if err != nil {
		result.Err = err
		result.Message = err.Error()
		result.Phase = rolloutReadinessFailurePhase(err)
		result.SchedulingReason = rolloutReadinessSchedulingReason(err)
		result.PodFailureReason = rolloutReadinessPodFailureReason(err)
		return result
	}
	result.Ready = true
	result.Phase = "ready"
	result.Message = "managed app rollout ready"
	return result
}

func (s *Service) waitForManagedAppRevisionRolloutResultWithScheduling(
	ctx context.Context,
	app model.App,
	operationID string,
	scheduling runtime.SchedulingConstraints,
	revision runtime.AppRevisionRenderOptions,
) releaseflow.RolloutReadinessResult {
	app = s.Renderer.PrepareApp(app)
	expectedDeployment, found := s.expectedManagedAppRevisionDeployment(app, scheduling, revision)
	expectedName := strings.TrimSpace(expectedDeployment.Metadata.Name)
	result := releaseflow.RolloutReadinessResult{
		AppID:              app.ID,
		OperationID:        operationID,
		ExpectedReleaseKey: deploymentReleaseKey(expectedDeployment),
		Phase:              "candidate_rollout_wait",
	}
	if !found {
		result.Err = fmt.Errorf("candidate revision deployment was not rendered")
		result.Message = result.Err.Error()
		return result
	}
	err := retryRolloutPersistenceObservation(ctx, func() error {
		return s.waitForManagedAppRevisionRolloutErrorWithScheduling(ctx, app, operationID, scheduling, revision, expectedDeployment)
	})
	if err != nil {
		result.Err = err
		result.Message = err.Error()
		result.Phase = rolloutReadinessFailurePhase(err)
		if result.Phase == "rollout_wait" {
			result.Phase = "candidate_rollout_wait"
		}
		result.SchedulingReason = rolloutReadinessSchedulingReason(err)
		result.PodFailureReason = rolloutReadinessPodFailureReason(err)
		return result
	}
	result.Ready = true
	result.Phase = "candidate_ready"
	result.Message = "candidate revision rollout ready"
	if result.ExpectedReleaseKey == "" {
		result.ExpectedReleaseKey = expectedName
	}
	return result
}

func (s *Service) waitForManagedAppRevisionRolloutErrorWithScheduling(
	ctx context.Context,
	app model.App,
	operationID string,
	scheduling runtime.SchedulingConstraints,
	revision runtime.AppRevisionRenderOptions,
	expectedDeployment kubeDeployment,
) error {
	client, err := s.kubeClient()
	if err != nil {
		return fmt.Errorf("initialize kubernetes candidate revision rollout client: %w", err)
	}
	app = s.Renderer.PrepareApp(app)
	expectedName := strings.TrimSpace(expectedDeployment.Metadata.Name)
	expectedReleaseKey := deploymentReleaseKey(expectedDeployment)
	expectedImage := strings.TrimSpace(app.Spec.Image)
	waitCtx, cancel := context.WithTimeout(ctx, s.Config.ManagedAppRolloutTimeout)
	defer cancel()

	interval := 2 * time.Second
	if s.Config.PollInterval > interval {
		interval = s.Config.PollInterval
	}
	namespace := runtime.NamespaceForTenant(app.TenantID)
	lastMessage := ""
	schedulingBlock := rolloutSchedulingBlockTracker{}
	volumeBlock := rolloutVolumeBlockTracker{}
	startup := candidateStartupObservation{}
	waitForNextSignal := func(targets []kubeWatchTarget) error {
		if err := client.waitForAnyObjectEvent(waitCtx, targets, interval); err != nil {
			if lastMessage != "" {
				return fmt.Errorf("wait for candidate revision deployment rollout %s/%s: %w (%s)", namespace, expectedName, err, lastMessage)
			}
			return fmt.Errorf("wait for candidate revision deployment rollout %s/%s: %w", namespace, expectedName, err)
		}
		return nil
	}
	for {
		if strings.TrimSpace(operationID) != "" {
			if err := s.ensureOperationStillActiveContext(waitCtx, operationID); err != nil {
				return err
			}
		}
		deployment, found, err := client.getDeployment(waitCtx, namespace, expectedName)
		if err != nil {
			return fmt.Errorf("read candidate revision deployment rollout for %s/%s: %w", namespace, expectedName, err)
		}
		ready, message, err := deploymentRolloutReady(deployment, found, app.Spec.Replicas, expectedName, expectedReleaseKey, expectedImage)
		if err != nil {
			return err
		}
		watchTargets := rolloutWatchTargets(namespace, expectedName, deployment, found)
		blockingMessage := ""
		volumePod, volumeMessage := "", ""
		if found && app.Spec.Replicas > 0 && deploymentTargetsExpectedRollout(deployment, expectedReleaseKey, expectedImage) {
			podSnapshot, err := client.listPodSnapshotBySelector(waitCtx, namespace, managedAppRevisionPodLabelSelector(app, revision))
			pods := podSnapshot.Items
			if err != nil {
				if !isKubernetesResourceNotFound(err) && !strings.Contains(strings.ToLower(err.Error()), "status=403") {
					return fmt.Errorf("list candidate revision pods for %s/%s: %w", namespace, expectedName, err)
				}
				pods = nil
			}
			if err == nil {
				watchTargets = append(watchTargets, managedAppRevisionPodRolloutWatchTargets(namespace, app, revision, podSnapshot.Metadata.ResourceVersion)...)
				ready = ready && candidateStartupPodsReady(pods, deployment, app.Spec.Replicas)
			}
			if len(pods) > 0 {
				volumePod, volumeMessage = deploymentVolumeBlockMessage(waitCtx, client, namespace, pods, deployment, s.rolloutObservationTime())
				failureMessage, err := s.candidateStartupFailureMessage(waitCtx, app, operationID, deployment, pods, &startup)
				if err != nil {
					return err
				}
				if failureMessage != "" {
					primaryEvidenceID := s.captureDeploymentRolloutFailureEvidence(waitCtx, client, app, operationID, namespace, deployment, pods, failureMessage)
					if strings.TrimSpace(primaryEvidenceID) != "" {
						failureMessage = fmt.Sprintf("%s (primary_evidence_id=%s)", failureMessage, primaryEvidenceID)
					}
					return fmt.Errorf("candidate revision %s/%s rollout failed: %s", namespace, expectedName, failureMessage)
				}
				if blockingMessage = deploymentTemplatePodSchedulingBlockMessage(pods, deployment); blockingMessage != "" {
					message = blockingMessage
				}
			}
		}
		if err := volumeBlock.observe(s.rolloutObservationTime(), volumePod, volumeMessage); err != nil {
			s.captureKubernetesEventsEvidence(waitCtx, client, app, operationID, namespace, "Pod", volumeBlock.podName)
			return err
		}
		if volumeMessage != "" {
			message = volumeMessage
		}
		if err := schedulingBlock.observe(s.rolloutObservationTime(), blockingMessage); err != nil {
			return fmt.Errorf("candidate revision %s/%s rollout failed: %w", namespace, expectedName, err)
		}
		if ready {
			return nil
		}
		if strings.TrimSpace(message) != "" {
			lastMessage = strings.TrimSpace(message)
		}
		if err := waitForNextSignal(watchTargets); err != nil {
			return err
		}
	}
}

func (s *Service) waitForManagedAppRolloutErrorWithScheduling(
	ctx context.Context,
	app model.App,
	operationID string,
	scheduling runtime.SchedulingConstraints,
) error {
	client, err := s.kubeClient()
	if err != nil {
		return fmt.Errorf("initialize kubernetes rollout client: %w", err)
	}
	app = s.Renderer.PrepareApp(app)
	expectedReleaseKey := s.expectedManagedAppReleaseKey(app, scheduling)
	expectedImage := strings.TrimSpace(app.Spec.Image)
	expectedManagedAppSpecHash := expectedManagedAppSpecHash(app, scheduling)
	expectedDeployment, expectedDeploymentFound := s.expectedManagedAppDeployment(app, scheduling)

	waitCtx, cancel := context.WithTimeout(ctx, s.Config.ManagedAppRolloutTimeout)
	defer cancel()

	interval := 2 * time.Second
	if s.Config.PollInterval > interval {
		interval = s.Config.PollInterval
	}

	namespace := runtime.NamespaceForTenant(app.TenantID)
	name := runtime.RuntimeAppResourceName(app)
	managedAppName := runtime.ManagedAppResourceName(app)
	backingServices, err := s.managedBackingServiceRolloutTargets(waitCtx, app)
	if err != nil {
		return fmt.Errorf("resolve backing service rollout targets for %s/%s: %w", namespace, name, err)
	}
	lastMessage := ""
	schedulingBlock := rolloutSchedulingBlockTracker{}
	volumeBlock := rolloutVolumeBlockTracker{}
	waitForNextSignal := func(targets []kubeWatchTarget) error {
		if err := client.waitForAnyObjectEvent(waitCtx, targets, interval); err != nil {
			if lastMessage != "" {
				return fmt.Errorf("wait for deployment rollout %s/%s: %w (%s)", namespace, name, err, lastMessage)
			}
			return fmt.Errorf("wait for deployment rollout %s/%s: %w", namespace, name, err)
		}
		return nil
	}

	for {
		if strings.TrimSpace(operationID) != "" {
			if err := s.ensureOperationStillActiveContext(waitCtx, operationID); err != nil {
				return err
			}
		}

		deployment, found, err := client.getDeployment(waitCtx, namespace, name)
		if err != nil {
			return fmt.Errorf("read deployment rollout for %s/%s: %w", namespace, name, err)
		}

		ready, message, err := deploymentRolloutReady(deployment, found, app.Spec.Replicas, name, expectedReleaseKey, expectedImage)
		if err != nil {
			return err
		}
		if ready {
			if schedulingReady, schedulingMessage := deploymentSchedulingReadyForRollout(deployment, app.Spec, scheduling); !schedulingReady {
				ready = false
				message = schedulingMessage
			}
		}
		if ready && expectedDeploymentFound && appUsesOnlineDurableRolloutIntent(app) {
			if policyReady, policyMessage := deploymentRolloutPolicyReady(deployment, found, expectedDeployment); !policyReady {
				ready = false
				message = policyMessage
			}
		}
		watchTargets := rolloutWatchTargets(namespace, name, deployment, found)
		managed, foundManagedApp, err := client.getManagedApp(waitCtx, namespace, managedAppName)
		if err != nil {
			return fmt.Errorf("read managed app rollout for %s/%s: %w", namespace, managedAppName, err)
		}
		watchTargets = append(watchTargets, managedAppRolloutWatchTargets(namespace, managedAppName, managed, foundManagedApp)...)
		managedReady, managedMessage := managedAppRuntimeSchedulingReady(managed, foundManagedApp, app, scheduling, expectedManagedAppSpecHash)
		blockingMessage := ""
		volumePod, volumeMessage := "", ""
		if found && app.Spec.Replicas > 0 && deploymentTargetsExpectedRollout(deployment, expectedReleaseKey, expectedImage) {
			podSnapshot, err := client.listPodSnapshotBySelector(waitCtx, namespace, managedAppPodLabelSelector(app))
			pods := podSnapshot.Items
			if err != nil {
				if !isKubernetesResourceNotFound(err) && !strings.Contains(strings.ToLower(err.Error()), "status=403") {
					return fmt.Errorf("list deployment pods for %s/%s: %w", namespace, strings.TrimSpace(deployment.Metadata.Name), err)
				}
				pods = nil
			}
			if err == nil {
				watchTargets = append(watchTargets, managedAppPodRolloutWatchTargets(namespace, app, podSnapshot.Metadata.ResourceVersion)...)
			}
			if len(pods) > 0 {
				volumePod, volumeMessage = deploymentVolumeBlockMessage(waitCtx, client, namespace, pods, deployment, s.rolloutObservationTime())
				if failureMessage := deploymentTemplatePodFailureMessage(pods, deployment); failureMessage != "" {
					primaryEvidenceID := s.captureDeploymentRolloutFailureEvidence(waitCtx, client, app, operationID, namespace, deployment, pods, failureMessage)
					if strings.TrimSpace(primaryEvidenceID) != "" {
						failureMessage = fmt.Sprintf("%s (primary_evidence_id=%s)", failureMessage, primaryEvidenceID)
					}
					return fmt.Errorf("managed app %s/%s rollout failed: %s", namespace, managedAppName, failureMessage)
				}
				if blockingMessage = deploymentTemplatePodSchedulingBlockMessage(pods, deployment); blockingMessage != "" {
					message = blockingMessage
				}
				if handoff, _ := ctx.Value(rolloutCapacityHandoffKey{}).(*rolloutCapacityHandoff); ready && handoff != nil && !handoff.done &&
					expectedReleaseKey != "" && expectedImage != "" && blockingMessage == "" && volumeMessage == "" {
					handoff.try(waitCtx, client, namespace, deployment, podSnapshot)
				}
			}
		}
		if err := volumeBlock.observe(s.rolloutObservationTime(), volumePod, volumeMessage); err != nil {
			s.captureKubernetesEventsEvidence(waitCtx, client, app, operationID, namespace, "Pod", volumeBlock.podName)
			return err
		}
		if volumeMessage != "" {
			message = volumeMessage
		}
		if err := schedulingBlock.observe(s.rolloutObservationTime(), blockingMessage); err != nil {
			return fmt.Errorf("managed app %s/%s rollout failed: %w", namespace, managedAppName, err)
		}
		if app.Spec.Replicas > 0 && len(backingServices) > 0 {
			backingServicesReady, backingServiceMessage, backingServiceWatchTargets, err := s.managedBackingServicesRolloutReady(waitCtx, client, namespace, app, backingServices)
			if err != nil {
				return err
			}
			if !backingServicesReady {
				if strings.TrimSpace(backingServiceMessage) != "" {
					lastMessage = strings.TrimSpace(backingServiceMessage)
				}
				watchTargets = append(watchTargets, backingServiceWatchTargets...)
				if err := waitForNextSignal(watchTargets); err != nil {
					return err
				}
				continue
			}
		}
		if ready && expectedReleaseKey != "" {
			templatePodsReady, templatePodsMessage, err := deploymentReadyPodsMatchTemplate(waitCtx, client, namespace, app, deployment, app.Spec.Replicas)
			if err != nil {
				return err
			}
			if !templatePodsReady {
				ready = false
				message = templatePodsMessage
			}
		}
		if ready {
			if app.Spec.Replicas > 0 && model.AppExposesPublicService(app.Spec) && !model.AppSafeZeroDowntimeRolloutEnabled(app.Spec) {
				trafficReady, trafficMessage, trafficErr := s.managedAppTrafficReady(waitCtx, client, app)
				if trafficErr != nil {
					// Incomplete/temporarily unavailable evidence is pending, not
					// a healthy target and not an immediate executable failure.
					trafficReady = false
					trafficMessage = "waiting for traffic readiness observation: " + trafficErr.Error()
				}
				if !trafficReady {
					lastMessage = trafficMessage
					if err := waitForNextSignal(watchTargets); err != nil {
						return err
					}
					continue
				}
			}
			if s.Store != nil {
				if err := retryOperationStore(waitCtx, time.Second, s.operationPersistencePending(operationID, "ready_status"), func() error { return s.refreshManagedAppStatus(waitCtx, client, app) }); err != nil {
					return fmt.Errorf("publish managed app ready status for %s/%s: %w", namespace, name, err)
				}
				managed, foundManagedApp, err = client.getManagedApp(waitCtx, namespace, managedAppName)
				if err != nil {
					return fmt.Errorf("read managed app after ready status publish for %s/%s: %w", namespace, managedAppName, err)
				}
				watchTargets = append(watchTargets, managedAppRolloutWatchTargets(namespace, managedAppName, managed, foundManagedApp)...)
				managedReady, managedMessage = managedAppRuntimeSchedulingReady(managed, foundManagedApp, app, scheduling, expectedManagedAppSpecHash)
			}
			if managedReady {
				if err := s.cleanupStrandedManagedAppPods(waitCtx, client, namespace, app); err != nil && s.Logger != nil {
					s.Logger.Printf("cleanup stranded managed app pods after rollout failed for %s/%s: %v", namespace, name, err)
				}
				return nil
			}
			ready = false
			if strings.TrimSpace(managedMessage) != "" {
				message = managedMessage
			}
		}
		if failureMessage := managedAppRolloutFailure(managed, foundManagedApp, expectedManagedAppSpecHash); failureMessage != "" {
			s.captureManagedAppRolloutFailureEvidence(waitCtx, app, operationID, namespace, managed, failureMessage)
			return fmt.Errorf("managed app %s/%s rollout failed: %s", namespace, managedAppName, failureMessage)
		}
		if message = strings.TrimSpace(message); message != "" && message != lastMessage {
			lastMessage = message
			if s.Store != nil && operationID != "" {
				if _, err := s.Store.UpdateOperationProgress(operationID, message); err != nil {
					if s.Logger != nil {
						s.Logger.Printf("publish rollout progress operation=%s failed: %v", operationID, err)
					}
				}
			}
		}

		if err := waitForNextSignal(watchTargets); err != nil {
			return err
		}
	}
}

func rolloutReadinessFailurePhase(err error) string {
	message := strings.ToLower(err.Error())
	switch {
	case strings.Contains(message, "pod") || strings.Contains(message, "container") || strings.Contains(message, "image"):
		return "pod_failure"
	case strings.Contains(message, "scheduling") || strings.Contains(message, "node"):
		return "scheduling_blocked"
	case strings.Contains(message, "backing service"):
		return "backing_service_wait"
	default:
		return "rollout_wait"
	}
}

func rolloutReadinessSchedulingReason(err error) string {
	if strings.Contains(strings.ToLower(err.Error()), "scheduling") {
		return err.Error()
	}
	return ""
}

func rolloutReadinessPodFailureReason(err error) string {
	message := strings.ToLower(err.Error())
	if strings.Contains(message, "pod") || strings.Contains(message, "container") || strings.Contains(message, "image") {
		return err.Error()
	}
	return ""
}

func (s *Service) managedBackingServiceRolloutTargets(ctx context.Context, app model.App) ([]runtime.ManagedBackingServiceDeployment, error) {
	postgresPlacements, err := s.managedPostgresPlacements(ctx, app)
	if err != nil {
		return nil, fmt.Errorf("resolve postgres placements: %w", err)
	}
	scheduling, err := s.managedSchedulingConstraintsForApp(ctx, app)
	if err != nil {
		return nil, err
	}
	return runtime.ManagedBackingServiceDeploymentsWithPlacements(app, scheduling, postgresPlacements), nil
}

func (s *Service) waitForManagedBackingServiceLifecycle(ctx context.Context, app model.App, operationID, serviceID string) error {
	client, err := s.kubeClient()
	if err != nil {
		return fmt.Errorf("initialize kubernetes backing service lifecycle client: %w", err)
	}
	app = s.Renderer.PrepareApp(app)
	deployments, err := s.managedBackingServiceRolloutTargets(ctx, app)
	if err != nil {
		return fmt.Errorf("resolve backing service lifecycle target: %w", err)
	}
	serviceID = strings.TrimSpace(serviceID)
	matching := make([]runtime.ManagedBackingServiceDeployment, 0, 1)
	for _, deployment := range deployments {
		if strings.TrimSpace(deployment.ServiceID) == serviceID {
			matching = append(matching, deployment)
		}
	}
	if len(matching) != 1 {
		return fmt.Errorf("expected one managed backing service lifecycle target for service %s, got %d", serviceID, len(matching))
	}

	waitCtx, cancel := context.WithTimeout(ctx, s.Config.ManagedAppRolloutTimeout)
	defer cancel()
	interval := 2 * time.Second
	if s.Config.PollInterval > interval {
		interval = s.Config.PollInterval
	}
	namespace := runtime.NamespaceForTenant(app.TenantID)
	lastMessage := ""
	for {
		if operationID = strings.TrimSpace(operationID); operationID != "" {
			if err := s.ensureOperationStillActiveContext(waitCtx, operationID); err != nil {
				return err
			}
		}
		ready, message, watchTargets, err := s.managedBackingServicesRolloutReady(waitCtx, client, namespace, app, matching, true)
		if err != nil {
			return err
		}
		if ready {
			return nil
		}
		if strings.TrimSpace(message) != "" {
			lastMessage = strings.TrimSpace(message)
		}
		if err := client.waitForAnyObjectEvent(waitCtx, watchTargets, interval); err != nil {
			if lastMessage != "" {
				return fmt.Errorf("wait for managed backing service %s lifecycle: %w (%s)", serviceID, err, lastMessage)
			}
			return fmt.Errorf("wait for managed backing service %s lifecycle: %w", serviceID, err)
		}
	}
}

func rolloutWatchTargets(namespace, name string, deployment kubeDeployment, found bool) []kubeWatchTarget {
	if strings.TrimSpace(name) == "" {
		return nil
	}
	target := kubeWatchTarget{
		apiPath:       deploymentCollectionAPIPath(namespace),
		fieldSelector: "metadata.name=" + strings.TrimSpace(name),
	}
	if found {
		target.resourceVersion = strings.TrimSpace(deployment.Metadata.ResourceVersion)
	}
	return []kubeWatchTarget{target}
}

func managedAppRolloutWatchTargets(namespace, name string, managed runtime.ManagedAppObject, found bool) []kubeWatchTarget {
	if strings.TrimSpace(name) == "" {
		return nil
	}
	target := kubeWatchTarget{
		apiPath:       managedAppCollectionAPIPath(namespace),
		fieldSelector: "metadata.name=" + strings.TrimSpace(name),
	}
	if found {
		target.resourceVersion = strings.TrimSpace(managed.Metadata.ResourceVersion)
	}
	return []kubeWatchTarget{target}
}

func managedAppPodRolloutWatchTargets(namespace string, app model.App, resourceVersion ...string) []kubeWatchTarget {
	selector := strings.TrimSpace(managedAppPodLabelSelector(app))
	if selector == "" {
		return nil
	}
	query := url.Values{}
	query.Set("labelSelector", selector)
	return []kubeWatchTarget{{
		apiPath:         "/api/v1/namespaces/" + url.PathEscape(strings.TrimSpace(namespace)) + "/pods?" + query.Encode(),
		resourceVersion: podListWatchVersion(resourceVersion),
	}}
}

func managedAppRevisionPodRolloutWatchTargets(namespace string, app model.App, revision runtime.AppRevisionRenderOptions, resourceVersion ...string) []kubeWatchTarget {
	selector := strings.TrimSpace(managedAppRevisionPodLabelSelector(app, revision))
	if selector == "" {
		return nil
	}
	query := url.Values{}
	query.Set("labelSelector", selector)
	return []kubeWatchTarget{{
		apiPath:         "/api/v1/namespaces/" + url.PathEscape(strings.TrimSpace(namespace)) + "/pods?" + query.Encode(),
		resourceVersion: podListWatchVersion(resourceVersion),
	}}
}

func cloudNativePGClusterRolloutWatchTargets(namespace, name string, cluster kubeCloudNativePGCluster, found bool) []kubeWatchTarget {
	if strings.TrimSpace(name) == "" {
		return nil
	}
	target := kubeWatchTarget{
		apiPath:       cloudNativePGClusterCollectionAPIPath(namespace),
		fieldSelector: "metadata.name=" + strings.TrimSpace(name),
	}
	if found {
		target.resourceVersion = strings.TrimSpace(cluster.Metadata.ResourceVersion)
	}
	return []kubeWatchTarget{target}
}

func managedPostgresPodRolloutWatchTargets(namespace, clusterName string, resourceVersion ...string) []kubeWatchTarget {
	selector := strings.TrimSpace(fmt.Sprintf(managedPostgresPodSelectorTemplate, clusterName))
	if selector == "" {
		return nil
	}
	query := url.Values{}
	query.Set("labelSelector", selector)
	return []kubeWatchTarget{{
		apiPath:         "/api/v1/namespaces/" + url.PathEscape(strings.TrimSpace(namespace)) + "/pods?" + query.Encode(),
		resourceVersion: podListWatchVersion(resourceVersion),
	}}
}

func (s *Service) managedBackingServicesRolloutReady(
	ctx context.Context,
	client *kubeClient,
	namespace string,
	app model.App,
	deployments []runtime.ManagedBackingServiceDeployment,
	strictSuspensionPodObservation ...bool,
) (bool, string, []kubeWatchTarget, error) {
	requireObservedZeroPods := len(strictSuspensionPodObservation) > 0 && strictSuspensionPodObservation[0]
	watchTargets := make([]kubeWatchTarget, 0, len(deployments))
	for _, deployment := range deployments {
		switch deployment.ResourceKind {
		case runtime.CloudNativePGClusterKind:
			cluster, found, err := client.getCloudNativePGCluster(ctx, namespace, deployment.ResourceName)
			if err != nil {
				return false, "", watchTargets, fmt.Errorf("read backing service cluster %s/%s: %w", namespace, deployment.ResourceName, err)
			}
			watchTargets = append(watchTargets, cloudNativePGClusterRolloutWatchTargets(namespace, deployment.ResourceName, cluster, found)...)
			podsListed := true
			podSnapshot, err := client.listPodSnapshotBySelector(ctx, namespace, fmt.Sprintf(managedPostgresPodSelectorTemplate, deployment.ResourceName))
			pods := podSnapshot.Items
			if err != nil {
				if !isKubernetesResourceNotFound(err) && !strings.Contains(strings.ToLower(err.Error()), "status=403") {
					return false, "", watchTargets, fmt.Errorf("list backing service pods %s/%s: %w", namespace, deployment.ResourceName, err)
				}
				if deployment.Suspended && requireObservedZeroPods {
					return false, "", watchTargets, fmt.Errorf(
						"cannot verify zero database pods for suspended backing service cluster %s/%s: %w",
						namespace,
						deployment.ResourceName,
						err,
					)
				}
				podsListed = false
				pods = nil
			}
			if err == nil {
				watchTargets = append(watchTargets, managedPostgresPodRolloutWatchTargets(namespace, deployment.ResourceName, podSnapshot.Metadata.ResourceVersion)...)
			}
			// Active operations skip background reconciliation. Resolve obsolete
			// local replicas before readiness can wait on their own scale-down.
			if found && podsListed {
				if err := retainUnscheduledMigrationReplica(ctx, client, namespace, app, deployment, cluster, pods); err != nil {
					return false, "", watchTargets, fmt.Errorf("converge migrated database replicas: %w", err)
				}
			}
			if len(pods) > 0 {
				if failureMessage := managedPostgresPodFailureMessage(pods); failureMessage != "" {
					failureMessage = postgresAvailabilityMessage(deployment, cluster, pods, failureMessage)
					return false, "", watchTargets, fmt.Errorf("backing service cluster %s/%s rollout failed: %s", namespace, deployment.ResourceName, failureMessage)
				}
			}
			if err := s.cleanupStrandedManagedPostgresPods(ctx, client, namespace, deployment.ResourceName); err != nil && s.Logger != nil {
				s.Logger.Printf("cleanup stranded managed postgres pods for %s/%s failed: %v", namespace, deployment.ResourceName, err)
			}
			if deployment.Suspended && podsListed && len(pods) > 0 {
				return false, fmt.Sprintf(
					"waiting for backing service cluster %s to remove all database pods (%d remaining)",
					deployment.ResourceName,
					len(pods),
				), watchTargets, nil
			}
			if failureMessage := cloudNativePGHibernationFailureMessage(cluster); failureMessage != "" {
				return false, "", watchTargets, fmt.Errorf("backing service cluster %s/%s rollout failed: %s", namespace, deployment.ResourceName, failureMessage)
			}
			ready, message := managedBackingServiceClusterRolloutReadyForDeployment(deployment, cluster, found)
			if !ready {
				return false, postgresAvailabilityMessage(deployment, cluster, pods, message), watchTargets, nil
			}
		default:
			status, found, err := client.getDeployment(ctx, namespace, deployment.ResourceName)
			if err != nil {
				return false, "", watchTargets, fmt.Errorf("read backing service deployment %s/%s: %w", namespace, deployment.ResourceName, err)
			}
			watchTargets = append(watchTargets, rolloutWatchTargets(namespace, deployment.ResourceName, status, found)...)
			ready, message, err := deploymentRolloutReady(status, found, 1, deployment.ResourceName, "", "")
			if err != nil {
				return false, "", watchTargets, fmt.Errorf("wait for backing service deployment %s/%s: %w", namespace, deployment.ResourceName, err)
			}
			if !ready {
				return false, message, watchTargets, nil
			}
		}
	}
	return true, "", watchTargets, nil
}

// CNPG initialization and join Jobs finish successfully by design. Both rollout
// and ongoing status reconciliation use this detector. Job ownership permits
// successful completion; a database instance must remain a running service.
func managedPostgresPodFailureMessage(pods []kubePod) string {
	active := make([]kubePod, 0, len(pods))
	for _, pod := range pods {
		job := false
		for _, owner := range pod.ObservedOwnerReferences {
			if owner.Controller && owner.Kind == "Job" && owner.APIVersion == "batch/v1" {
				job = true
				break
			}
		}
		if job && strings.EqualFold(strings.TrimSpace(pod.Status.Phase), "Succeeded") {
			continue
		}
		filtered := pod
		filtered.Status.ContainerStatuses = nil
		for _, status := range pod.Status.ContainerStatuses {
			if job && status.State.Terminated != nil && managedAppServiceProcessExitedSuccessfully(*status.State.Terminated) {
				continue
			}
			filtered.Status.ContainerStatuses = append(filtered.Status.ContainerStatuses, status)
		}
		active = append(active, filtered)
	}
	return managedAppPodFailureMessage(active, nil)
}

func managedBackingServiceClusterRolloutReady(clusterName string, cluster kubeCloudNativePGCluster, found bool) (bool, string) {
	return managedBackingServiceClusterRolloutReadyForDeployment(runtime.ManagedBackingServiceDeployment{
		ResourceName:     clusterName,
		DesiredInstances: cluster.Spec.Instances,
	}, cluster, found)
}

func managedBackingServiceClusterRolloutReadyForDeployment(deployment runtime.ManagedBackingServiceDeployment, cluster kubeCloudNativePGCluster, found bool) (bool, string) {
	clusterName := strings.TrimSpace(deployment.ResourceName)
	if clusterName == "" {
		clusterName = "cluster"
	}
	if !found {
		return false, fmt.Sprintf("waiting for backing service cluster %s to be created", clusterName)
	}

	desiredInstances := managedBackingServiceDesiredInstances(deployment, cluster)
	if cluster.Status.Instances > 0 && cluster.Status.Instances != desiredInstances {
		return false, fmt.Sprintf(
			"waiting for backing service cluster %s instance topology to settle (%d/%d instances)",
			clusterName,
			cluster.Status.Instances,
			desiredInstances,
		)
	}
	if deployment.Suspended {
		if cloudNativePGClusterHibernated(cluster) {
			return true, fmt.Sprintf("backing service cluster %s suspended", clusterName)
		}
		if !strings.EqualFold(cloudNativePGHibernationAnnotation(cluster), runtime.CloudNativePGHibernationOn) {
			return false, fmt.Sprintf("waiting for backing service cluster %s hibernation annotation to be applied", clusterName)
		}
		if condition, ok := cloudNativePGHibernationCondition(cluster); ok &&
			!strings.EqualFold(strings.TrimSpace(condition.Status), "True") &&
			strings.TrimSpace(condition.Message) != "" {
			return false, strings.TrimSpace(condition.Message)
		}
		return false, fmt.Sprintf(
			"waiting for backing service cluster %s to suspend (%d/%d ready instances)",
			clusterName,
			cluster.Status.ReadyInstances,
			desiredInstances,
		)
	}
	if !cloudNativePGClusterNonHibernated(cluster) {
		if annotation := cloudNativePGHibernationAnnotation(cluster); annotation != "" &&
			!strings.EqualFold(annotation, runtime.CloudNativePGHibernationOff) {
			return false, fmt.Sprintf("waiting for backing service cluster %s hibernation annotation to be disabled", clusterName)
		}
		return false, fmt.Sprintf("waiting for backing service cluster %s to exit hibernation", clusterName)
	}
	if cluster.Status.ReadyInstances < 1 {
		return false, fmt.Sprintf(
			"waiting for backing service cluster %s primary readiness (%d/%d ready instances)",
			clusterName,
			cluster.Status.ReadyInstances,
			desiredInstances,
		)
	}

	currentPrimary := strings.TrimSpace(cluster.Status.CurrentPrimary)
	if currentPrimary == "" {
		return false, fmt.Sprintf("waiting for backing service cluster %s current primary", clusterName)
	}
	targetPrimary := strings.TrimSpace(cluster.Status.TargetPrimary)
	if targetPrimary != "" && targetPrimary != currentPrimary {
		return false, fmt.Sprintf(
			"waiting for backing service cluster %s switchover to settle (%s -> %s)",
			clusterName,
			currentPrimary,
			targetPrimary,
		)
	}
	if cluster.Status.ReadyInstances > desiredInstances {
		return false, fmt.Sprintf(
			"waiting for backing service cluster %s to settle (%d/%d ready instances)",
			clusterName,
			cluster.Status.ReadyInstances,
			desiredInstances,
		)
	}
	if cluster.Status.ReadyInstances < desiredInstances {
		return true, fmt.Sprintf(
			"backing service cluster %s primary ready (%d/%d instances); remaining replicas recovering",
			clusterName,
			cluster.Status.ReadyInstances,
			desiredInstances,
		)
	}
	return true, fmt.Sprintf("backing service cluster %s ready", clusterName)
}

func (s *Service) cleanupStrandedManagedAppPods(ctx context.Context, client *kubeClient, namespace string, app model.App) error {
	if s != nil && s.Store != nil {
		if held, err := s.Store.AppRecoveryHeld(app.ID); err != nil || held {
			return err
		}
	}
	return s.cleanupStrandedPodsBySelector(ctx, client, namespace, managedAppPodLabelSelector(app), "managed app")
}

func (s *Service) cleanupStrandedManagedPostgresPods(ctx context.Context, client *kubeClient, namespace, clusterName string) error {
	clusterName = strings.TrimSpace(clusterName)
	if clusterName == "" {
		return nil
	}
	return s.cleanupStrandedPodsBySelector(ctx, client, namespace, fmt.Sprintf(managedPostgresPodSelectorTemplate, clusterName), "managed postgres")
}

// cleanupRetainedManagedAppEvictedPods removes only old, kubelet-evicted pods
// belonging to a controller-owned ReplicaSet for an otherwise-ready app. The
// controller deliberately keeps recent or ambiguous terminal pods so rollout
// diagnostics remain available, and every delete is guarded by the observed
// pod UID.
func (s *Service) cleanupRetainedManagedAppEvictedPods(
	ctx context.Context,
	client *kubeClient,
	namespace string,
	app model.App,
	pods []kubePod,
) error {
	if s != nil && s.Store != nil {
		if held, err := s.Store.AppRecoveryHeld(app.ID); err != nil || held {
			return err
		}
	}
	if client == nil || len(pods) == 0 {
		return nil
	}
	now := time.Now().UTC()
	if s != nil && s.now != nil {
		now = s.now().UTC()
	}
	cutoff := now.Add(-managedAppEvictedPodRetention)
	type candidate struct {
		pod        kubePod
		terminalAt time.Time
	}
	candidates := make([]candidate, 0, len(pods))
	for _, pod := range pods {
		terminalAt, ok := managedAppEvictedPodTerminalAt(pod)
		if !ok || terminalAt.After(cutoff) || !managedAppPodBelongsToApp(pod, app) || !managedAppPodControllerOwned(pod) {
			continue
		}
		if strings.TrimSpace(pod.ObservedUID) == "" || strings.TrimSpace(pod.Metadata.Name) == "" {
			continue
		}
		candidates = append(candidates, candidate{pod: pod, terminalAt: terminalAt})
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		if candidates[i].terminalAt.Equal(candidates[j].terminalAt) {
			return candidates[i].pod.Metadata.Name < candidates[j].pod.Metadata.Name
		}
		return candidates[i].terminalAt.Before(candidates[j].terminalAt)
	})
	if len(candidates) > managedAppEvictedPodBatchLimit {
		candidates = candidates[:managedAppEvictedPodBatchLimit]
	}
	var errs []error
	for _, item := range candidates {
		pod := item.pod
		err := client.deletePodWithUID(ctx, namespace, pod.Metadata.Name, pod.ObservedUID)
		if errors.Is(err, errKubeConflict) {
			// The pod changed between LIST and DELETE. Treat this as a
			// successful fail-closed skip; the next reconcile can re-evaluate it.
			continue
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("delete evicted pod %s/%s: %w", namespace, pod.Metadata.Name, err))
			continue
		}
		if s != nil && s.Logger != nil {
			s.Logger.Printf("deleted retained evicted managed app pod %s/%s (terminal_at=%s)", namespace, pod.Metadata.Name, item.terminalAt.UTC().Format(time.RFC3339))
		}
	}
	return errors.Join(errs...)
}

func managedAppPodBelongsToApp(pod kubePod, app model.App) bool {
	labels := pod.Metadata.Labels
	if labels[runtime.FugueLabelManagedBy] != runtime.FugueLabelManagedByValue {
		return false
	}
	if appID := strings.TrimSpace(app.ID); appID == "" || labels[runtime.FugueLabelAppID] != appID {
		return false
	}
	if tenantID := strings.TrimSpace(app.TenantID); tenantID == "" || labels[runtime.FugueLabelTenantID] != tenantID {
		return false
	}
	if name := strings.TrimSpace(runtime.RuntimeResourceName(app.Name)); name == "" || labels[runtime.FugueLabelName] != name {
		return false
	}
	return true
}

func managedAppPodControllerOwned(pod kubePod) bool {
	for _, owner := range pod.ObservedOwnerReferences {
		if owner.Controller &&
			strings.TrimSpace(owner.APIVersion) == "apps/v1" &&
			strings.TrimSpace(owner.Kind) == "ReplicaSet" &&
			strings.TrimSpace(owner.Name) != "" &&
			strings.TrimSpace(owner.UID) != "" {
			return true
		}
	}
	return false
}

func managedAppEvictedPodTerminalAt(pod kubePod) (time.Time, bool) {
	if !strings.EqualFold(strings.TrimSpace(pod.Status.Phase), "Failed") ||
		!strings.EqualFold(strings.TrimSpace(pod.Status.Reason), "Evicted") ||
		strings.TrimSpace(pod.Metadata.DeletionTimestamp) != "" {
		return time.Time{}, false
	}
	var latest time.Time
	for _, condition := range pod.Status.Conditions {
		if !strings.EqualFold(strings.TrimSpace(condition.Type), "DisruptionTarget") ||
			!strings.EqualFold(strings.TrimSpace(condition.Status), "True") ||
			condition.LastTransitionTime.IsZero() {
			continue
		}
		if condition.LastTransitionTime.After(latest) {
			latest = condition.LastTransitionTime
		}
	}
	if !latest.IsZero() {
		return latest.UTC(), true
	}
	// Older kubelets can reject a pod under DiskPressure before emitting the
	// DisruptionTarget condition. In that narrow shape, startTime is effectively
	// the terminal timestamp because it is within a few seconds of creation.
	startDelay := pod.ObservedStartTime.Sub(pod.Metadata.CreationTimestamp)
	if pod.ObservedStartTime.IsZero() || pod.Metadata.CreationTimestamp.IsZero() ||
		startDelay < 0 || startDelay > 10*time.Second ||
		!strings.Contains(strings.ToLower(strings.TrimSpace(pod.Status.Message)), "diskpressure") {
		return time.Time{}, false
	}
	return pod.ObservedStartTime.UTC(), true
}

func (s *Service) cleanupStrandedPodsBySelector(ctx context.Context, client *kubeClient, namespace, selector, resourceLabel string) error {
	selector = strings.TrimSpace(selector)
	if selector == "" {
		return nil
	}

	pods, err := client.listPodsBySelector(ctx, namespace, selector)
	if err != nil {
		return err
	}

	nodeReadyCache := make(map[string]bool)
	nodeKnownCache := make(map[string]bool)
	for _, pod := range pods {
		if strings.TrimSpace(pod.Metadata.DeletionTimestamp) == "" {
			continue
		}
		nodeName := strings.TrimSpace(pod.Spec.NodeName)
		if nodeName == "" {
			continue
		}
		ready, known, err := podNodeReadyState(ctx, client, nodeName, nodeReadyCache, nodeKnownCache)
		if err != nil {
			return err
		}
		if !known || !ready {
			continue
		}
		// An unreachable kubelet cannot acknowledge termination. Removing its
		// API object is not fencing and must not authorize another writer.
		if pod.Status.Phase != "Failed" && pod.Status.Phase != "Succeeded" {
			continue
		}
		if strings.TrimSpace(pod.ObservedUID) == "" {
			continue
		}
		if err := client.deletePodWithUID(ctx, namespace, pod.Metadata.Name, pod.ObservedUID); err != nil {
			return err
		}
		if s.Logger != nil {
			s.Logger.Printf(
				"deleted terminal %s pod %s/%s on recovered node %s",
				strings.TrimSpace(resourceLabel),
				namespace,
				strings.TrimSpace(pod.Metadata.Name),
				nodeName,
			)
		}
	}
	return nil
}

func podNodeReadyState(
	ctx context.Context,
	client *kubeClient,
	nodeName string,
	readyCache map[string]bool,
	knownCache map[string]bool,
) (ready bool, known bool, err error) {
	nodeName = strings.TrimSpace(nodeName)
	if nodeName == "" {
		return false, false, nil
	}
	if cached, ok := readyCache[nodeName]; ok {
		return cached, knownCache[nodeName], nil
	}
	node, found, err := client.getNode(ctx, nodeName)
	if err != nil {
		return false, false, err
	}
	knownCache[nodeName] = found
	if !found {
		readyCache[nodeName] = false
		return false, false, nil
	}
	ready = kubeNodeReady(node)
	readyCache[nodeName] = ready
	return ready, true, nil
}

func managedAppRolloutFailure(managed runtime.ManagedAppObject, found bool, expectedSpecHash string) string {
	if !found {
		return ""
	}
	if !strings.EqualFold(strings.TrimSpace(managed.Status.Phase), runtime.ManagedAppPhaseError) {
		return ""
	}
	if managed.Status.ObservedGeneration < managed.Metadata.Generation {
		return ""
	}
	if !managedAppRolloutFailureMatchesExpectedSpec(managed, expectedSpecHash) {
		return ""
	}

	message := strings.TrimSpace(managed.Status.Message)
	if isBenignManagedAppRolloutFailureMessage(message) {
		return ""
	}
	if message != "" {
		return message
	}

	return "managed app reported an error"
}

func managedAppRolloutFailureMatchesExpectedSpec(managed runtime.ManagedAppObject, expectedSpecHash string) bool {
	expectedSpecHash = strings.TrimSpace(expectedSpecHash)
	if expectedSpecHash == "" {
		return true
	}
	if currentSpecHash := strings.TrimSpace(runtime.ManagedAppSpecHash(managed.Spec)); currentSpecHash != expectedSpecHash {
		return false
	}
	if appliedSpecHash := strings.TrimSpace(managed.Status.LastAppliedSpecHash); appliedSpecHash != expectedSpecHash {
		return false
	}
	return true
}

func isBenignManagedAppRolloutFailureMessage(message string) bool {
	message = strings.ToLower(strings.TrimSpace(message))
	if strings.Contains(message, "exit_code=143") || strings.Contains(message, "exit code 143") {
		return true
	}
	return false
}

func (s *Service) refreshManagedAppStatus(ctx context.Context, client *kubeClient, app model.App) error {
	app = s.Renderer.PrepareApp(app)
	namespace := runtime.NamespaceForTenant(app.TenantID)
	name := runtime.ManagedAppResourceName(app)
	managed, found, err := client.getManagedApp(ctx, namespace, name)
	if err != nil {
		return fmt.Errorf("read managed app %s/%s: %w", namespace, name, err)
	}
	if !found {
		return nil
	}
	postgresPlacements, err := s.managedPostgresPlacements(ctx, app)
	if err != nil {
		return fmt.Errorf("resolve postgres placements while refreshing managed app status: %w", err)
	}
	releaseKey := strings.TrimSpace(s.Renderer.ManagedAppReleaseKey(app, managed.Spec.Scheduling))
	// The rollout waiter runs while its operation is still active. The normal
	// reconciler deliberately skips every active-operation app so it cannot
	// compete with the operation-owned apply. Refresh only observed status here:
	// reading the already-applied children and publishing their terminal state
	// cannot mutate desired workload state, and prevents routes from remaining
	// unavailable until a later fallback scan.
	return s.syncManagedAppObservedStatus(ctx, client, namespace, managed, app, postgresPlacements, releaseKey, false)
}

func deploymentRolloutReady(deployment kubeDeployment, found bool, desiredReplicas int, deploymentName, expectedReleaseKey, expectedImage string) (bool, string, error) {
	deploymentName = strings.TrimSpace(deploymentName)
	if deploymentName == "" {
		deploymentName = "deployment"
	}
	expectedReleaseKey = strings.TrimSpace(expectedReleaseKey)
	expectedImage = strings.TrimSpace(expectedImage)

	if desiredReplicas <= 0 {
		if !found {
			return true, "deployment removed", nil
		}
		if hasDeploymentFailureCondition(deployment.Status.Conditions) {
			return false, "", fmt.Errorf("deployment %s scale down failed: %s", deploymentName, deploymentFailureMessage(deployment.Status.Conditions))
		}
		if deployment.Status.ObservedGeneration < deployment.Metadata.Generation {
			return false, fmt.Sprintf("waiting for deployment %s observed generation %d/%d", deploymentName, deployment.Status.ObservedGeneration, deployment.Metadata.Generation), nil
		}
		if deployment.Status.Replicas == 0 && deployment.Status.ReadyReplicas == 0 && deployment.Status.AvailableReplicas == 0 && deployment.Status.UpdatedReplicas == 0 && deployment.Status.UnavailableReplicas == 0 {
			return true, "deployment scaled to zero", nil
		}
		return false, fmt.Sprintf("waiting for deployment %s scale down (replicas=%d ready=%d available=%d)", deploymentName, deployment.Status.Replicas, deployment.Status.ReadyReplicas, deployment.Status.AvailableReplicas), nil
	}

	if !found {
		return false, fmt.Sprintf("waiting for deployment %s to be created", deploymentName), nil
	}
	if expectedImage != "" {
		currentImage := deploymentPrimaryContainerImage(deployment)
		if currentImage != expectedImage {
			if currentImage == "" {
				return false, fmt.Sprintf("waiting for deployment %s image %s to be applied", deploymentName, expectedImage), nil
			}
			return false, fmt.Sprintf("waiting for deployment %s image %s to be applied (current=%s)", deploymentName, expectedImage, currentImage), nil
		}
	}
	if expectedReleaseKey != "" {
		currentReleaseKey := deploymentReleaseKey(deployment)
		if currentReleaseKey != expectedReleaseKey {
			if currentReleaseKey == "" {
				return false, fmt.Sprintf("waiting for deployment %s release %s to be applied", deploymentName, expectedReleaseKey), nil
			}
			return false, fmt.Sprintf("waiting for deployment %s release %s to be applied (current=%s)", deploymentName, expectedReleaseKey, currentReleaseKey), nil
		}
	}
	if hasDeploymentFailureCondition(deployment.Status.Conditions) {
		return false, "", fmt.Errorf("deployment %s rollout failed: %s", deploymentName, deploymentFailureMessage(deployment.Status.Conditions))
	}
	if deployment.Status.ObservedGeneration < deployment.Metadata.Generation {
		return false, fmt.Sprintf("waiting for deployment %s observed generation %d/%d", deploymentName, deployment.Status.ObservedGeneration, deployment.Metadata.Generation), nil
	}
	if deployment.Status.UpdatedReplicas < desiredReplicas {
		return false, fmt.Sprintf("waiting for deployment %s updated replicas %d/%d", deploymentName, deployment.Status.UpdatedReplicas, desiredReplicas), nil
	}
	if deployment.Status.ReadyReplicas < desiredReplicas {
		return false, fmt.Sprintf("waiting for deployment %s ready replicas %d/%d", deploymentName, deployment.Status.ReadyReplicas, desiredReplicas), nil
	}
	if deployment.Status.AvailableReplicas < desiredReplicas {
		return false, fmt.Sprintf("waiting for deployment %s available replicas %d/%d", deploymentName, deployment.Status.AvailableReplicas, desiredReplicas), nil
	}
	// Aggregate readyReplicas can belong to the old revision; report the unavailable replacement first.
	if deployment.Status.UnavailableReplicas > 0 {
		return false, fmt.Sprintf("waiting for deployment %s replacement readiness (updated=%d available=%d total=%d unavailable=%d)", deploymentName, deployment.Status.UpdatedReplicas, deployment.Status.AvailableReplicas, deployment.Status.Replicas, deployment.Status.UnavailableReplicas), nil
	}
	if deployment.Status.Replicas > desiredReplicas {
		return false, fmt.Sprintf("waiting for deployment %s old replicas to terminate (%d total, desired=%d)", deploymentName, deployment.Status.Replicas, desiredReplicas), nil
	}
	return true, fmt.Sprintf("deployment %s ready", deploymentName), nil
}

func (s *Service) expectedManagedAppReleaseKey(app model.App, scheduling runtime.SchedulingConstraints) string {
	if strings.TrimSpace(app.Spec.Image) == "" {
		return ""
	}
	return strings.TrimSpace(s.Renderer.ManagedAppReleaseKey(app, scheduling))
}

func expectedManagedAppSpecHash(app model.App, scheduling runtime.SchedulingConstraints) string {
	managed, err := runtime.ManagedAppObjectFromMap(runtime.BuildManagedAppObject(app, scheduling))
	if err != nil {
		return ""
	}
	for index := range managed.Spec.BackingServices {
		managed.Spec.BackingServices[index].RuntimeStatus = nil
		managed.Spec.BackingServices[index].CurrentResourceUsage = nil
		managed.Spec.BackingServices[index].CurrentRuntimeStartedAt = nil
		managed.Spec.BackingServices[index].CurrentRuntimeReadyAt = nil
	}
	return strings.TrimSpace(runtime.ManagedAppSpecHash(managed.Spec))
}

func expectedManagedAppDeployment(app model.App, scheduling runtime.SchedulingConstraints) (kubeDeployment, bool) {
	for _, object := range runtime.BuildManagedAppChildObjects(app, scheduling, nil) {
		if !strings.EqualFold(strings.TrimSpace(objectStringField(object, "kind")), "Deployment") {
			continue
		}
		data, err := json.Marshal(object)
		if err != nil {
			return kubeDeployment{}, false
		}
		var deployment kubeDeployment
		if err := json.Unmarshal(data, &deployment); err != nil {
			return kubeDeployment{}, false
		}
		return deployment, true
	}
	return kubeDeployment{}, false
}

func (s *Service) expectedManagedAppDeployment(app model.App, scheduling runtime.SchedulingConstraints) (kubeDeployment, bool) {
	for _, object := range s.Renderer.BuildManagedAppChildObjects(app, scheduling, nil) {
		if !strings.EqualFold(strings.TrimSpace(objectStringField(object, "kind")), "Deployment") {
			continue
		}
		data, err := json.Marshal(object)
		if err != nil {
			return kubeDeployment{}, false
		}
		var deployment kubeDeployment
		if err := json.Unmarshal(data, &deployment); err != nil {
			return kubeDeployment{}, false
		}
		return deployment, true
	}
	return kubeDeployment{}, false
}

func (s *Service) expectedManagedAppRevisionDeployment(app model.App, scheduling runtime.SchedulingConstraints, revision runtime.AppRevisionRenderOptions) (kubeDeployment, bool) {
	for _, object := range s.Renderer.BuildManagedAppRevisionChildObjects(app, scheduling, nil, nil, revision) {
		if !strings.EqualFold(strings.TrimSpace(objectStringField(object, "kind")), "Deployment") {
			continue
		}
		data, err := json.Marshal(object)
		if err != nil {
			return kubeDeployment{}, false
		}
		var deployment kubeDeployment
		if err := json.Unmarshal(data, &deployment); err != nil {
			return kubeDeployment{}, false
		}
		return deployment, true
	}
	return kubeDeployment{}, false
}

func deploymentReleaseKey(deployment kubeDeployment) string {
	return strings.TrimSpace(deployment.Metadata.Annotations[runtime.FugueAnnotationReleaseKey])
}

func deploymentTargetsExpectedRollout(deployment kubeDeployment, expectedReleaseKey, expectedImage string) bool {
	expectedReleaseKey = strings.TrimSpace(expectedReleaseKey)
	if expectedReleaseKey != "" && deploymentReleaseKey(deployment) != expectedReleaseKey {
		return false
	}
	expectedImage = strings.TrimSpace(expectedImage)
	if expectedImage != "" && deploymentPrimaryContainerImage(deployment) != expectedImage {
		return false
	}
	return true
}

func deploymentRolloutPolicyReady(deployment kubeDeployment, found bool, expected kubeDeployment) (bool, string) {
	name := strings.TrimSpace(expected.Metadata.Name)
	if name == "" {
		name = strings.TrimSpace(deployment.Metadata.Name)
	}
	if name == "" {
		name = "deployment"
	}
	if !found {
		return false, fmt.Sprintf("waiting for deployment %s rollout policy to be created", name)
	}
	if !desiredStringMapSubset(deployment.Metadata.Annotations, expected.Metadata.Annotations) {
		return false, fmt.Sprintf("waiting for deployment %s rollout annotations to match desired policy", name)
	}
	expectedType := strings.TrimSpace(expected.Spec.Strategy.Type)
	if expectedType == "" {
		return true, ""
	}
	actualType := strings.TrimSpace(deployment.Spec.Strategy.Type)
	if !strings.EqualFold(actualType, expectedType) {
		if actualType == "" {
			return false, fmt.Sprintf("waiting for deployment %s strategy %s to be applied", name, expectedType)
		}
		return false, fmt.Sprintf("waiting for deployment %s strategy %s to be applied (current=%s)", name, expectedType, actualType)
	}
	if !strings.EqualFold(expectedType, "RollingUpdate") {
		return true, ""
	}
	if !kubeIntOrStringEqual(deployment.Spec.Strategy.RollingUpdate.MaxUnavailable, expected.Spec.Strategy.RollingUpdate.MaxUnavailable) {
		return false, fmt.Sprintf("waiting for deployment %s rolling update maxUnavailable to match desired policy", name)
	}
	if !kubeIntOrStringEqual(deployment.Spec.Strategy.RollingUpdate.MaxSurge, expected.Spec.Strategy.RollingUpdate.MaxSurge) {
		return false, fmt.Sprintf("waiting for deployment %s rolling update maxSurge to match desired policy", name)
	}
	return true, ""
}

func kubeIntOrStringEqual(actual, expected any) bool {
	return normalizedKubeIntOrString(actual) == normalizedKubeIntOrString(expected)
}

func normalizedKubeIntOrString(value any) string {
	switch typed := value.(type) {
	case nil:
		return ""
	case string:
		return strings.TrimSpace(typed)
	case float64:
		if typed == float64(int64(typed)) {
			return fmt.Sprintf("%d", int64(typed))
		}
		return strings.TrimSpace(fmt.Sprintf("%v", typed))
	case float32:
		if typed == float32(int64(typed)) {
			return fmt.Sprintf("%d", int64(typed))
		}
		return strings.TrimSpace(fmt.Sprintf("%v", typed))
	case int:
		return fmt.Sprintf("%d", typed)
	case int32:
		return fmt.Sprintf("%d", typed)
	case int64:
		return fmt.Sprintf("%d", typed)
	case uint:
		return fmt.Sprintf("%d", typed)
	case uint32:
		return fmt.Sprintf("%d", typed)
	case uint64:
		return fmt.Sprintf("%d", typed)
	default:
		return strings.TrimSpace(fmt.Sprintf("%v", typed))
	}
}

func deploymentSchedulingReady(deployment kubeDeployment, expected runtime.SchedulingConstraints) (bool, string) {
	actualSelector := deployment.Spec.Template.Spec.NodeSelector
	if !stringMapsEqual(actualSelector, expected.NodeSelector) {
		return false, fmt.Sprintf("waiting for deployment %s nodeSelector to match runtime scheduling", strings.TrimSpace(deployment.Metadata.Name))
	}
	if !tolerationSetsEqual(deployment.Spec.Template.Spec.Tolerations, expected.Tolerations) {
		return false, fmt.Sprintf("waiting for deployment %s tolerations to match runtime scheduling", strings.TrimSpace(deployment.Metadata.Name))
	}
	return true, ""
}

func deploymentSchedulingReadyForRollout(deployment kubeDeployment, spec model.AppSpec, scheduling runtime.SchedulingConstraints) (bool, string) {
	if spec.Replicas <= 0 {
		return true, ""
	}
	return deploymentSchedulingReady(deployment, runtime.AppDeploymentScheduling(spec, scheduling))
}

func deploymentReadyPodsMatchTemplate(ctx context.Context, client *kubeClient, namespace string, app model.App, deployment kubeDeployment, desiredReplicas int) (bool, string, error) {
	if desiredReplicas <= 0 {
		return true, "", nil
	}
	pods, err := client.listPodsBySelector(ctx, namespace, managedAppPodLabelSelector(app))
	if err != nil {
		return false, "", fmt.Errorf("list deployment pods for %s/%s: %w", namespace, strings.TrimSpace(deployment.Metadata.Name), err)
	}

	matchingReady := 0
	for _, pod := range pods {
		if podMatchesManagedAppDeploymentTemplate(pod, deployment, app) {
			matchingReady++
		}
	}
	if matchingReady >= desiredReplicas {
		return true, "", nil
	}

	name := strings.TrimSpace(deployment.Metadata.Name)
	if name == "" {
		name = runtime.RuntimeAppResourceName(app)
	}
	return false, fmt.Sprintf("waiting for deployment %s ready pods to match applied template (%d/%d)", name, matchingReady, desiredReplicas), nil
}

// An in-place CPU resize deliberately leaves the release template unchanged.
// Restore readiness must check the durable CPU target, while still requiring
// the same release identity and every other template resource. The marker is
// consumed by normal releases, which keep the strict ordinary template check.
func podMatchesManagedAppDeploymentTemplate(pod kubePod, deployment kubeDeployment, app model.App) bool {
	marker, memoryMarker := app.Spec.CPURequestTemplateMilliCores, app.Spec.MemoryRequestTemplateMebibytes
	limitMarker := app.Spec.MemoryLimitTemplateMebibytes
	if marker == nil && memoryMarker == nil && limitMarker == nil {
		return podMatchesDeploymentTemplate(pod, deployment)
	}
	if app.Spec.Resources == nil || pod.ObservedResizeState == nil ||
		(marker != nil && (*marker <= 0 || app.Spec.Resources.CPUMilliCores <= 0)) ||
		(memoryMarker != nil && (*memoryMarker <= 0 || app.Spec.Resources.MemoryMebibytes <= 0)) ||
		(limitMarker != nil && (*limitMarker <= 0 || app.Spec.Resources.MemoryLimitMebibytes <= 0)) {
		return false
	}
	containerName := runtime.RuntimeResourceName(app.Name)
	containers := append([]kubeContainerSpec(nil), deployment.Spec.Template.Spec.Containers...)
	found := false
	for i := range containers {
		if containers[i].Name != containerName {
			continue
		}
		if marker != nil && !resizeQuantitiesEqual(containers[i].Resources.Requests["cpu"], strconv.FormatInt(*marker, 10)+"m") {
			return false
		}
		if memoryMarker != nil && !resizeQuantitiesEqual(containers[i].Resources.Requests["memory"], strconv.FormatInt(*memoryMarker, 10)+"Mi") {
			return false
		}
		if limitMarker != nil && !resizeQuantitiesEqual(containers[i].Resources.Limits["memory"], strconv.FormatInt(*limitMarker, 10)+"Mi") {
			return false
		}
		containers[i].Resources = cloneKubeResourceRequirements(containers[i].Resources)
		if marker != nil {
			containers[i].Resources.Requests["cpu"] = strconv.FormatInt(app.Spec.Resources.CPUMilliCores, 10) + "m"
		}
		if memoryMarker != nil {
			containers[i].Resources.Requests["memory"] = strconv.FormatInt(app.Spec.Resources.MemoryMebibytes, 10) + "Mi"
		}
		if limitMarker != nil {
			containers[i].Resources.Limits["memory"] = strconv.FormatInt(app.Spec.Resources.MemoryLimitMebibytes, 10) + "Mi"
		}
		found = true
	}
	if !found {
		return false
	}
	deployment.Spec.Template.Spec.Containers = containers
	if !podMatchesDeploymentTemplate(pod, deployment) {
		return false
	}
	observation, err := observeAppRequestResizePod(*pod.ObservedResizeState, containerName)
	return err == nil && observation.PodResources == nil &&
		(marker == nil || appRequestResizeConverged(observation, appRequestResizeTarget{"cpu", app.Spec.Resources.CPUMilliCores})) &&
		(memoryMarker == nil || appRequestResizeConverged(observation, appRequestResizeTarget{"memory", app.Spec.Resources.MemoryMebibytes})) &&
		(limitMarker == nil || appRequestResizeConverged(observation, appRequestResizeTarget{"memory-limit", app.Spec.Resources.MemoryLimitMebibytes}))
}

func deploymentTemplatePodFailureMessage(pods []kubePod, deployment kubeDeployment) string {
	for _, pod := range pods {
		if !podHasDeploymentTemplateIdentity(pod, deployment) {
			continue
		}
		if summary := summarizeManagedAppPodFailure(pod); summary != "" {
			return summary
		}
	}
	return ""
}

func deploymentTemplatePodSchedulingBlockMessage(pods []kubePod, deployment kubeDeployment) string {
	for _, pod := range pods {
		if !podHasDeploymentTemplateIdentity(pod, deployment) {
			continue
		}
		if summary := summarizeManagedAppPodSchedulingBlock(pod); summary != "" {
			return summary
		}
	}
	return ""
}

func podHasDeploymentTemplateIdentity(pod kubePod, deployment kubeDeployment) bool {
	if strings.TrimSpace(pod.Metadata.DeletionTimestamp) != "" {
		return false
	}
	if !desiredStringMapSubset(pod.Metadata.Labels, deployment.Spec.Template.Metadata.Labels) {
		return false
	}
	if !desiredStringMapSubset(pod.Metadata.Annotations, deployment.Spec.Template.Metadata.Annotations) {
		return false
	}
	if desiredGrace := deployment.Spec.Template.Spec.TerminationGracePeriodSeconds; desiredGrace != nil {
		if pod.Spec.TerminationGracePeriodSeconds == nil || *pod.Spec.TerminationGracePeriodSeconds != *desiredGrace {
			return false
		}
	}
	if !podContainerSpecsMatchTemplate(pod.Spec.InitContainers, deployment.Spec.Template.Spec.InitContainers) {
		return false
	}
	return podContainerSpecsMatchTemplate(pod.Spec.Containers, deployment.Spec.Template.Spec.Containers)
}

func podMatchesDeploymentTemplate(pod kubePod, deployment kubeDeployment) bool {
	if !strings.EqualFold(strings.TrimSpace(pod.Status.Phase), "Running") || !kubePodReady(pod) {
		return false
	}
	return podHasDeploymentTemplateIdentity(pod, deployment)
}

func podContainerSpecsMatchTemplate(actual, desired []kubeContainerSpec) bool {
	if len(desired) == 0 {
		return true
	}
	actualByName := make(map[string]kubeContainerSpec, len(actual))
	for _, container := range actual {
		name := strings.TrimSpace(container.Name)
		if name == "" {
			continue
		}
		actualByName[name] = container
	}
	for _, desiredContainer := range desired {
		name := strings.TrimSpace(desiredContainer.Name)
		if name == "" {
			continue
		}
		actualContainer, ok := actualByName[name]
		if !ok {
			return false
		}
		if desiredImage := strings.TrimSpace(desiredContainer.Image); desiredImage != "" && strings.TrimSpace(actualContainer.Image) != desiredImage {
			return false
		}
		if !kubeResourceRequirementsEqual(actualContainer.Resources, desiredContainer.Resources) {
			return false
		}
	}
	return true
}

func kubeResourceRequirementsEqual(actual, desired kubeResourceRequirements) bool {
	return kubeResourceMapContainsDesired(actual.Requests, desired.Requests) &&
		kubeResourceMapContainsDesired(actual.Limits, desired.Limits)
}

func kubeResourceMapContainsDesired(actual, desired map[string]string) bool {
	for name, desiredValue := range desired {
		actualValue, ok := actual[name]
		if !ok {
			return false
		}
		if kubeQuantityValueEqual(actualValue, desiredValue) {
			continue
		}
		if strings.TrimSpace(actualValue) != strings.TrimSpace(desiredValue) {
			return false
		}
	}
	return true
}

func managedAppRuntimeSchedulingReady(managed runtime.ManagedAppObject, found bool, app model.App, expected runtime.SchedulingConstraints, expectedSpecHash string) (bool, string) {
	name := strings.TrimSpace(managed.Metadata.Name)
	if name == "" {
		name = runtime.ManagedAppResourceName(app)
	}
	if !found {
		return false, fmt.Sprintf("waiting for managed app %s to be created", name)
	}
	if currentRuntime := strings.TrimSpace(managed.Spec.AppSpec.RuntimeID); currentRuntime != strings.TrimSpace(app.Spec.RuntimeID) {
		return false, fmt.Sprintf("waiting for managed app %s runtime %s to be applied (current=%s)", name, strings.TrimSpace(app.Spec.RuntimeID), currentRuntime)
	}
	if !stringMapsEqual(managed.Spec.Scheduling.NodeSelector, expected.NodeSelector) {
		return false, fmt.Sprintf("waiting for managed app %s scheduling nodeSelector to match target runtime", name)
	}
	if !tolerationSetsEqual(managed.Spec.Scheduling.Tolerations, expected.Tolerations) {
		return false, fmt.Sprintf("waiting for managed app %s scheduling tolerations to match target runtime", name)
	}
	expectedSpecHash = strings.TrimSpace(expectedSpecHash)
	if expectedSpecHash == "" {
		return true, ""
	}
	if currentSpecHash := strings.TrimSpace(runtime.ManagedAppSpecHash(managed.Spec)); currentSpecHash != expectedSpecHash {
		return false, fmt.Sprintf("waiting for managed app %s desired spec to match operation", name)
	}
	if managed.Status.ObservedGeneration < managed.Metadata.Generation {
		return false, fmt.Sprintf("waiting for managed app %s observed generation %d/%d", name, managed.Status.ObservedGeneration, managed.Metadata.Generation)
	}
	if appliedSpecHash := strings.TrimSpace(managed.Status.LastAppliedSpecHash); appliedSpecHash != expectedSpecHash {
		if appliedSpecHash == "" {
			return false, fmt.Sprintf("waiting for managed app %s applied spec hash to be recorded", name)
		}
		return false, fmt.Sprintf("waiting for managed app %s applied spec hash to match operation", name)
	}
	return true, ""
}

func stringMapsEqual(left, right map[string]string) bool {
	if len(left) != len(right) {
		return false
	}
	for key, leftValue := range left {
		if strings.TrimSpace(right[key]) != strings.TrimSpace(leftValue) {
			return false
		}
	}
	return true
}

func tolerationSetsEqual(left, right []runtime.Toleration) bool {
	leftSet := tolerationSet(left)
	rightSet := tolerationSet(right)
	if len(leftSet) != len(rightSet) {
		return false
	}
	for key := range leftSet {
		if _, ok := rightSet[key]; !ok {
			return false
		}
	}
	return true
}

func tolerationSet(in []runtime.Toleration) map[string]struct{} {
	out := make(map[string]struct{}, len(in))
	for _, item := range in {
		key := strings.Join([]string{
			strings.TrimSpace(item.Key),
			strings.TrimSpace(item.Operator),
			strings.TrimSpace(item.Value),
			strings.TrimSpace(item.Effect),
			tolerationSecondsKey(item.TolerationSeconds),
		}, "\x00")
		if item.Key == "" && item.Operator == "" && item.Value == "" && item.Effect == "" && item.TolerationSeconds == nil {
			continue
		}
		out[key] = struct{}{}
	}
	return out
}

func tolerationSecondsKey(seconds *int64) string {
	if seconds == nil {
		return "infinite"
	}
	return strconv.FormatInt(*seconds, 10)
}

func deploymentPrimaryContainerImage(deployment kubeDeployment) string {
	for _, container := range deployment.Spec.Template.Spec.Containers {
		if image := strings.TrimSpace(container.Image); image != "" {
			return image
		}
	}
	return ""
}

// The LIST collection cursor also observes creation after an empty list. A Pod's
// own resourceVersion is not a substitute for the collection observation.
func podListWatchVersion(versions []string) string {
	if len(versions) != 1 {
		return ""
	}
	return strings.TrimSpace(versions[0])
}
