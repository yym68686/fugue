package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/runtime"

	"k8s.io/apimachinery/pkg/util/wait"
)

var errExclusiveWriterStopping = errors.New("exclusive writer handoff is waiting for the previous pods to stop")

func writerDeployment(object map[string]any) (kubeDeployment, error) {
	var deployment kubeDeployment
	data, err := json.Marshal(object)
	if err != nil {
		return deployment, err
	}
	err = json.Unmarshal(data, &deployment)
	return deployment, err
}

// Recreate guards new ReplicaSets. Explicitly drain to zero before changing
// templates because a rollback can reuse a ReplicaSet whose Pod is terminating.
func (s *Service) prepareExclusiveWriterDeployment(ctx context.Context, client *kubeClient, namespace string, app model.App, objects []map[string]any) error {
	if !model.AppUsesExclusiveStorageWriter(app.Spec) || app.Spec.Replicas == 0 {
		return nil
	}
	name := runtime.RuntimeAppResourceName(app)
	object := firstManagedAppDeploymentObject(objects, name)
	identity := map[string]string{runtime.FugueLabelAppID: app.ID, runtime.FugueLabelTenantID: app.TenantID}
	_, targetNS := objectNameAndNamespace(namespace, object)
	if !isDeploymentObject(object) || targetNS != namespace || !appWorkloadOwnerMatches(objectMapField(object, "metadata"), identity) {
		return fmt.Errorf("exclusive writer rollout has no canonical Deployment")
	}
	desired, err := writerDeployment(object)
	if err != nil {
		return err
	}
	if desired.Spec.Replicas == nil || *desired.Spec.Replicas != 1 || app.Spec.Replicas != 1 ||
		desired.Spec.Strategy.Type != "Recreate" || deploymentRequiresZeroDowntime(object) {
		return fmt.Errorf("exclusive writer rollout requires one replica and Recreate")
	}

	normalizeDeploymentStrategyForApply(object)
	path := deploymentAPIPath(namespace, name)
	var predecessor string
	check := func(ctx context.Context) (bool, error) {
		raw, found, err := client.getRawDeployment(ctx, namespace, name)
		if err != nil {
			return false, err
		}
		if found && !ownedDeployment(raw, object, namespace) {
			return false, fmt.Errorf("exclusive writer Deployment identity changed")
		}
		live, err := writerDeployment(raw)
		if err != nil {
			return false, err
		}
		if predecessor != "" && predecessor != live.Metadata.UID {
			return false, errKubeConflict
		}
		predecessor = live.Metadata.UID
		if found {
			if live.Spec.Replicas == nil {
				return false, fmt.Errorf("exclusive writer Deployment has no replica count")
			}
			recreate := live.Spec.Strategy.Type == "Recreate"
			key := runtime.FugueAnnotationReleaseKey
			release := desired.Spec.Template.Metadata.Annotations[key]
			sameRelease := release != "" && live.Spec.Template.Metadata.Annotations[key] == release
			if *live.Spec.Replicas == 1 && recreate && sameRelease && !managedDeploymentAuxiliaryTemplateChanged(live, desired) {
				return true, nil
			}
			// A previous stop using Recreate may leave multiple active
			// ReplicaSets. An unobserved generation alone is not a stuck stop.
			hasReplicas := live.Status.Replicas != 0 || live.Status.UpdatedReplicas != 0 ||
				live.Status.ReadyReplicas != 0 || live.Status.AvailableReplicas != 0
			if *live.Spec.Replicas != 0 || (recreate && hasReplicas) {
				return false, client.patchAppWorkloadObject(ctx, path, raw, map[string]any{
					"spec": map[string]any{"replicas": 0, "strategy": runtime.StoppedDeploymentStrategy()},
				})
			}
			if hasReplicas || live.Metadata.Generation == 0 || live.Status.ObservedGeneration < live.Metadata.Generation {
				return false, nil
			}
		}

		// An informer can lag a terminating writer. A rename must not hide
		// a Pod with the same stable app identity.
		pods, err := client.listPodSnapshotBySelector(ctx, namespace, appWorkloadSelector(app.ID, app.TenantID))
		if err != nil {
			return false, err
		}
		if pods.Items == nil || pods.Metadata.Continue != "" {
			return false, fmt.Errorf("incomplete exclusive writer Pod inventory")
		}
		for _, pod := range pods.Items {
			if pod.Status.Phase != "Failed" && pod.Status.Phase != "Succeeded" {
				return false, nil
			}
		}
		if !found {
			return true, nil
		}
		if live.Spec.Strategy.Type != "Recreate" {
			// The stop can leave rollingUpdate owned by an Update manager.
			// Even forced server-side apply of null need not remove it.
			// Clear it by merge patch at zero, then wait for observation
			// before touching the template or starting a writer.
			return false, client.patchAppWorkloadObject(ctx, path, raw, map[string]any{
				"spec": map[string]any{"strategy": nestedObjectValue(object, "spec", "strategy")},
			})
		}
		// Preserve the immutable selector before conditional apply. Its
		// failure must never enter the destructive selector repair path.
		preserveMovedProjectDeploymentSelectorFromLive(raw, object)
		// The exact drained generation is the only one allowed to restart.
		meta := objectMapField(object, "metadata")
		meta["uid"], meta["resourceVersion"] = live.Metadata.UID, live.Metadata.ResourceVersion
		return true, nil
	}

	if managedAppApplySourceFromContext(ctx).Source != managedAppApplySourceOperation {
		ready, err := check(ctx)
		if err == nil && !ready {
			return errExclusiveWriterStopping
		}
		return err
	}
	timeout := s.Config.ManagedAppRolloutTimeout
	if timeout <= 0 {
		timeout = config.DefaultManagedAppRolloutTimeout
	}
	err = wait.PollUntilContextTimeout(ctx, 2*time.Second, timeout, true, check)
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%w: %w", errExclusiveWriterStopping, err)
	}
	return err
}
