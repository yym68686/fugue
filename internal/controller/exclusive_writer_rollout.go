package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/runtime"

	"k8s.io/apimachinery/pkg/util/wait"
)

var errExclusiveWriterStopping = errors.New("exclusive writer handoff is waiting for the previous pods to stop")

// Recreate guards new ReplicaSets. Explicitly drain to zero before changing
// templates because a rollback can reuse a ReplicaSet whose Pod is terminating.
func (s *Service) prepareExclusiveWriterDeployment(ctx context.Context, client *kubeClient, namespace string, app model.App, objects []map[string]any) error {
	if !model.AppUsesExclusiveStorageWriter(app.Spec) || app.Spec.Replicas == 0 {
		return nil
	}
	name := runtime.RuntimeAppResourceName(app)
	object := firstManagedAppDeploymentObject(objects, name)
	if object == nil {
		return fmt.Errorf("exclusive writer rollout has no canonical Deployment")
	}
	var desired kubeDeployment
	body, err := json.Marshal(object)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(body, &desired); err != nil {
		return err
	}

	check := func(ctx context.Context) (bool, error) {
		live, found, err := client.getDeployment(ctx, namespace, name)
		if err != nil {
			return false, err
		}
		scaledToZero := found && live.Spec.Replicas != nil && *live.Spec.Replicas == 0
		waitingForZero := found && (live.Metadata.Generation == 0 || live.Status.ObservedGeneration < live.Metadata.Generation ||
			live.Status.Replicas != 0 || live.Status.ReadyReplicas != 0 || live.Status.AvailableReplicas != 0)
		if found && !scaledToZero {
			key := runtime.FugueAnnotationReleaseKey
			if live.Spec.Strategy.Type == "Recreate" && live.Spec.Template.Metadata.Annotations[key] == desired.Spec.Template.Metadata.Annotations[key] &&
				!managedDeploymentAuxiliaryTemplateChanged(live, desired) {
				return true, nil
			}
		}
		if found && (!scaledToZero || waitingForZero && live.Spec.Strategy.Type == "Recreate") {
			// Use the observed version so a concurrent Deployment change cannot
			// silently turn this into a stop of a different serving revision.
			if live.Metadata.ResourceVersion == "" {
				return false, fmt.Errorf("exclusive writer predecessor has no resource version")
			}
			patch := map[string]any{
				"metadata": map[string]any{"resourceVersion": live.Metadata.ResourceVersion},
				"spec": map[string]any{
					"replicas": 0,
					"strategy": runtime.StoppedDeploymentStrategy(),
				},
			}
			_, err := client.doRequest(ctx, http.MethodPatch, deploymentAPIPath(namespace, name), "application/merge-patch+json", patch, nil)
			return false, err
		}
		if waitingForZero {
			return false, nil
		}
		pods, err := client.listPodsBySelector(ctx, namespace, managedAppPodLabelSelector(app))
		if err != nil {
			return false, err
		}
		for _, pod := range pods {
			if pod.Status.Phase != "Failed" && pod.Status.Phase != "Succeeded" {
				return false, nil
			}
		}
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
