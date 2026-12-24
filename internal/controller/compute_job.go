package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/store"
)

// Only the elected controller claims work. A bounded pass leaves unavailable
// nodes to the next observation instead of holding an operation worker.
func (s *Service) reconcileComputeJobs(ctx context.Context) error {
	var failures []error
	for i := 0; i < 8 && ctx.Err() == nil; i++ {
		j, err := s.Store.ClaimComputeJob(ctx)
		if err != nil {
			return errors.Join(append(failures, err)...)
		}
		if j == nil {
			break
		}
		task, cancel := context.WithTimeout(ctx, 15*time.Second)
		err = s.observeComputeJob(task, *j)
		cancel()
		if err != nil {
			failures = append(failures, fmt.Errorf("job %s: %w", j.ID, err))
		}
	}
	return errors.Join(failures...)
}

func (s *Service) observeComputeJob(ctx context.Context, j store.ComputeJobClaim) error {
	c, err := s.kubeClient()
	if err != nil {
		return err
	}
	if j.FinishedAt != nil {
		if err := removeJobPod(ctx, c, j, ""); err != nil {
			return err
		}
		return s.Store.CompleteComputeJobCleanup(ctx, j)
	}
	if j.Dispatch {
		if j.InputsUnavailable {
			return s.finishUnstartedJob(ctx, j, "LaunchInputsUnavailable")
		}
		return s.launchComputeJob(ctx, c, j)
	}
	pod, found, err := jobPodRead(ctx, c, j)
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	if !found {
		if j.PodUID == "" {
			// An unacknowledged dispatch cannot have passed the required secret gate.
			return s.finishUnstartedJob(ctx, j, "LaunchNotConfirmed")
		}
		return s.Store.RecordComputeJob(ctx, j, store.ComputeJobObservation{Status: store.JobUnknown, Reason: "PodNotObserved", PodUID: j.PodUID})
	}
	if j.PodUID == "" {
		// A prior lease stopped before the POST reply was durable. Do not grant
		// execution to an object whose original create receipt is missing.
		j.PodUID = pod.ObservedUID
		return s.finishUnstartedJob(ctx, j, "LaunchNotConfirmed")
	}
	// A pod may remain unscheduled indefinitely. Take it out of the queue
	// only if the same resource version is still unbound and has never run.
	if pod.Spec.NodeName == "" && pod.Status.Phase == "Pending" && j.StartedAt == nil && !now.Before(jobDeadline(j)) {
		if pod.ObservedResizeState == nil || pod.ObservedResizeState.Metadata.ResourceVersion == "" {
			return errors.New("unbound job has no resource version")
		}
		if err := removeJobPod(ctx, c, j, pod.ObservedResizeState.Metadata.ResourceVersion); err != nil {
			return err
		}
		return s.finishUnstartedJob(ctx, j, "SchedulingDeadlineExceeded")
	}
	observation := jobObservation(j, pod, now)
	if observation.FinishedAt != nil {
		observation.Log = jobLogTail(ctx, c, j)
	} else if j.InputsUnavailable && observation.Status == store.JobStarting {
		// A previous delivery may have succeeded despite a lost receipt.
		// Observe the same UID until its timeout or a definitive exit.
		observation.Status = store.JobUnknown
		observation.Reason = "LaunchInputsUnavailable"
	} else if j.Inputs != nil && observation.Status == store.JobStarting {
		if err := issueJobInputs(ctx, c, j); err != nil {
			return err
		}
		observation.InputsDelivered = true
	}
	return s.Store.RecordComputeJob(ctx, j, observation)
}

func (s *Service) finishUnstartedJob(ctx context.Context, j store.ComputeJobClaim, reason string) error {
	now := time.Now().UTC()
	status := store.JobFailed
	if !now.Before(jobDeadline(j)) {
		status = store.JobTimedOut
	}
	return s.Store.RecordComputeJob(ctx, j, store.ComputeJobObservation{Status: status, Reason: reason, PodUID: j.PodUID, FinishedAt: &now})
}

func (s *Service) launchComputeJob(ctx context.Context, c *kubeClient, j store.ComputeJobClaim) error {
	if !j.Dispatch || j.Inputs == nil || j.PodUID != "" {
		return errors.New("invalid launch claim")
	}
	tenant, err := s.Store.GetTenant(j.TenantID)
	if err != nil || tenant.Status == model.TenantStatusAccessHeld {
		return s.finishUnstartedJob(ctx, j, "TenantUnavailable")
	}
	app, err := s.Store.GetAppMetadata(j.AppID)
	if err != nil || app.TenantID != j.TenantID || app.ProjectID != j.ProjectID ||
		app.Spec.Image != j.Image || app.Status.CurrentRuntimeID != j.RuntimeID || !store.ComputeJobSourceReady(app) {
		return s.finishUnstartedJob(ctx, j, "SourceChanged")
	}
	target, err := s.Store.GetRuntime(j.RuntimeID)
	if err != nil || target.Type != model.RuntimeTypeManagedShared {
		return s.finishUnstartedJob(ctx, j, "RuntimeUnavailable")
	}
	pods, err := c.listPodSnapshotBySelector(ctx, runtime.NamespaceForTenant(j.TenantID), managedAppPodLabelSelector(app))
	if err != nil {
		return s.finishUnstartedJob(ctx, j, "SourceObservationFailed")
	}
	image, err := activeJobImage(j.Image, pods.Items)
	if err != nil {
		return s.finishUnstartedJob(ctx, j, "SourceIdentityUnavailable")
	}
	remaining := int64(time.Until(jobDeadline(j)) / time.Second)
	if remaining <= 0 {
		return s.finishUnstartedJob(ctx, j, "DeadlineExceeded")
	}
	request := jobPod(j, image, runtime.SchedulingForRuntime(target), remaining)
	var pod kubePod
	code, err := c.doJSON(ctx, http.MethodPost, jobAPIBase(c, j)+"/pods", request, &pod)
	if err != nil {
		if code >= 400 && code < 500 && code != http.StatusRequestTimeout {
			return s.finishUnstartedJob(ctx, j, fmt.Sprintf("PodRejected%d", code))
		}
		// A lost response is not a license to submit another execution.
		return fmt.Errorf("pod submission not confirmed, status %d", code)
	}
	if pod.ObservedUID == "" || pod.Metadata.Labels[jobOwnerLabel] != j.ID || pod.Metadata.Name != computeJobName(j.ID) {
		return errors.New("missing launch identity")
	}
	return s.Store.RecordComputeJob(ctx, j, store.ComputeJobObservation{Status: store.JobStarting, PodUID: pod.ObservedUID})
}

func jobObservation(j store.ComputeJobClaim, pod kubePod, now time.Time) store.ComputeJobObservation {
	result := store.ComputeJobObservation{PodUID: j.PodUID, Status: store.JobStarting, StartedAt: j.StartedAt}
	for _, st := range pod.Status.ContainerStatuses {
		if st.Name != "task" {
			continue
		}
		if t := st.State.Terminated; t != nil {
			start, finish := parseKubeTimestamp(t.StartedAt), parseKubeTimestamp(t.FinishedAt)
			if !start.IsZero() {
				result.StartedAt = &start
			}
			if finish.IsZero() {
				finish = now
			}
			result.FinishedAt = &finish
			result.ExitCode = &t.ExitCode
			result.Status = store.JobFailed
			result.Reason = t.Reason
			if pod.Status.Reason == "DeadlineExceeded" {
				result.Status = store.JobTimedOut
				result.Reason = "DeadlineExceeded"
			} else if t.ExitCode == 0 && result.StartedAt != nil && pod.Status.Phase != "Failed" {
				result.Status = store.JobSucceeded
			}
			return result
		}
		if r := st.State.Running; r != nil {
			start := parseKubeTimestamp(r.StartedAt)
			if !start.IsZero() {
				result.StartedAt = &start
			}
			result.InputsDelivered = true
			result.Status = store.JobRunning
		}
		if w := st.State.Waiting; w != nil {
			result.Reason = w.Reason
		}
	}
	if pod.Status.Phase == "Failed" && pod.Status.Reason == "DeadlineExceeded" && result.Status != store.JobRunning {
		result.Status = store.JobTimedOut
		result.FinishedAt = &now
		result.Reason = pod.Status.Reason
	} else if pod.Status.Phase == "Failed" || pod.Status.Phase == "Succeeded" || pod.Status.Phase == "Unknown" || !now.Before(jobDeadline(j)) {
		// A lost node or missing exit receipt does not prove a successful exit.
		result.Status = store.JobUnknown
		result.Reason = "WaitingForTermination"
	}
	return result
}
