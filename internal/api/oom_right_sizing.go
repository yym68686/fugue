package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/oomrightsizing"
	"fugue/internal/runtime"
	"fugue/internal/store"
)

func (s *Server) startOOMRightSizingLoop(ctx context.Context) <-chan struct{} {
	if s == nil || s.store == nil || ctx == nil {
		return joinWarmerTasks()
	}
	return startWarmerTask(ctx, func() { s.oomRightSizing.Run(ctx, s.oomRightSizingPorts()) })
}

func (s *Server) applyOOMRightSizingOnce(ctx context.Context) {
	s.oomRightSizing.Sweep(ctx, s.oomRightSizingPorts())
}

func defaultNewAppLogsClient(namespace string) (appLogsClient, error) {
	return newKubeLogsClient(namespace)
}

func (s *Server) usesDefaultAppLogsClient() bool {
	if s == nil || s.newLogsClient == nil {
		return false
	}
	return reflect.ValueOf(s.newLogsClient).Pointer() == reflect.ValueOf(defaultNewAppLogsClient).Pointer()
}

func (s *Server) oomRightSizingPorts() oomrightsizing.SweepPorts {
	ports := oomrightsizing.SweepPorts{
		Apps: func() ([]model.App, error) {
			if s.usesDefaultAppLogsClient() {
				if hasOOM, ready := sharedAPIKubeReadInformer.hasAnyOOMKilledPod(); ready && !hasOOM {
					return nil, nil
				}
			}
			return s.store.ListApps("", true)
		},
		Managed: func(app model.App) bool {
			runtimeObj, err := s.store.GetRuntime(app.Spec.RuntimeID)
			return err == nil && runtimeObj.Type != model.RuntimeTypeExternalOwned
		},
		Namespace: func(app model.App) string { return runtime.NamespaceForTenant(app.TenantID) },
		Open:      s.openOOMRightSizingObserver,
		HasActive: s.appHasActiveDeployOperation,
		Enqueue:   s.queueOOMRightSizingDeploy,
		AppLimit:  s.queueOOMAppMemoryLimitResize,
	}
	if s.log != nil {
		ports.Logf = s.log.Printf
	}
	return ports
}

func (s *Server) openOOMRightSizingObserver(namespace string) (oomrightsizing.Observer, error) {
	client, err := s.newLogsClient(namespace)
	if err != nil {
		return oomrightsizing.Observer{}, err
	}
	observer := oomrightsizing.Observer{
		Terminations: func(ctx context.Context, app model.App, target string) ([]oomrightsizing.Termination, error) {
			selector, container, err := runtimeLogTarget(app, target)
			if err != nil {
				return nil, nil
			}
			pods, err := client.listPodsBySelector(ctx, namespace, selector)
			if err != nil {
				return nil, err
			}
			if target != "app" {
				return oomTerminations(pods), nil
			}
			live := make([]kubePodInfo, 0, len(pods))
			for _, pod := range pods {
				for _, status := range pod.Status.ContainerStatuses {
					if status.Name == container && status.LastState.Terminated != nil && status.LastState.Terminated.Reason == "OOMKilled" {
						pod.Status.ContainerStatuses = []kubeContainerStatus{status}
						pod.Status.InitContainerStatuses = nil
						live = append(live, pod)
						break
					}
				}
			}
			if len(live) == 0 {
				return nil, nil
			}
			// Prefer the live Service selector to stale app observations. The
			// controller independently proves ownership and the exact OOM event.
			reader, ok := client.(interface {
				doJSON(context.Context, string, string, any) error
			})
			if !ok {
				return nil, fmt.Errorf("app OOM observer cannot read the serving Service")
			}
			labels, err := appOOMServingSelector(ctx, reader, namespace, app)
			if err != nil {
				return nil, err
			}
			return oomTerminations(appOOMServingPods(live, labels)), nil
		},
	}
	if closer, ok := client.(interface{ closeIdleConnections() }); ok {
		observer.Close = closer.closeIdleConnections
	}
	return observer, nil
}

func appOOMServingSelector(ctx context.Context, reader interface {
	doJSON(context.Context, string, string, any) error
}, namespace string, app model.App) (map[string]string, error) {
	var svc struct {
		Spec struct {
			Selector map[string]string `json:"selector"`
		} `json:"spec"`
	}
	path := "/api/v1/namespaces/" + url.PathEscape(namespace) + "/services/" + url.PathEscape(runtime.RuntimeAppServiceName(app))
	if err := reader.doJSON(ctx, http.MethodGet, path, &svc); err != nil {
		var status *kubeStatusError
		if errors.As(err, &status) && status.StatusCode == http.StatusNotFound {
			// A managed worker without a Service can only use its canonical
			// deployment's workload label, never a revision or preview.
			return map[string]string{runtime.FugueLabelAppWorkload: runtime.RuntimeAppResourceName(app)}, nil
		}
		return nil, err
	}
	if svc.Spec.Selector[runtime.FugueLabelAppID] != app.ID || svc.Spec.Selector[runtime.FugueLabelTenantID] != app.TenantID {
		return nil, fmt.Errorf("app OOM serving Service ownership is unverified")
	}
	return svc.Spec.Selector, nil
}

func appOOMServingPods(pods []kubePodInfo, selector map[string]string) []kubePodInfo {
	out := make([]kubePodInfo, 0, len(pods))
	for _, pod := range pods {
		match := true
		for key, want := range selector {
			if pod.Metadata.Labels[key] != want {
				match = false
				break
			}
		}
		if match {
			out = append(out, pod)
		}
	}
	return out
}

func oomTerminations(pods []kubePodInfo) []oomrightsizing.Termination {
	var observations []oomrightsizing.Termination
	for _, pod := range pods {
		for _, group := range [][]kubeContainerStatus{pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses} {
			for _, status := range group {
				for _, state := range []struct {
					name   string
					detail *kubeStateDetail
				}{{"state", status.State.Terminated}, {"last-state", status.LastState.Terminated}} {
					if state.detail != nil {
						observations = append(observations, oomrightsizing.Termination{
							Pod: pod.Metadata.Name, Container: status.Name, State: state.name, Reason: state.detail.Reason,
							PodUID: pod.Metadata.UID, Ready: status.Ready && status.State.Running != nil && pod.Status.Phase == "Running" && pod.Metadata.DeletionTimestamp == "",
							Restarts: int(status.RestartCount), FinishedAt: state.detail.FinishedAt, PodCreatedAt: pod.Metadata.CreationTimestamp,
						})
					}
				}
			}
		}
	}
	return observations
}

func (s *Server) queueOOMAppMemoryLimitResize(app model.App, terminations []oomrightsizing.Termination, now time.Time) (bool, error) {
	limit := model.EffectiveAppMemoryLimitMebibytes(app.Spec)
	if !config.AppMemoryLimitResizeEnabled() || !model.AppMemoryLimitAutoEnabled(app.Spec) ||
		model.NextAutomaticAppMemoryLimitMebibytes(limit) <= limit {
		return false, nil
	}
	latest, actor := latestAppOOMLimitEvent(app, terminations, now)
	if actor == "" {
		return false, nil
	}
	ops, err := s.store.ListOperationsByApp(app.TenantID, false, app.ID)
	if err != nil {
		return false, err
	}
	for _, op := range ops {
		if op.RequestedByType == model.ActorTypeSystem && op.RequestedByID == actor {
			return false, nil
		}
		switch op.Status {
		case model.OperationStatusPending, model.OperationStatusRunning, model.OperationStatusWaitingAgent:
			return true, nil
		}
		if op.Type == model.OperationTypeAppMemoryLimitResize && op.CompletedAt != nil &&
			!latest.After(*op.CompletedAt) {
			return false, nil
		}
	}
	op, err := s.store.EnqueueOOMAppMemoryLimitResize(app, actor)
	if errors.Is(err, store.ErrConflict) {
		return true, nil
	}
	if err == nil && s.log != nil {
		s.log.Printf("automatic app memory limit resize queued app=%s operation=%s current=%dMi target=%dMi", app.ID, op.ID, limit, model.NextAutomaticAppMemoryLimitMebibytes(limit))
	}
	return err == nil, err
}

func latestAppOOMLimitEvent(app model.App, terminations []oomrightsizing.Termination, now time.Time) (time.Time, string) {
	container := runtime.RuntimeResourceName(app.Name)
	var latest time.Time
	var uid string
	for _, event := range terminations {
		if event.Container != container || event.State != "last-state" || event.Reason != "OOMKilled" ||
			!event.Ready || event.Restarts < 1 || strings.TrimSpace(event.PodUID) == "" || event.FinishedAt == nil ||
			event.FinishedAt.IsZero() || event.FinishedAt.After(now) ||
			now.Sub(*event.FinishedAt) > model.AppOOMResizeLookback {
			continue
		}
		if event.FinishedAt.After(latest) || (event.FinishedAt.Equal(latest) && event.PodUID > uid) {
			latest, uid = *event.FinishedAt, event.PodUID
		}
	}
	if uid == "" {
		return time.Time{}, ""
	}
	return latest, model.AppMemoryLimitOOMActor(app.ID, uid, latest)
}

func (s *Server) queueOOMRightSizingDeploy(app model.App, targets []oomrightsizing.Target) error {
	return oomrightsizing.Enqueue(app, targets, oomrightsizing.AdmissionPorts{
		HasActive: s.appHasActiveDeployOperation,
		Exists:    s.oomRightSizingOperationExists,
		Baseline:  s.recoverAppDeployBaseline,
		Validate:  s.validateAutoscalingTenantEnvelope,
		Submit: func(app model.App, requestID string, spec model.AppSpec, source *model.AppSource) error {
			_, err := s.store.EnqueueOOMRightSizingDeploy(app, requestID, spec, source)
			return err
		},
		IsConflict: func(err error) bool { return errors.Is(err, store.ErrConflict) },
	})
}

func (s *Server) oomRightSizingOperationExists(app model.App, requestedByID string) (bool, error) {
	operations, err := s.store.ListOperationsByApp(app.TenantID, false, app.ID)
	if err != nil {
		return false, err
	}
	for _, operation := range operations {
		if operation.RequestedByType == model.ActorTypeSystem &&
			operation.RequestedByID == requestedByID {
			return true, nil
		}
	}
	return false, nil
}

func (s *Server) validateAutoscalingTenantEnvelope(app model.App, desired model.AppSpec) error {
	total, err := s.store.GetTenantResourceCommitment(app.TenantID)
	if err != nil {
		return err
	}
	billing, err := s.store.GetTenantBillingSummary(app.TenantID)
	if err != nil {
		return err
	}
	if next, exceeds := oomrightsizing.ProjectTenantCommitment(app, desired, total, billing.ManagedCap); exceeds {
		return fmt.Errorf(
			"%w: autoscaling projection cpu=%dm/%dm memory=%dMi/%dMi across all tenant runtimes",
			store.ErrBillingCapExceeded,
			next.CPUMilliCores,
			billing.ManagedCap.CPUMilliCores,
			next.MemoryMebibytes,
			billing.ManagedCap.MemoryMebibytes,
		)
	}
	return nil
}
