package automation

import (
	"strings"
	"time"

	"fugue/internal/model"
)

// AppObservation is the application input for the observe-only evaluator. It
// intentionally carries no workload credentials, configuration or file data.
type AppObservation struct {
	TenantID, ProjectID string
	Eligible            bool
	Revision, Readiness string
	ReadinessObservedAt time.Time
}

// ObserveApp uses the canonical revision of an already-normalized app spec.
func ObserveApp(app model.App) (AppObservation, error) {
	phase := strings.TrimSpace(strings.ToLower(app.Status.Phase))
	if phase == "" {
		phase = "unknown"
	}
	view := AppObservation{TenantID: app.TenantID, ProjectID: app.ProjectID, Readiness: phase}
	view.Eligible = app.Spec.Replicas > 0 && phase != "disabled" && phase != "deleted" && phase != "deleting"
	if !view.Eligible {
		return view, nil
	}
	var err error
	view.Revision, err = AppRevisionHash(app.Spec)
	if err != nil {
		return view, err
	}
	view.ReadinessObservedAt = app.Status.UpdatedAt.UTC()
	if view.ReadinessObservedAt.IsZero() {
		view.ReadinessObservedAt = app.UpdatedAt.UTC()
	}
	return view, nil
}
