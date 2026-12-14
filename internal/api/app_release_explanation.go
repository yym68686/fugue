package api

import (
	"context"
	"time"

	"fugue/internal/model"
	"fugue/internal/operationview"
	"fugue/internal/releaseflow"
)

// Both debug bundles and the detail endpoint explain the same observed app.
// Never copy runtime messages or the executable app spec into the explanation.
func (s *Server) observedAppWithExplanation(ctx context.Context, app model.App) model.App {
	app = s.overlayManagedAppStatus(ctx, app)
	app.ReleaseExplanation = s.explainAppRelease(ctx, app)
	return app
}

// Optional diagnostics are bounded independently from the app read. Failed
// observations stay unknown and never cause initialization or recovery.
func (s *Server) explainAppRelease(ctx context.Context, app model.App) *model.AppReleaseExplanation {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	reads := s.store.OperationViews()
	var op model.Operation
	if id := app.Status.LastOperationID; id != "" {
		if current, err := reads.AppOperationSummary(ctx, app.TenantID, app.ID, id); err == nil {
			ops := []model.Operation{current}
			if err := operationview.ProjectFirstDeployStarts(ctx, reads, ops); err != nil && current.Type == model.OperationTypeDeploy {
				ops[0].StartedAt = nil
			}
			op = ops[0]
		}
	}
	selected, err := s.store.ReadTrafficSelection(ctx, app.TenantID, app.ID)
	var edge *time.Time
	if err == nil && selected.Serving() {
		edge, _ = s.store.AppTrafficDeliveryVerifiedAt(ctx, selected.Release, selected.Policy)
	}
	return releaseflow.ExplainAppRelease(app, op, selected, edge)
}
