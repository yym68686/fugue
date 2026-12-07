package controller

import (
	"context"
	"errors"
	"time"

	"fugue/internal/controller/internal/releaseinventory"
	"fugue/internal/model"
	"fugue/internal/releaseretirement"
	storecontract "fugue/internal/store/contract"
)

// This worker belongs to the active leadership lifetime. Its serial app sweep
// and bounded per-app attempts limit concurrency; shutdown joins before handoff.
func (s *Service) startAppReleaseRetirementWorker(ctx context.Context) func() {
	if !s.Config.KubectlApply {
		return func() {}
	}
	inputs := releaseretirement.SweepInputs{
		ListTargets: s.Store.ListAppReleaseRetirementTargets,
		GetApp: func(id string) (model.App, bool, error) {
			app, err := s.Store.GetApp(id)
			if errors.Is(err, storecontract.ErrNotFound) {
				return model.App{}, false, nil
			}
			return app, err == nil, err
		},
		Retire: s.retryDrainingAppReleaseRetirement,
		ReportError: func(app model.App, err error) {
			if s.Logger != nil {
				s.Logger.Printf("release retirement app=%s deferred: %v", app.ID, err)
			}
		},
	}
	return s.retirementWorker.Start(func(sweep func(context.Context) error) func() {
		return s.startPeriodicReconcile(ctx, 60*time.Second, "app release retirement", func(ctx context.Context) error {
			return sweep(releaseinventory.WithSweep(ctx))
		})
	}, inputs)
}

func (s *Service) reconcileAppReleaseRetirementInline(ctx context.Context, app model.App) error {
	if s.retirementWorker.Active() {
		return nil
	}
	return s.retryDrainingAppReleaseRetirement(ctx, app)
}
