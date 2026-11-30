package releaseretirement

import (
	"context"
	"sort"
	"sync/atomic"

	"fugue/internal/model"
	"fugue/internal/releaseretirement/contract"
)

type SweepInputs struct {
	ListTargets func(context.Context) ([]contract.Target, error)
	GetApp      func(string) (model.App, bool, error)
	Retire      func(context.Context, model.App) error
	ReportError func(model.App, error)
}

// Worker owns the active sweep and its cursor during one leadership lifetime.
type Worker struct{ active atomic.Bool }

func (w *Worker) Active() bool { return w.active.Load() }

// Start uses the caller's serial scheduler and joins outstanding work on stop.
func (w *Worker) Start(schedule func(func(context.Context) error) func(), inputs SweepInputs) func() {
	w.active.Store(true)
	var lastApp string
	stop := schedule(func(ctx context.Context) error { return inputs.sweep(ctx, &lastApp) })
	return func() {
		stop()
		w.active.Store(false)
	}
}

func (in SweepInputs) sweep(ctx context.Context, lastApp *string) error {
	// Discovery carries only app identities. Read full state for matching apps
	// after discovery so a deleted or changed tenant cannot reach retirement.
	targets, err := in.ListTargets(ctx)
	if err != nil {
		return err
	}
	apps := make(map[string]string, len(targets))
	for _, target := range targets {
		apps[target.AppID] = target.TenantID
	}
	ids := make([]string, 0, len(apps))
	for id := range apps {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	start := sort.Search(len(ids), func(i int) bool { return ids[i] > *lastApp })
	for i := range ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		id := ids[(start+i)%len(ids)]
		*lastApp = id
		app, found, err := in.GetApp(id)
		if err != nil {
			return err
		}
		if !found || app.TenantID != apps[id] {
			continue
		}
		if err := in.Retire(ctx, app); err != nil && in.ReportError != nil {
			in.ReportError(app, err)
		}
	}
	return ctx.Err()
}
