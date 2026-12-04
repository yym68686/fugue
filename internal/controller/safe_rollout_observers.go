package controller

import (
	"context"
	"errors"
	"time"

	"fugue/internal/controller/internal/edgeevidence"
	"fugue/internal/model"
	"fugue/internal/originbinding"
)

const safeRolloutDrainMetricsLookback = 20 * time.Minute

type safeRolloutEdgeBundleObserver interface {
	WaitForSafeRolloutEdgeRouteBundle(ctx context.Context, app model.App, release model.AppRelease, targetCandidateWeight int, since time.Time) (safeRolloutEdgeBundleObservation, error)
}

func (s *Service) recheckCanonicalOriginDispatch(ctx context.Context, app model.App, release model.AppRelease, since time.Time) error {
	selected, err := originbinding.SelectApplication(s.Config.OriginDirectTargets, app.TenantID, app.ID)
	if err != nil || !selected {
		return err
	}
	proof, err := s.observeSafeRolloutRetirementTraffic(context.WithValue(ctx, backgroundReleaseRetirementKey{}, true), app, release, since)
	if err != nil || !proof.Ready {
		return errors.New("current edge dispatch through the promoted Service VIP is unconfirmed")
	}
	return nil
}

type backgroundReleaseRetirementKey struct{}

// Background cleanup observes the same complete proof once rather than
// waiting for a publication to converge while other releases queue behind it.
// Foreground promotions retain their existing bounded wait semantics.
func (s *Service) observeSafeRolloutRetirementTraffic(ctx context.Context, app model.App, release model.AppRelease, since time.Time) (safeRolloutEdgeBundleObservation, error) {
	observer := s.edgeBundleObserverForSafeRollout()
	if background, _ := ctx.Value(backgroundReleaseRetirementKey{}).(bool); background {
		if live, ok := observer.(edgeevidence.Observer); ok {
			return live.ObserveOnce(ctx, app, release, 0, since)
		}
	}
	return observer.WaitForSafeRolloutEdgeRouteBundle(ctx, app, release, 0, since)
}

type safeRolloutEdgeBundleObservation = edgeevidence.Observation

type safeRolloutDrainMetricsQuerier interface {
	QuerySafeRolloutDrainMetrics(ctx context.Context, app model.App, previous model.AppRelease, since time.Time) (safeRolloutDrainMetrics, error)
}

type safeRolloutDrainMetrics struct {
	Ready                bool
	ActiveConnections    int
	MaxActiveConnections int
	SampleCount          int
	FinalCount           int
	ObserverErrors       int
	Source               string
	ObservedAt           time.Time
	Summary              map[string]any
	Workload             *releaseDrainWorkload
}
