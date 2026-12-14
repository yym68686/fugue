package store

import (
	"context"
	"database/sql"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/internal/edgenetwork"
)

func (s *Store) edgeNetwork() edgenetwork.Repository {
	return edgenetwork.NewRepository(s.db, func(ctx context.Context, tx *sql.Tx, cutoff time.Time) (bool, error) {
		return apiMayPruneDuringSampleIngestion(ctx, tx, networkSampleRetention, cutoff)
	}, ErrInvalidInput)
}

func (s *Store) RecordEdgeNetworkSamples(ctx context.Context, samples []model.EdgeNetworkSample, pruneBefore time.Time) error {
	return s.edgeNetwork().RecordEdgeNetworkSamples(ctx, samples, pruneBefore)
}

func (s *Store) RecordEdgeAPIPassiveFrontSamples(ctx context.Context, samples []model.EdgeNetworkSample) (bool, error) {
	return s.edgeNetwork().RecordPassiveFrontSamples(ctx, samples, lockAPIPassiveASNWrite)
}

func (s *Store) RecordEdgeNetworkRouteWitnesses(ctx context.Context, samples []model.EdgeNetworkSample, pruneBefore time.Time) error {
	return s.edgeNetwork().RecordEdgeNetworkRouteWitnesses(ctx, samples, pruneBefore)
}

func (s *Store) ListEdgeNetworkSamples(ctx context.Context, hostname string, since time.Time, limit int) ([]model.EdgeNetworkSample, error) {
	return s.edgeNetwork().ListEdgeNetworkSamples(ctx, hostname, since, limit)
}

func (s *Store) ListEdgeNetworkRouteWitnesses(ctx context.Context, hostname string, since time.Time, limit int) ([]model.EdgeNetworkSample, error) {
	return s.edgeNetwork().ListEdgeNetworkRouteWitnesses(ctx, hostname, since, limit)
}

func (s *Store) ListPassiveEdgeNetworkSamples(ctx context.Context, edgeIDs []string, since, before time.Time, limit int) ([]model.EdgeNetworkSample, error) {
	return s.edgeNetwork().ListPassiveEdgeNetworkSamples(ctx, edgeIDs, since, before, limit)
}

func (s *Store) RecordEdgeClientProbeReport(ctx context.Context, report model.EdgeClientProbeReport) error {
	return s.edgeNetwork().RecordEdgeClientProbeReport(ctx, report)
}

func (s *Store) ListEdgeClientProbeReports(ctx context.Context, hostname string, since time.Time, limit int) ([]model.EdgeClientProbeReport, error) {
	return s.edgeNetwork().ListEdgeClientProbeReports(ctx, hostname, since, limit)
}

func (s *Store) LatestClientProbeTimes(ctx context.Context, since, now time.Time) (map[string]time.Time, error) {
	return s.edgeNetwork().LatestClientProbeTimes(ctx, since, now)
}

func (s *Store) EdgeServiceRTT(ctx context.Context, edge string, since, before time.Time) (float64, int, time.Time, error) {
	return s.edgeNetwork().ServiceRTT(ctx, edge, since, before)
}
