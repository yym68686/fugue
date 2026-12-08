package store

import (
	"context"
	"fugue/internal/model"
	"fugue/internal/store/internal/edgeactivationpg"
	"time"
)

func (s *Store) GetEdgeActivationState() (model.EdgeActivationState, error) {
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.EdgeActivationState, error) {
		return edgeactivationpg.ReadActivation(ctx, s.db)
	})
}

func (s *Store) AdvanceEdgeActivation(advance model.EdgeActivationAdvance) (model.EdgeActivationState, error) {
	return withTimeoutValue(s, 15*time.Second, func(ctx context.Context) (model.EdgeActivationState, error) {
		return edgeactivationpg.Advance(ctx, s.db, advance)
	})
}

func (s *Store) pgVerifyEdgeActivationReadiness(ctx context.Context) error {
	return edgeactivationpg.VerifyReadiness(ctx, s.db)
}

func (s *Store) pgListRouteEdgeNodes(edgeGroupID string) ([]model.EdgeNode, []model.EdgeGroup, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return edgeactivationpg.ListRouteNodes(ctx, s.db, edgeGroupID)
}
