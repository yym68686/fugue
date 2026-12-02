package store

import (
	"context"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/internal/edgeactivationpg"
)

func (s *Store) pgGetEdgeActivationState() (model.EdgeActivationState, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return edgeactivationpg.ReadActivation(ctx, s.db)
}

func (s *Store) pgVerifyEdgeActivationReadiness(ctx context.Context) error {
	return edgeactivationpg.VerifyReadiness(ctx, s.db)
}

func (s *Store) pgListRouteEdgeNodes(edgeGroupID string) ([]model.EdgeNode, []model.EdgeGroup, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return edgeactivationpg.ListRouteNodes(ctx, s.db, edgeGroupID)
}
