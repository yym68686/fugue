package store

import (
	"context"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/internal/edgeactivationpg"
)

func (s *Store) GetEdgeActivationState() (model.EdgeActivationState, error) {
	return s.pgGetEdgeActivationState()
}

func (s *Store) AdvanceEdgeActivation(advance model.EdgeActivationAdvance) (model.EdgeActivationState, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return edgeactivationpg.Advance(ctx, s.db, advance)
}
