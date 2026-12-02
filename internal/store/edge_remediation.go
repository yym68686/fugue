package store

import (
	"context"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/internal/edgeactivationpg"
)

func (s *Store) AdvanceEdgeRemediation(advance model.EdgeRemediationAdvance) (model.EdgeActivationState, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return edgeactivationpg.AdvanceRemediation(ctx, s.db, advance)
}
