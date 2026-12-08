package store

import (
	"context"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/internal/edgeactivationpg"
)

func (s *Store) AdvanceEdgeRemediation(advance model.EdgeRemediationAdvance) (model.EdgeActivationState, error) {
	return withTimeoutValue(s, 15*time.Second, func(ctx context.Context) (model.EdgeActivationState, error) {
		return edgeactivationpg.AdvanceRemediation(ctx, s.db, advance)
	})
}
