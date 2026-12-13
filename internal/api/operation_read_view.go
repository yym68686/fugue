package api

import (
	"context"

	"fugue/internal/model"
	"fugue/internal/operationview"
)

func (s *Server) projectOperationEvidence(ctx context.Context, ops []model.Operation) {
	reads := s.store.OperationViews()
	if err := operationview.ProjectQueuedDeployments(ctx, reads, ops); err != nil && s.log != nil {
		s.log.Printf("operation deployment links unavailable: %v", err)
	}
	if err := operationview.ProjectFirstDeployStarts(ctx, reads, ops); err != nil && s.log != nil {
		s.log.Printf("operation timing evidence unavailable: %v", err)
	}
}
