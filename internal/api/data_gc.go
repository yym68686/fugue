package api

import (
	"context"

	"fugue/internal/model"
	"fugue/internal/storagemaintenance"
)

func (s *Server) sweepDataNamespaceGC(ctx context.Context, workspace model.DataWorkspace, days int, dryRun bool) (model.DataGCSweepResult, error) {
	return storagemaintenance.SweepDataNamespaceGC(ctx, s.store, workspace, days, dryRun)
}
