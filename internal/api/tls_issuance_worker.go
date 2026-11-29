package api

import (
	"context"

	"fugue/internal/store"
	"fugue/internal/tlsissuer"
)

func (s *Server) StartBackgroundTLSIssuance(ctx context.Context) {
	var logf func(string, ...any)
	if s.log != nil {
		logf = s.log.Printf
	}
	tlsissuer.Run(ctx, s.store, store.TLSIssuanceAPIWriter, logf)
}
