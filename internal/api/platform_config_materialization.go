package api

import (
	"context"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer/materialization"
	"fugue/internal/store"
)

type platformConfigStoredInputs = store.PlatformProducerInputs
type platformCompilationSource = materialization.Source
type platformConfigCompileResponse = materialization.Result

type platformConfigReferenceError struct{ reason string }

func (err *platformConfigReferenceError) Error() string { return err.reason }

func (s *Server) materializePlatformCompilation(ctx context.Context, compiled platformconfig.CompileResult, principal model.Principal, inputs *platformConfigStoredInputs, sources ...platformCompilationSource) (platformConfigCompileResponse, error) {
	materializer := materialization.Materializer{
		Store:                   s.store,
		Log:                     s.log,
		ValidateCellDNS:         s.validateCellDNSCompilation,
		ValidateRetainedTraffic: s.validateRetainedTrafficCompilation,
		ValidateReferences:      s.validateReleaseSetReferences,
		AppendAudit:             s.appendAudit,
	}
	result, err := materializer.Persist(ctx, compiled, principal, inputs, sources...)
	if reference, ok := err.(*materialization.ReferenceError); ok {
		return result, &platformConfigReferenceError{reason: reference.Reason}
	}
	return result, err
}
