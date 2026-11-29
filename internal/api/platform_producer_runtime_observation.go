package api

import (
	"context"
	"fmt"

	"fugue/internal/api/internal/producerobservation"
)

func (s *Server) platformProducerRuntime() *producerobservation.Runtime {
	s.producerCaptureMu.Lock()
	defer s.producerCaptureMu.Unlock()
	if s.producerCaptureRuntime == nil {
		s.producerCaptureRuntime = producerobservation.New()
	}
	return s.producerCaptureRuntime
}

// ProducerRuntimeObservation is exposed only through the existing private Unix
// provider. It performs no DB/network I/O or enrollment. External evidence must
// bind the socket process to exact Pod/container/owner identities and bracket
// fleet/old-process coverage; a local snapshot cannot certify its own fleet.
func (s *Server) ProducerRuntimeObservation(ctx context.Context) (any, error) {
	if ctx == nil || ctx.Err() != nil {
		return nil, fmt.Errorf("producer runtime observation context unavailable")
	}
	// Private enrollment can perform I/O while holding this setup mutex. A
	// demand-driven observation refuses contention rather than awaiting it.
	if !s.producerCaptureMu.TryLock() {
		return nil, fmt.Errorf("producer runtime setup is busy")
	}
	defer s.producerCaptureMu.Unlock()
	r := s.producerCaptureRuntime
	if r == nil {
		return nil, fmt.Errorf("producer runtime tracking unavailable")
	}
	return r.Snapshot(s.producerCaptureStarted, s.producerCaptureAdmission != nil, s.producerCaptureParticipant.observation), nil
}
