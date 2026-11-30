package api

import (
	"context"

	"fugue/internal/api/internal/producerobservation"
)

func (s *Server) platformProducerRuntime() *producerobservation.Runtime {
	return s.producerCapture.Runtime()
}

// ProducerRuntimeObservation is exposed only through the existing private Unix
// provider. It performs no DB/network I/O or enrollment. External evidence must
// bind the socket process to exact Pod/container/owner identities and bracket
// fleet/old-process coverage; a local snapshot cannot certify its own fleet.
func (s *Server) ProducerRuntimeObservation(ctx context.Context) (any, error) {
	return s.producerCapture.Observe(ctx)
}

func (s *Server) captureAdmission() producerobservation.Admission {
	if s.testProducerCaptureAdmission != nil {
		return s.testProducerCaptureAdmission
	}
	return s.producerCapture.Admission()
}

func (s *Server) closePlatformProducerCaptureParticipant(ctx context.Context) {
	if err := s.producerCapture.Close(ctx); err != nil && s.log != nil {
		s.log.Printf("platform producer participant remains unclosed: %v", err)
	}
}
