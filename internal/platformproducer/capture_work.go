package platformproducer

import "fugue/internal/model"

// CaptureParticipant identifies one process boot and its enrolled scopes.
// Durable enrollment provides no process attestation or fleet-wide proof.
type CaptureParticipant struct {
	ID     string
	Scopes []string
}

// CaptureWork is a durable admission ticket. An abandoned ticket stays
// occupied through restart and cannot be completed by a lease timeout.
type CaptureWork struct {
	ID            string
	ParticipantID string
	Scope         string
	Policy        model.PlatformPublicationPrecondition
}

func Principal() model.Principal {
	return model.Principal{ActorType: model.ActorTypeBootstrap, ActorID: Actor, Scopes: map[string]struct{}{"platform.admin": {}}}
}
