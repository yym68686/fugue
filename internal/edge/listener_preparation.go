package edge

import (
	"errors"

	"fugue/internal/model"
)

var errWorkerListenerParked = errors.New("independent Worker listener has not been prepared")

func workerListenerPrepared(s routeSourceSelection) bool {
	return !s.candidate && (!s.reporterInactive || s.preparation != nil)
}

// Every Caddy load, including startup cache restore and a retry after a
// failed refresh, must recheck the local activation. A parked or demoted
// process does not reload the listener, but is not asked to close sockets.
func (s *Service) checkWorkerListenerPreparation(bundle model.EdgeRouteBundle) error {
	selection, err := s.selectRouteBundleSource()
	if err != nil {
		return err
	}
	if !workerListenerPrepared(selection) {
		return errWorkerListenerParked
	}
	generation, sequence, recovery, err := parseActivatedPublicationVersion(bundle.Version)
	if err != nil || bundle.Generation != generation {
		return errors.New("Worker listener requires an activation-bound route publication")
	}
	publication := routePublicationMetadata{Generation: generation, PublicationSequence: sequence, RecoveryEpoch: recovery}
	if err := validateRouteBundleActivationBinding(selection, publication); err != nil {
		return err
	}
	return s.validateRouteBundleSourceSelection(selection)
}
