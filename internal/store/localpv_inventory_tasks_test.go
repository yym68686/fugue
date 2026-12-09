package store

import (
	"errors"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestGenericNodeTaskWriterCannotActForLocalPVInventoryScheduler(t *testing.T) {
	var state Store
	_, err := state.CreateNodeUpdateTask(model.Principal{
		ActorType: model.ActorTypeSystem,
		ActorID:   localPVInventorySchedulerActor,
	}, "updater", "node", "runtime", model.NodeUpdateTaskTypeReportLocalPV, nil)
	testkit.Requiref(t, errors.Is(err, ErrInvalidInput), "generic task writer accepted a scoped scheduler actor: %v", err)
}
