package edgeactivation

import (
	"errors"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestReadinessUsesExactControlAndEpochIdentity(t *testing.T) {
	now := time.Now().UTC()
	state := model.EdgeActivationState{
		Schema: model.EdgeActivationSchemaV1, Phase: model.EdgeActivationPhaseActive,
		RouteAuthority: model.EdgeRouteAuthorityActiveEpoch, Generation: 3,
		CreatedAt: now, UpdatedAt: now,
	}
	control := model.EdgeNode{ID: "edge-one", EdgeGroupID: "group-one", Status: model.EdgeHealthHealthy}
	row := model.EdgeNodeInstance{
		EdgeID: control.ID, EdgeGroupID: control.EdgeGroupID, Slot: model.EdgeSlotA,
		InstanceUID: "one", ReleaseEpoch: "epoch-one", Node: control,
	}
	epoch := model.EdgeActiveEpoch{
		EdgeGroupID: row.EdgeGroupID, Slot: row.Slot, ReleaseEpoch: row.ReleaseEpoch,
		FenceSequence: 1, MinHealthyInstances: 1,
	}
	testkit.NoErr(t, VerifyReadiness([]model.EdgeNodeInstance{row}, []model.EdgeActiveEpoch{epoch}, []model.EdgeNode{control}, state))
	moved := control
	moved.EdgeGroupID = "group-two"
	wrongEpoch := epoch
	wrongEpoch.ReleaseEpoch = "epoch-two"
	for _, input := range []struct {
		name     string
		rows     []model.EdgeNodeInstance
		epochs   []model.EdgeActiveEpoch
		controls []model.EdgeNode
	}{
		{"other epoch", []model.EdgeNodeInstance{row}, []model.EdgeActiveEpoch{wrongEpoch}, []model.EdgeNode{control}},
		{"foreign control", []model.EdgeNodeInstance{row}, []model.EdgeActiveEpoch{epoch}, []model.EdgeNode{moved}},
		{"duplicate record", []model.EdgeNodeInstance{row, row}, []model.EdgeActiveEpoch{epoch}, []model.EdgeNode{control}},
	} {
		t.Run(input.name, func(t *testing.T) {
			if err := VerifyReadiness(input.rows, input.epochs, input.controls, state); !errors.Is(err, ErrNotReady) {
				t.Fatalf("invalid membership did not fail closed: %v", err)
			}
		})
	}
}
