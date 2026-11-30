package machines

import (
	"encoding/json"
	"maps"
	"time"

	"fugue/internal/edgetopology"
	"fugue/internal/model"
	"fugue/internal/model/edgecohort"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/store/contract"
)

func ApplyEdgeEnrollment(machine *model.Machine, groupID string) error {
	if groupID == "" {
		return nil
	}
	if previous := machine.Labels[runtimepkg.EdgeGroupIDLabelKey]; previous != "" && previous != groupID {
		return contract.ErrInvalidInput
	}
	machine.Labels = maps.Clone(machine.Labels)
	if machine.Labels == nil {
		machine.Labels = map[string]string{}
	}
	machine.Labels[runtimepkg.EdgeGroupIDLabelKey] = groupID
	machine.Labels[runtimepkg.EdgeWorkloadLabelKey] = runtimepkg.EdgeWorkloadDynamicValue
	if machine.Labels[model.MachineEdgeEnrollmentLabel] == "" || machine.Labels[edgecohort.PhaseLabel] != edgecohort.Admitted {
		machine.Labels[edgecohort.PhaseLabel] = edgecohort.Preparing
	}
	return nil
}

// Runtime discovery updates observations, not an administrator's enrollment
// binding. Rejoining or changing pool scope must retain this explicit intent.
func PreserveEdgeEnrollment(machine *model.Machine, previous model.Machine) {
	groupID := previous.Labels[runtimepkg.EdgeGroupIDLabelKey]
	if !edgetopology.ValidAuthorityID(groupID) || previous.Labels[runtimepkg.EdgeWorkloadLabelKey] != runtimepkg.EdgeWorkloadDynamicValue {
		return
	}
	if machine.Labels == nil {
		machine.Labels = map[string]string{}
	}
	machine.Labels[runtimepkg.EdgeGroupIDLabelKey] = groupID
	machine.Labels[runtimepkg.EdgeWorkloadLabelKey] = runtimepkg.EdgeWorkloadDynamicValue
	if intent := previous.Labels[model.MachineEdgeEnrollmentLabel]; intent != "" {
		machine.Labels[model.MachineEdgeEnrollmentLabel] = intent
		machine.Labels[edgecohort.PhaseLabel] = previous.Labels[edgecohort.PhaseLabel]
	}
}

func ApplyEdgeAdmission(machine *model.Machine, id string) error {
	var intent model.EdgeNodeEnrollment
	now := time.Now().UTC()
	if !machine.Policy.AllowEdge || json.Unmarshal([]byte(machine.Labels[model.MachineEdgeEnrollmentLabel]), &intent) != nil || intent.ID != id || intent.Validate(machine.ClusterNodeName, intent.EdgeGroupID, now) != nil {
		return contract.ErrConflict
	}
	machine.Labels = maps.Clone(machine.Labels)
	machine.Labels[edgecohort.PhaseLabel] = edgecohort.Admitted
	machine.UpdatedAt = now
	return nil
}
