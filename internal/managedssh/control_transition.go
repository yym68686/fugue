package managedssh

import (
	"reflect"
	"time"
)

// AllowsControlTransition checks the durable SSH state transition after the
// repository has locked and loaded the previous revision.
func AllowsControlTransition(expected uint64, previous ControlState, exists bool, next ControlState, now time.Time) bool {
	if !exists {
		if expected != 0 || next.Active != nil || len(next.Draining) != 0 {
			return false
		}
		return true
	}
	if previous.Revision != expected || previous.TenantID != next.TenantID || previous.AppID != next.AppID || previous.IdentityID != next.IdentityID || previous.Generation > next.Generation || previous.IntentGeneration > next.IntentGeneration || previous.RouteGeneration > next.RouteGeneration {
		return false
	}
	if previous.LegacyRouteDigest != "" && next.LegacyRouteDigest != previous.LegacyRouteDigest {
		return false
	}
	if !allowsRetirementTransition(previous, next) {
		return false
	}
	oldSlots := map[string]ServingSlot{}
	for _, slot := range previous.Slots() {
		oldSlots[slot.ID] = slot
	}
	for _, slot := range next.Slots() {
		old := oldSlots[slot.ID]
		if loaded := slot.LoadedArtifact; loaded != nil && !reflect.DeepEqual(*loaded, slot.Artifact) && !reflect.DeepEqual(*loaded, old.Artifact) && (old.LoadedArtifact == nil || !reflect.DeepEqual(*loaded, *old.LoadedArtifact)) {
			return false // A receipt cannot introduce an unknown historical artifact.
		}
		if old.PendingApply != nil && slot.PendingApply != nil && *old.PendingApply != *slot.PendingApply {
			return false // Retrying or superseding a publication cannot reset its clock.
		}
		if old, exists := oldSlots[slot.ID]; exists {
			if old.Namespace != slot.Namespace || old.Release != slot.Release || old.Artifact.Configuration.Target != slot.Artifact.Configuration.Target || !old.CreatedAt.Equal(slot.CreatedAt) || old.Artifact.Configuration.Generation > slot.Artifact.Configuration.Generation {
				return false
			}
		}
	}
	if previous.Active != nil && (next.Active == nil || next.Active.ID != previous.Active.ID) {
		found := false
		for _, slot := range next.Draining {
			if slot.ID == previous.Active.ID {
				found = true
			}
		}
		if !found {
			return false
		}
	}
	if next.Active != nil && (previous.Active == nil || previous.Active.ID != next.Active.ID) {
		approved := previous.Candidate != nil && reflect.DeepEqual(*previous.Candidate, *next.Active) && !next.RollbackHold
		if next.RollbackHold {
			for _, slot := range previous.Draining {
				slot.DrainingSince = nil
				if reflect.DeepEqual(slot, *next.Active) {
					approved = true
				}
			}
		}
		if !approved || !next.Active.Verified(now) || next.RouteGeneration != previous.RouteGeneration+1 {
			return false
		}
	} else if next.RouteGeneration != previous.RouteGeneration {
		return false
	}
	return true
}

func allowsRetirementTransition(previous, next ControlState) bool {
	if previous.Candidate != nil && (next.Candidate == nil || next.Candidate.ID != previous.Candidate.ID) {
		current := next.Slot(previous.Candidate.ID)
		if current == nil {
			return false
		}
		if next.Active == nil || next.Active.ID != previous.Candidate.ID {
			if current.DrainingSince == nil {
				return false
			}
		}
	}
	retired := map[string]ServingSlot{}
	for _, slot := range next.Retired {
		retired[slot.ID] = slot
	}
	for _, slot := range previous.Draining {
		if current := next.Slot(slot.ID); current != nil {
			if slot.RetiringAt != nil && (current.RetiringAt == nil || !current.RetiringAt.Equal(*slot.RetiringAt) || !current.Artifact.Configuration.Draining) {
				return false
			}
			continue
		}
		current, exists := retired[slot.ID]
		if !exists || slot.RetiringAt == nil || current.RetiredAt == nil {
			return false
		}
		current.RetiredAt = nil
		if !reflect.DeepEqual(current, slot) {
			return false
		}
	}
	for _, slot := range previous.Retired {
		if current, exists := retired[slot.ID]; exists {
			if !reflect.DeepEqual(slot, current) {
				return false
			}
		} else if next.Candidate == nil || next.Candidate.ID != slot.ID || next.Candidate.Artifact.Configuration.Generation <= slot.Artifact.Configuration.Generation {
			return false
		}
	}
	for _, slot := range next.Retired {
		found := false
		for _, old := range previous.Retired {
			if old.ID == slot.ID {
				found = true
			}
		}
		for _, old := range previous.Draining {
			if old.ID == slot.ID {
				found = true
			}
		}
		if !found {
			return false
		}
	}
	return true
}
