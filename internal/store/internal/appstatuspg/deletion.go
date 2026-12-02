package appstatuspg

import (
	"strings"

	"fugue/internal/model"
)

func isDeletedPhase(phase string) bool {
	return strings.EqualFold(strings.TrimSpace(phase), "deleted")
}

func HasDeletedAppTombstoneName(name string) bool {
	name = model.SlugifyOptional(name)
	if name == "" {
		return false
	}
	return strings.HasSuffix(name, "-deleted") || strings.Contains(name, "-deleted-")
}

func IsDeletedApp(app model.App) bool {
	if isDeletedPhase(app.Status.Phase) {
		return true
	}
	if !HasDeletedAppTombstoneName(app.Name) {
		return false
	}
	if app.Spec.Replicas > 0 {
		return false
	}
	if app.Status.CurrentReplicas > 0 {
		return false
	}
	if strings.TrimSpace(app.Status.CurrentRuntimeID) != "" {
		return false
	}
	return true
}
