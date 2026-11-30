package store

import (
	"strings"

	"fugue/internal/model"
)

func validateAppNetworkMode(spec model.AppSpec) error {
	if err := model.ValidateAppStartupTCPDependencies(spec.StartupTCPDependencies); err != nil {
		return ErrInvalidInput
	}
	raw := strings.TrimSpace(spec.NetworkMode)
	if raw != "" && model.NormalizeAppNetworkMode(raw) == "" {
		return ErrInvalidInput
	}
	if model.AppUsesBackgroundNetwork(spec) && firstPositiveSpecPort(spec.Ports) > 0 {
		return ErrInvalidInput
	}
	return nil
}
