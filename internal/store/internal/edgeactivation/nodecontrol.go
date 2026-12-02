package edgeactivation

import (
	"strings"

	"fugue/internal/model"
)

// ApplyNodeControlPatch applies only the control fields, retaining observed health and identity.
func ApplyNodeControlPatch(node *model.EdgeNode, patch model.EdgeNode) {
	if node == nil {
		return
	}
	if mode := model.NormalizeEdgeWorkloadMode(patch.WorkloadMode); mode != "" {
		node.WorkloadMode = mode
	}
	if state := model.NormalizeEdgeCanaryState(patch.CanaryState); state != "" {
		node.CanaryState = state
	}
	if patch.CanaryWeight > 0 {
		node.CanaryWeight = patch.CanaryWeight
	}
	if status := model.NormalizeEdgePublicProbeStatus(patch.PublicProbeStatus); status != "" {
		node.PublicProbeStatus = status
	}
	if node.PublicProbeStatus == model.EdgePublicProbeStatusPassing && strings.TrimSpace(patch.PublicProbeLastError) == "" {
		node.PublicProbeLastError = ""
	}
	if strings.TrimSpace(patch.PublicProbeLastError) != "" {
		node.PublicProbeLastError = strings.TrimSpace(patch.PublicProbeLastError)
	}
	if patch.PublicProbeLastAt != nil {
		node.PublicProbeLastAt = patch.PublicProbeLastAt
	}
	node.Draining = patch.Draining
}
