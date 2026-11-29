package edgegroupfront

import "time"

const (
	DurableActivationQuery       = "activation=durable"
	DurableActivationMatched     = "matched"
	DurableActivationUnavailable = "unavailable"
	DurableActivationDiffers     = "differs"
)

// DurableActivationObservation binds a fresh disk read to the selection
// returned with it. It omits record details unless the two observations match.
type DurableActivationObservation struct {
	Status    string    `json:"status"`
	Group     string    `json:"group,omitempty"`
	Digest    string    `json:"digest,omitempty"`
	UpdatedAt time.Time `json:"updated_at,omitzero"`
}

func observeDurableActivation(path string, selected *ActivationState) DurableActivationObservation {
	disk, raw, err := readActivationStateFile(path)
	if err != nil || selected == nil {
		return DurableActivationObservation{Status: DurableActivationUnavailable}
	}
	want := *selected
	want.UpdatedAt = want.UpdatedAt.UTC()
	disk.UpdatedAt = disk.UpdatedAt.UTC()
	if disk != want {
		return DurableActivationObservation{Status: DurableActivationDiffers}
	}
	return DurableActivationObservation{Status: DurableActivationMatched, Group: disk.GroupID,
		Digest: activationFileDigest(raw), UpdatedAt: disk.UpdatedAt}
}

// ActivationHealth is the activation identity reported by the live Front
// health and readiness endpoints.
type ActivationHealth struct {
	Generation         uint64 `json:"activation_generation"`
	ActiveSlot         string `json:"active_slot"`
	BundleGeneration   string `json:"bundle_generation"`
	WorkerSourceCommit string `json:"worker_source_commit"`
	WorkerImageDigest  string `json:"worker_image_digest"`
	RouteAuthority     string `json:"route_authority"`
	Status             string `json:"status"`
}

func (h ActivationHealth) Matches(generation uint64, slot, bundle, source, image string) bool {
	return generation > 0 && h.Status == "ok" && h.RouteAuthority == ActivationAuthority &&
		h.Generation == generation && h.ActiveSlot == slot && h.BundleGeneration == bundle &&
		h.WorkerSourceCommit == source && h.WorkerImageDigest == image
}
