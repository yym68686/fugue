package edgegroupfront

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
