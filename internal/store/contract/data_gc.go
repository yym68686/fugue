package contract

import "time"

const DataRetirementGrace = 7 * 24 * time.Hour

type DataDeletionBlocker struct {
	Kind  string `json:"kind"`
	ID    string `json:"id"`
	State string `json:"state"`
}

// DataGCReference identifies a retained blob without exposing transfer plans.
type DataGCReference struct {
	BackendID   string
	SHA256      string
	ObjectKey   string
	WorkspaceID string
	Size        int64
}
