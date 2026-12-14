package model

import "time"

// AppReleaseExplanation contains only presentation facts. It is never
// written back to app status or consumed by a reconciler.
type AppReleaseExplanation struct {
	FirstUnmet           string     `json:"first_unmet"`
	Category             string     `json:"category"`
	Next                 string     `json:"next"`
	OperationID          string     `json:"operation_id,omitempty"`
	OperationType        string     `json:"operation_type,omitempty"`
	OperationStatus      string     `json:"operation_status,omitempty"`
	OperationStartedAt   *time.Time `json:"operation_started_at,omitempty"`
	OperationCompletedAt *time.Time `json:"operation_completed_at,omitempty"`
	OperationUpdatedAt   *time.Time `json:"operation_updated_at,omitempty"`
	RuntimePhase         string     `json:"runtime_phase,omitempty"`
	RuntimeSource        string     `json:"runtime_source,omitempty"`
	RuntimeObservedAt    *time.Time `json:"runtime_observed_at,omitempty"`
	RuntimeReleaseID     string     `json:"runtime_release_id,omitempty"`
	TrafficMode          string     `json:"traffic_mode,omitempty"`
	PolicyUpdatedAt      *time.Time `json:"policy_updated_at,omitempty"`
	StableReleaseID      string     `json:"stable_release_id,omitempty"`
	RevisionOperationID  string     `json:"revision_operation_id,omitempty"`
	EdgeVerifiedAt       *time.Time `json:"edge_verified_at,omitempty"`
	RequestEvidence      string     `json:"request_evidence"`
}
