package model

const OperationTypeProjectTransfer = "project-transfer"

type ProjectTransferRequest struct {
	SourceTenantID string `json:"source_tenant_id"`
	TargetTenantID string `json:"target_tenant_id"`
	Confirm        bool   `json:"confirm,omitempty"`
	PlanDigest     string `json:"plan_digest,omitempty"`
}

type ProjectTransferBlocker struct {
	Code       string `json:"code"`
	ResourceID string `json:"resource_id"`
	NextStep   string `json:"next_step"`
}

// ProjectTransferPlan contains only immutable identifiers and a fingerprint.
// Runtime credentials and configuration are never copied into the response.
type ProjectTransferPlan struct {
	ProjectID      string                   `json:"project_id"`
	ProjectName    string                   `json:"project_name"`
	SourceTenantID string                   `json:"source_tenant_id"`
	TargetTenantID string                   `json:"target_tenant_id"`
	AppIDs         []string                 `json:"app_ids"`
	ServiceIDs     []string                 `json:"service_ids"`
	PlanDigest     string                   `json:"plan_digest"`
	Blockers       []ProjectTransferBlocker `json:"blockers"`
	OperationID    string                   `json:"operation_id,omitempty"`
}
