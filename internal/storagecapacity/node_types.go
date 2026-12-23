package storagecapacity

import "time"

type AllocationPolicy struct {
	Source string `json:"source"`
	Mode   string `json:"mode"`
}

type Budget struct {
	Limit      int64  `json:"limit_bytes"`
	Used       *int64 `json:"used_or_reserved_bytes,omitempty"`
	Authorized int64  `json:"authorized_bytes"`
	Available  int64  `json:"available_to_authorize_bytes"`
	Unknown    int64  `json:"unknown_volumes"`
}

type BudgetProjection struct {
	Before    int64 `json:"before_bytes"`
	Peak      int64 `json:"peak_bytes"`
	After     int64 `json:"after_release_bytes"`
	Shortfall int64 `json:"shortfall_bytes"`
	Retained  int64 `json:"retained_generations"`
}

type RuntimePolicy struct {
	Runtime             string `json:"runtime_id"`
	Revision            int64  `json:"revision"`
	Stage               string `json:"stage"`
	Percent             int64  `json:"rollout_percent"`
	Contract            string `json:"contract_eligibility"`
	DefaultMode         string `json:"default_mode"`
	AllowFull           bool   `json:"allow_full_reservation"`
	AllowReplacement    bool   `json:"allow_replacement"`
	AllowLegacyAdoption bool   `json:"allow_legacy_adoption,omitempty"`
	Freeze              bool   `json:"freeze_new_allocations"`
	Startup             int64  `json:"startup_bytes"`
	Window              int64  `json:"window_bytes"`
	Trigger             int64  `json:"trigger_bytes"`
	Logical             int64  `json:"logical_bytes"`

	Include      PilotTenants `json:"included_tenants,omitzero"`
	Exclude      []string     `json:"excluded_tenants,omitempty"`
	Capabilities []string     `json:"required_node_capabilities,omitempty"`
	RootNodeUID  string       `json:"root_node_uid,omitempty"`
}

type PolicyUpdate struct {
	Policy  RuntimePolicy `json:"policy"`
	Preview bool          `json:"preview"`
	Digest  string        `json:"review_digest,omitempty"`
}

type PolicyReview struct {
	Registered  int64          `json:"registered_pools"`
	Placement   string         `json:"placement_scope"`
	EvaluatedAt time.Time      `json:"evaluated_at"`
	Blockers    []Blocker      `json:"admission_blockers"`
	Current     RuntimePolicy  `json:"current"`
	Proposed    *RuntimePolicy `json:"proposed,omitempty"`
	Digest      string         `json:"review_digest,omitempty"`
	Eligible    int64          `json:"eligible_tenants"`
	Changed     int64          `json:"changed_tenants"`
	Ready       int64          `json:"ready_pools"`
}

type Device struct {
	Root         *RootDirectory `json:"root_directory,omitempty"`
	Runtime      string         `json:"runtime_id"`
	Cluster      string         `json:"cluster_id"`
	Node         string         `json:"node_name"`
	NodeUID      string         `json:"node_uid"`
	Epoch        string         `json:"node_epoch"`
	PVs          []string       `json:"pv_uuids"`
	VG           string         `json:"vg_uuid"`
	LV           string         `json:"lv_uuid"`
	FS           string         `json:"filesystem_uuid"`
	Device       string         `json:"device_number"`
	Driver       string         `json:"driver_version"`
	Capabilities []string       `json:"capabilities"`
}

type PoolLimits struct {
	Sellable       int64 `json:"sellable_bytes,omitempty"`
	SellableInodes int64 `json:"sellable_inodes,omitempty"`
	Logical        int64 `json:"logical_bytes"`
	MaxVolumes     int64 `json:"max_volumes"`
	Inodes         int64 `json:"inode_limit"`
	Device         int64 `json:"elastic_device_bytes"`
}

type PoolUpdate struct {
	Revision    int64      `json:"expected_revision"`
	State       string     `json:"state"`
	Fingerprint string     `json:"device_digest"`
	Limits      PoolLimits `json:"limits"`
	Evidence    string     `json:"evidence_reference"`
}

type NodePool struct {
	CopyPeak int64 `json:"-"`
	// Read with the pool in the same database snapshot. Never trust these
	// facts from an admin response or from an inventory payload.
	Attached bool            `json:"-"`
	Exposure AccountExposure `json:"-"`

	ID            string       `json:"pool_id"`
	Domain        string       `json:"domain_id"`
	Updater       string       `json:"updater_id"`
	Device        Device       `json:"device"`
	Fingerprint   string       `json:"device_digest"`
	State         string       `json:"state"`
	Revision      int64        `json:"revision"`
	Allocation    int64        `json:"allocation_revision"`
	Limits        PoolLimits   `json:"limits"`
	Snapshot      *Observation `json:"snapshot,omitempty"`
	Sequence      int64        `json:"sequence"`
	Pressure      string       `json:"shared_pressure"`
	Logical       int64        `json:"logical_used_bytes"`
	SharedGranted *int64       `json:"shared_granted_bytes,omitempty"`
	Count         int64        `json:"volume_count"`
	Holds         int64        `json:"physical_holds_bytes"`
	Reserved      int64        `json:"reserved_bytes"`
	Blockers      []Blocker    `json:"blockers,omitempty"`
}

type PoolPage struct {
	Items []NodePool `json:"items"`
	Next  string     `json:"next_cursor,omitempty"`
}

type NodeBinding struct {
	Binding   Binding `json:"binding"`
	Runtime   string  `json:"runtime_id"`
	Domain    string  `json:"domain_id,omitempty"`
	Pool      string  `json:"pool_id,omitempty"`
	Epoch     string  `json:"node_epoch,omitempty"`
	Class     string  `json:"storage_class_name"`
	Source    string  `json:"policy_source"`
	Revision  int64   `json:"grant_revision"`
	Confirmed *int64  `json:"confirmed_bytes,omitempty"`
	Target    *int64  `json:"target_bytes,omitempty"`
	Ack       int64   `json:"acknowledged_revision"`
	Used      *int64  `json:"used_bytes,omitempty"`
}

type TenantCapacity struct {
	Account  *AccountLedger `json:"account,omitempty"`
	Tenant   string         `json:"tenant_id"`
	Budget   Budget         `json:"budget"`
	Legacy   int64          `json:"legacy_bytes"`
	Recovery int64          `json:"recovery_bytes"`
	Bindings []NodeBinding  `json:"bindings"`
}

type InventoryPart struct {
	Accounts   []AccountObservation `json:"accounts,omitempty"`
	Members    []AccountMember      `json:"members,omitempty"`
	Schema     int64                `json:"schema_version"`
	Device     Device               `json:"device"`
	Domain     string               `json:"domain_id,omitempty"`
	Sequence   int64                `json:"sequence"`
	Allocation int64                `json:"allocation_revision"`
	Index      int64                `json:"part_index"`
	Parts      int64                `json:"part_count"`
	Count      int64                `json:"record_count"`
	Digest     string               `json:"digest"`
	Snapshot   Observation          `json:"snapshot"`
	Revisions  map[string]int64     `json:"grant_revisions"`
	Cleared    []int64              `json:"cleared_project_ids"`
}

type InventoryReceipt struct {
	Domain     string  `json:"domain_id"`
	Pool       string  `json:"pool_id"`
	Allocation int64   `json:"allocation_revision"`
	Published  int64   `json:"published_sequence"`
	Missing    []int64 `json:"missing_parts"`
	State      string  `json:"state"`
}
