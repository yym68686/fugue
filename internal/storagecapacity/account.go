package storagecapacity

import (
	"math"
	"slices"
	"time"

	"fugue/internal/model"
)

const (
	AccountContract           = "account"
	AccountClass              = model.AppStorageClassAccount
	AccountTask               = "storage_account_v3"
	AccountDirectory          = "account_directory"
	AccountRequestBytes int64 = 1 << 20
)

type AccountCapacity struct {
	UsageScope             string     `json:"usage_scope,omitempty"`
	IndependentCommitments *int64     `json:"independent_commitments_bytes,string,omitempty"`
	State                  string     `json:"state"`
	Revision               int64      `json:"revision"`
	Runtime                string     `json:"runtime_id,omitempty"`
	Capacity               int64      `json:"capacity_bytes,string"`
	Used                   *int64     `json:"used_bytes,string,omitempty"`
	Remaining              *int64     `json:"remaining_bytes,string,omitempty"`
	FileLimit              int64      `json:"file_limit,string,omitempty"`
	FilesUsed              *int64     `json:"files_used,string,omitempty"`
	Pending                *int64     `json:"pending_capacity_bytes,string,omitempty"`
	Observed               *time.Time `json:"observed_at,omitempty"`
	CanJoin                bool       `json:"can_join"`
	Default                bool       `json:"default_for_new"`
	Change                 string     `json:"change_id,omitempty"`
	Blocker                *Blocker   `json:"blocker,omitempty"`
}

type AccountRequest struct {
	Tenant        string    `json:"tenant_id"`
	Runtime       string    `json:"runtime_id"`
	Node          string    `json:"node_name,omitempty"`
	Capacity      int64     `json:"capacity_gibibytes"`
	Preview       *bool     `json:"preview"`
	AllowIncrease bool      `json:"allow_total_increase"`
	TargetTotal   int64     `json:"target_total_gibibytes,omitempty"`
	Expires       time.Time `json:"expires_at"`
	Digest        string    `json:"plan_digest,omitempty"`
}
type AccountChange struct {
	NodeUID       string     `json:"-"` // From the attested device, never accepted from the client.
	ID            string     `json:"id,omitempty"`
	Tenant        string     `json:"tenant_id"`
	Runtime       string     `json:"runtime_id"`
	Node          string     `json:"node_name,omitempty"`
	State         string     `json:"state"`
	Revision      int64      `json:"revision"`
	Capacity      int64      `json:"capacity_gibibytes"`
	Previous      int64      `json:"previous_gibibytes"`
	Other         int64      `json:"other_bytes,string"`
	Total         int64      `json:"total_gibibytes"`
	MinimumTotal  int64      `json:"minimum_total_gibibytes"`
	TargetTotal   int64      `json:"target_total_gibibytes"`
	Currency      string     `json:"currency"`
	Hourly        int64      `json:"hourly_delta_microcents,string"`
	Monthly       int64      `json:"monthly_delta_microcents,string"`
	AllowIncrease bool       `json:"allow_total_increase"`
	FileLimit     int64      `json:"file_limit,string,omitempty"`
	Activates     bool       `json:"activates_envelope"`
	Executable    bool       `json:"executable"`
	Digest        string     `json:"plan_digest"`
	Expires       time.Time  `json:"expires_at"`
	Completed     *time.Time `json:"completed_at,omitempty"`
	Blocker       *Blocker   `json:"blocker,omitempty"`
}
type AccountObservation struct {
	ID       string `json:"quota_id"`
	Project  int64  `json:"project_id"`
	Revision int64  `json:"revision"`
	Limit    int64  `json:"limit_bytes"`
	Used     int64  `json:"used_bytes"`
	Inodes   int64  `json:"inode_limit"`
	Files    int64  `json:"inodes_used"`
}
type AccountMember struct {
	Quota      string `json:"quota_id"`
	Project    int64  `json:"project_id"`
	Volume     string `json:"volume_id"`
	Generation int64  `json:"generation"`
	PVC        string `json:"pvc_uid"`
	Backend    string `json:"backend_id"`
}
type AccountLedger struct {
	Node     string           `json:"node_name"`
	Held     int64            `json:"held_bytes,string"`
	Sequence int64            `json:"observed_sequence"`
	Blocker  *Blocker         `json:"blocker,omitempty"`
	Capacity AccountCapacity  `json:"capacity"`
	ID       string           `json:"quota_id"`
	Project  int64            `json:"project_id"`
	Domain   string           `json:"domain_id"`
	Epoch    string           `json:"node_epoch"`
	Members  []AccountBinding `json:"members"`
}
type AccountBinding struct {
	App        string `json:"app_id"`
	Volume     string `json:"volume_id"`
	Generation int64  `json:"generation"`
	State      string `json:"state"`
	Claim      string `json:"claim_name"`
	PVC        string `json:"pvc_uid,omitempty"`
	PV         string `json:"pv_uid,omitempty"`
	Backend    string `json:"backend_id,omitempty"`
}

func AccountScoped() *Blocker {
	return Reject("storage_capacity_account_scoped", "this application shares its workspace storage", "view or change the workspace capacity instead")
}

func AccountUnavailable(reason string) *Blocker {
	return Reject("storage_account_unavailable", reason, "check workspace storage, placement and platform availability")
}
func (d Device) AccountOnly() bool { return slices.Contains(d.Capabilities, AccountTask) }
func (p RuntimePolicy) AccountsEnabled(tenant string) bool {
	return p.Contract == AccountContract && !p.Freeze && p.Select(tenant, true)
}
func (b Binding) RequestedBytes() int64 {
	if b.Class() == AccountClass {
		return AccountRequestBytes
	}
	return b.Limit
}

// The administrator certifies the net sellable capacity. Also insist on
// a physical margin, independently for blocks and file counts.
func (p NodePool) CheckAccountLimits() error {
	l, o := p.Limits, p.Snapshot
	if !p.Device.AccountOnly() {
		if l.Sellable != 0 || l.SellableInodes != 0 {
			return Invalid("account budgets require a dedicated account device")
		}
		return nil
	}
	if o == nil || l.Inodes < 2 || l.Sellable < BlockUnit || l.Sellable%BlockUnit != 0 || l.Sellable > o.FSTotal-o.FSTotal/10 ||
		l.SellableInodes < l.Inodes || l.SellableInodes > o.TotalInodes-o.TotalInodes/10 || l.SellableInodes/l.Inodes > 10000 {
		return Invalid("configure positive account budgets within the verified filesystem and inode margins")
	}
	return nil
}

// Every account consumes its full ceiling once. Never subtract already used
// blocks a second time from the available blocks sampled by the kernel.
type AccountExposure struct {
	Bytes, Inodes, Used, Files int64
}

func (p NodePool) AdmitAccount(policy RuntimePolicy, extra, files int64, now time.Time) error {
	if !p.Attached {
		return Detached()
	}
	e := p.Exposure
	if !p.Device.AccountOnly() || !p.Device.Supports(policy) || p.State != "ready" || policy.Contract != AccountContract {
		return AccountUnavailable("no verified account device is ready at this location")
	}
	if err := p.Fresh(now); err != nil {
		return err
	}
	if p.Pressure == "blocked" || p.Pressure == "unknown" {
		return Reject("storage_pool_insufficient", "workspace storage admission is paused at the watermark", "restore free blocks and inodes and verify inventory")
	}
	if files > 0 && p.Count >= p.Limits.MaxVolumes {
		return AccountUnavailable("no more volume slots at this location")
	}
	if err := p.CheckAccountLimits(); err != nil {
		return err
	}
	if extra < 0 || files < 0 || e.Bytes < e.Used || e.Used < 0 || e.Inodes < e.Files || e.Files < 0 || e.Inodes > MaxCapacity || e.Bytes > MaxCapacity {
		return Invalid("invalid account storage exposure")
	}
	l, o := p.Limits, p.Snapshot
	if extra > l.Sellable-e.Bytes || o.Free-o.FSTotal/10-(e.Bytes-e.Used) < extra {
		return Reject("storage_account_space_unavailable", "the node cannot guarantee the additional capacity", "select a compatible location or wait for more physical capacity")
	}
	if files > l.SellableInodes-e.Inodes || o.FreeInodes-o.TotalInodes/10-(e.Inodes-e.Files) < files {
		return Reject("storage_account_files_unavailable", "the node cannot guarantee the file count", "select a compatible location or wait for more inodes")
	}
	return nil
}

// Each project has one counter, even if it has no members yet.
func validateAccountInventory(all InventoryPart, p NodePool) error {
	if len(all.Snapshot.Volumes) != 0 || len(all.Revisions) != 0 || len(all.Cleared) != 0 || len(all.Accounts) > 10000 || len(all.Members) > 10000 {
		return Invalid("account device reported incompatible records")
	}
	quotas := make(map[string]int64, len(all.Accounts))
	projects := make(map[int64]bool, len(all.Accounts))
	for _, a := range all.Accounts {
		if !identityPattern.MatchString(a.ID) || a.Project < 1 || a.Project > math.MaxUint32 || projects[a.Project] || quotas[a.ID] != 0 ||
			a.Revision < 1 || a.Limit < BlockUnit || a.Limit > MaxCapacity || a.Limit%BlockUnit != 0 || a.Used < 0 || a.Used > a.Limit ||
			a.Inodes < 2 || a.Inodes != p.Limits.Inodes || a.Files < 0 || a.Files > a.Inodes {
			return Invalid("invalid or duplicate account quota")
		}
		quotas[a.ID] = a.Project
		projects[a.Project] = true
	}
	pvcs := make(map[string]bool, len(all.Members))
	backends := make(map[string]bool, len(all.Members))
	vols := make(map[string]bool, len(all.Members))
	for _, m := range all.Members {
		if m.Project == 0 || quotas[m.Quota] != m.Project || m.Generation < 1 || !identityPattern.MatchString(m.PVC) || !identityPattern.MatchString(m.Volume) || !identityPattern.MatchString(m.Backend) || pvcs[m.PVC] || backends[m.Backend] || vols[m.Volume] {
			return Invalid("unrecognized account directory or duplicate member identity")
		}
		pvcs[m.PVC] = true
		backends[m.Backend] = true
		vols[m.Volume] = true
	}
	return nil
}
