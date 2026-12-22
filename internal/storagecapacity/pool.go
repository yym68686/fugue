package storagecapacity

import (
	"math"
	"strings"
	"time"

	"fugue/internal/localpvsafety"
)

// One pilot pool per tenant, updater and node. Enrollment spends E once.
// Immutable identity and limits keep prior grants intact when rollout closes.
type Policy struct {
	Root             *RootDirectory `json:"-"`
	Tenant           string         `json:"tenant_id"`
	Node             string         `json:"node_name"`
	NodeUID          string         `json:"node_uid"`
	Runtime          string         `json:"runtime_id"`
	Updater          string         `json:"updater_id"`
	FS               string         `json:"filesystem_uuid"`
	VG               string         `json:"vg_uuid"`
	Elastic          int64          `json:"elastic_bytes"`
	Logical          int64          `json:"logical_bytes"`
	MaxVolumes       int64          `json:"max_volumes"`
	Inodes           int64          `json:"inode_limit"`
	Revision         int64          `json:"revision"`
	Enabled          bool           `json:"enabled"`
	DefaultElastic   bool           `json:"default_elastic"`
	AllowReplacement bool           `json:"allow_replacement"`
}

func (p Policy) Validate() error {
	for _, s := range []string{p.Tenant, p.Node, p.NodeUID, p.Runtime, p.Updater, p.FS, p.VG} {
		if s == "" || len(s) > 128 || strings.ContainsAny(s, "\x00 /\r\n\t") {
			return Invalid("complete storage pool identity required")
		}
	}
	if p.Elastic < 1<<20 || p.Elastic%(1<<20) != 0 || p.Logical < p.Elastic || p.Logical > 1<<60 || p.Inodes < 1 || p.Inodes > math.MaxUint32 || p.MaxVolumes < 1 || p.MaxVolumes > 10000 || p.Revision < 0 {
		return Invalid("invalid pool budget, inode limit or volume count")
	}
	return nil
}
func (p Policy) SameEnrollment(other Policy) bool {
	p.Enabled, p.DefaultElastic, p.AllowReplacement, p.Revision = other.Enabled, other.DefaultElastic, other.AllowReplacement, other.Revision
	return p == other
}

type Volume struct {
	PVC        string `json:"pvc_uid"`
	Backend    string `json:"backend_id"`
	Kind       string `json:"kind"`
	Limit      int64  `json:"limit_bytes"`
	Allocated  int64  `json:"allocated_bytes"`
	Used       *int64 `json:"used_bytes,omitempty"`
	Project    int64  `json:"project_id,omitempty"`
	InodeLimit int64  `json:"inode_limit,omitempty"`
	Filesystem *int64 `json:"filesystem_capacity_bytes,omitempty"`
	InodesUsed *int64 `json:"inodes_used,omitempty"`
}
type Observation struct {
	Root        *RootUsage `json:"root_usage,omitempty"`
	NodeUID     string     `json:"node_uid"`
	FS          string     `json:"filesystem_uuid"`
	VG          string     `json:"vg_uuid"`
	At          time.Time  `json:"observed_at"`
	FSTotal     int64      `json:"filesystem_bytes"`
	Free        int64      `json:"available_bytes"`
	TotalInodes int64      `json:"total_inodes"`
	FreeInodes  int64      `json:"free_inodes"`
	VGTotal     int64      `json:"vg_bytes"`
	VGFree      int64      `json:"vg_free_bytes"`
	Extent      int64      `json:"extent_bytes"`
	Device      int64      `json:"elastic_device_bytes"`
	Complete    bool       `json:"inventory_complete"`
	Quota       bool       `json:"quota_enforced"`
	Thick       bool       `json:"thick_verified"`
	Volumes     []Volume   `json:"volumes"`
}

func (o Observation) Validate(p Policy, now time.Time) error {
	if o.NodeUID != p.NodeUID || o.FS != p.FS || o.VG != p.VG || o.At.After(now.Add(2*time.Second)) || now.Sub(o.At) > FreshFor {
		return Stale(o.At)
	}
	if o.Device != p.Elastic || o.FSTotal <= 0 || o.FSTotal > p.Elastic || o.Free < 0 || o.Free > o.FSTotal || o.TotalInodes <= 0 || o.FreeInodes < 0 || o.FreeInodes > o.TotalInodes || o.Volumes == nil || len(o.Volumes) > 10000 {
		return Invalid("invalid pool evidence")
	}
	if p.Root != nil {
		if err := o.validateRoot(p.Root); err != nil {
			return err
		}
	} else if o.Root != nil || o.VGTotal <= 0 || o.VGFree < 0 || o.VGFree > o.VGTotal || o.Extent <= 0 || o.Extent > 1<<30 {
		return Invalid("invalid pool evidence")
	}
	pvc := map[string]bool{}
	ids := map[string]bool{}
	projects := map[int64]bool{}
	for _, v := range o.Volumes {
		if v.Filesystem != nil && *v.Filesystem <= 0 || v.PVC == "" || v.Backend == "" || pvc[v.PVC] || ids[v.Backend] || v.Limit <= 0 || v.Allocated < 0 || v.Used != nil && *v.Used < 0 || v.InodesUsed != nil && *v.InodesUsed < 0 {
			return Invalid("invalid volume evidence or duplicate volume identity")
		}
		pvc[v.PVC] = true
		ids[v.Backend] = true
		switch v.Kind {
		case Project:
			if v.Project <= 0 || v.Project > math.MaxUint32 || projects[v.Project] || v.InodeLimit != p.Inodes || v.Used == nil || v.InodesUsed == nil || v.Allocated != 0 {
				return Invalid("project identity or quota evidence is missing or duplicated")
			}
			projects[v.Project] = true
		case Thick:
			if v.Project != 0 || v.Allocated != v.Limit || v.Allocated%o.Extent != 0 {
				return Invalid("incomplete LV allocation evidence")
			}
		default:
			return Invalid("unknown volume evidence")
		}
	}
	return nil
}
func (o Observation) Volume(uid string) (Volume, bool) {
	for _, v := range o.Volumes {
		if uid != "" && v.PVC == uid {
			return v, true
		}
	}
	return Volume{}, false
}
func (o Observation) Verify(p Policy, uid string, a Amount, now time.Time) (Volume, error) {
	if err := o.Validate(p, now); err != nil {
		return Volume{}, err
	}
	if !o.Complete {
		return Volume{}, Stale(o.At)
	}
	v, ok := o.Volume(uid)
	if !ok {
		return Volume{}, Stale(o.At)
	}
	return v, o.checkQuota(v, a)
}

func (o Observation) checkQuota(v Volume, a Amount) error {
	limit := a.Limit
	if a.Kind() == Thick {
		var err error
		limit, err = Aligned(limit, o.Extent)
		if err != nil {
			return err
		}
	}
	if v.Kind != a.Kind() || v.Limit != limit ||
		(v.Kind == Project && !o.Quota) || (v.Kind == Thick && !o.Thick) {
		return Stale(o.At)
	}
	return nil
}

type Binding struct {
	Placement      Placement  `json:"-"`
	AppID          string     `json:"app_id"`
	ID             string     `json:"volume_id"`
	Generation     int64      `json:"generation"`
	State          string     `json:"state"`
	PVC            string     `json:"pvc_uid,omitempty"`
	PV             string     `json:"pv_uid,omitempty"`
	Backend        string     `json:"backend_id,omitempty"`
	Project        int64      `json:"project_id,omitempty"`
	PolicyRevision int64      `json:"policy_revision"`
	RetainedAt     *time.Time `json:"retained_at,omitempty"`
	Operation      string     `json:"operation_id,omitempty"`
	Claim          string     `json:"claim_name,omitempty"`
	Limit          int64      `json:"limit_bytes"`
	Reserved       int64      `json:"reservation_bytes"`
}

func (b Binding) Amount() Amount { return Amount{b.Limit, b.Reserved} }

type Pool struct {
	Node        *NodeContext `json:"-"`
	Policy      Policy       `json:"policy"`
	Evidence    *Observation `json:"observation,omitempty"`
	LogicalUsed int64        `json:"logical_used_bytes"`
	Holds       int64        `json:"physical_holds_bytes"`
	Reserved    int64        `json:"reserved_bytes"`
	Bindings    []Binding    `json:"bindings"`
}

func (p Pool) Active(app string) (Binding, bool) {
	for _, b := range p.Bindings {
		if b.AppID == app && b.State == "active" {
			return b, true
		}
	}
	return Binding{}, false
}

// VerifyBinding also checks the immutable identity, not just the requested size.
func (p Pool) VerifyBinding(b Binding, now time.Time) (Volume, error) {
	if p.Evidence == nil || b.PVC == "" || b.PV == "" || b.Backend == "" {
		return Volume{}, Stale(time.Time{})
	}
	if p.Node != nil {
		return p.Node.verify(b, now)
	}
	v, err := p.Evidence.Verify(p.Policy, b.PVC, b.Amount(), now)
	if err != nil {
		return Volume{}, err
	}
	if !b.matches(v) {
		return Volume{}, RevisionChanged()
	}
	return v, nil
}

func (b Binding) matches(v Volume) bool {
	return b.PV != "" && b.PVC != "" && b.PVC == v.PVC && b.Backend != "" && b.Backend == v.Backend && b.Project == v.Project
}

// Usage validates a single inventory for an entire tenant listing. A stale
// measurement is absent, even if kubelet reported the parent filesystem.
func (p Pool) Usage(intents map[string]Intent, now time.Time) map[string]Effective {
	o := p.Evidence
	if o == nil || !o.Complete || o.Validate(p.Policy, now) != nil {
		return nil
	}
	volumes := o.byPVC()
	out := make(map[string]Effective)
	for _, b := range p.Bindings {
		i, ok := intents[b.AppID]
		if !ok || b.State != "active" || !i.matches(p.Policy, b) {
			continue
		}
		v, ok := volumes[b.PVC]
		if !ok || !b.matches(v) || o.checkQuota(v, b.Amount()) != nil {
			continue
		}
		out[b.AppID] = o.effective(b, v)
	}
	return out
}

func (o Observation) byPVC() map[string]Volume {
	volumes := make(map[string]Volume, len(o.Volumes))
	for _, v := range o.Volumes {
		volumes[v.PVC] = v
	}
	return volumes
}

func (p Pool) Authorize(a Amount, now time.Time) (int64, error) {
	if !p.Policy.Enabled {
		return 0, Unsupported("new capacity is not enabled for this tenant")
	}
	if p.Evidence == nil {
		return 0, Stale(time.Time{})
	}
	o := p.Evidence
	if err := o.Validate(p.Policy, now); err != nil {
		return 0, err
	}
	if !o.Complete {
		return 0, Stale(o.At)
	}
	volumes := o.byPVC()
	for _, b := range p.Bindings {
		if b.State == "active" && b.PV != "" {
			v, found := volumes[b.PVC]
			if !found || !b.matches(v) || o.checkQuota(v, b.Amount()) != nil {
				return 0, Stale(o.At)
			}
		}
	}
	if int64(len(p.Bindings)) >= p.Policy.MaxVolumes {
		return 0, Reject("storage_budget_exceeded", "pool volume count exhausted", "release a retained volume or review its retention policy")
	}
	if a.Reserved == 0 {
		if !o.Quota {
			return 0, Stale(o.At)
		}
		remaining := min(p.Policy.Logical-p.LogicalUsed, o.FSTotal)
		if a.Limit > remaining {
			return 0, Shortage("storage_budget_exceeded", a.Limit, remaining)
		}
	}
	return p.checkPhysicalCapacity(a, false)
}

// CheckProvision rechecks a previously admitted, unmaterialized request
// against a validated inventory. Its own hold is already in the ledger.
// Closing enrollment must not cancel existing allocations.
func (p Pool) CheckProvision(a Amount) error {
	_, err := p.checkPhysicalCapacity(a, true)
	return err
}

func (p Pool) checkPhysicalCapacity(a Amount, held bool) (int64, error) {
	o := p.Evidence
	if o == nil || !o.Complete {
		return 0, Stale(time.Time{})
	}
	if a.Reserved == 0 {
		if o.Free <= o.FSTotal/10 || o.FreeInodes <= o.TotalInodes/10 {
			return 0, Reject("storage_pool_insufficient", "elastic pool below free block or inode watermark", "free space or expand the pool before admitting workloads")
		}
		return 0, nil
	}
	if !o.Thick {
		return 0, Stale(o.At)
	}
	n, err := Aligned(a.Limit, o.Extent)
	if err != nil {
		return 0, err
	}
	other := p.Holds
	if held {
		if other < n {
			return 0, Stale(o.At)
		}
		other -= n
	}
	free := max(0, o.VGFree-localpvsafety.RequiredFreeBytes(o.VGTotal)-other)
	if n > free {
		return 0, Reject("storage_pool_insufficient", "insufficient backing for a guaranteed volume", "reduce the requested capacity or ask the operator for more space")
	}
	return n, nil
}
func Aligned(n, unit int64) (int64, error) {
	if unit <= 0 || n < 0 || n > math.MaxInt64-(unit-1) {
		return 0, Invalid("invalid alignment or size overflow")
	}
	return (n + unit - 1) / unit * unit, nil
}
