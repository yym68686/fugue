package storagecapacity

import (
	"errors"
	"time"
)

type Effective struct {
	PendingWriteLimit *int64     `json:"pending_write_limit_bytes,omitempty"`
	WriteHeadroom     *int64     `json:"write_headroom_bytes,omitempty"`
	SharedPressure    string     `json:"shared_pressure,omitempty"`
	State             string     `json:"state"`
	Basis             string     `json:"accounting_basis"`
	Limit             *int64     `json:"effective_limit_bytes,omitempty"`
	Reserved          *int64     `json:"effective_reservation_bytes,omitempty"`
	Used              *int64     `json:"used_bytes,omitempty"`
	Filesystem        *int64     `json:"filesystem_capacity_bytes,omitempty"`
	Shared            *int64     `json:"shared_available_bytes,omitempty"`
	Unit              *int64     `json:"allocation_unit_bytes,omitempty"`
	Allocated         *int64     `json:"allocated_bytes,omitempty"`
	InodesUsed        *int64     `json:"inodes_used,omitempty"`
	InodeLimit        *int64     `json:"inode_limit,omitempty"`
	ObservedAt        *time.Time `json:"observed_at,omitempty"`
	Source            string     `json:"source,omitempty"`
}
type Capabilities struct {
	Choices            []string `json:"reservation"`
	InPlaceReservation bool     `json:"in_place_reservation"`
	InPlaceGrowth      bool     `json:"in_place_limit_growth"`
}
type Plan struct {
	Projection          *BudgetProjection `json:"budget_projection,omitempty"`
	Digest              string            `json:"digest"`
	Action              string            `json:"action"`
	Target              Spec              `json:"target"`
	Parent              int64             `json:"additional_parent_bytes"`
	Tenant              int64             `json:"additional_tenant_budget_bytes"`
	Logical             int64             `json:"logical_delta_bytes"`
	PeakTenant          int64             `json:"peak_tenant_bytes,omitempty"`
	FeeChange           bool              `json:"fee_change"`
	Retention           string            `json:"retention_policy,omitempty"`
	CopySpaceGuaranteed bool              `json:"copy_space_guaranteed"`
	Retained            int64             `json:"retained_bytes,omitempty"`
	Downtime            bool              `json:"requires_downtime"`
	Copy                bool              `json:"requires_copy"`
	Executable          bool              `json:"executable"`
	Blockers            []*Blocker        `json:"blockers,omitempty"`
}
type View struct {
	Policy       *AllocationPolicy `json:"policy,omitempty"`
	Budget       *Budget           `json:"budget,omitempty"`
	VolumeID     string            `json:"volume_id"`
	Revision     int64             `json:"binding_revision"`
	SpecHash     string            `json:"spec_sha256"`
	Class        string            `json:"storage_class_name,omitempty"`
	Mode         string            `json:"mode,omitempty"`
	Desired      Spec              `json:"desired"`
	Pending      *Spec             `json:"pending,omitempty"`
	Effective    Effective         `json:"effective"`
	Capabilities Capabilities      `json:"capabilities"`
	Plan         *Plan             `json:"plan,omitempty"`
}

type Intent struct {
	App        string
	Runtime    string
	Hash       string
	Class      string
	Claim      string
	Mode       string
	Desired    Spec
	Stopped    bool
	BudgetFree int64
}

func (i Intent) matches(policy Policy, b Binding) bool {
	amount, err := Parse(i.Desired)
	return err == nil && amount == b.Amount() && i.Claim == b.Claim &&
		i.Runtime == policy.Runtime && i.Class == b.Class()
}

func (o Observation) effective(b Binding, v Volume) Effective {
	result := Effective{State: "verified", Basis: v.Kind, Limit: &b.Limit, Reserved: &b.Reserved, Used: v.Used, ObservedAt: &o.At, Source: "node_updater"}
	if v.Kind == Project {
		unit := int64(1024)
		result.Unit = &unit
		result.Shared = &o.Free
		result.InodeLimit = &v.InodeLimit
		result.InodesUsed = v.InodesUsed
	} else {
		result.Unit = &o.Extent
		result.Filesystem = v.Filesystem
		result.Allocated = &v.Allocated
	}
	return result
}

func (i Intent) View(pool Pool, now time.Time) View {
	out := View{VolumeID: "legacy-" + i.App, Class: i.Class, Mode: i.Mode, SpecHash: i.Hash, Desired: i.Desired,
		Effective: Effective{State: "legacy_unverified", Basis: "unknown"}, Capabilities: Capabilities{Choices: []string{}}}
	if i.Desired.Reservation == "" {
		return out
	}
	out.Effective.State = "unverified"
	for _, b := range pool.Bindings {
		if b.AppID == i.App && b.State == "preparing" {
			spec := b.Amount().Spec()
			out.Pending = &spec
		}
	}
	b, ok := pool.Active(i.App)
	if !ok {
		return out
	}
	out.VolumeID = b.ID
	out.Revision = b.Generation
	if pool.Node != nil {
		mode := "elastic"
		if b.Reserved > 0 {
			mode = "reserved"
		}
		out.Policy = &AllocationPolicy{Source: b.Placement.Source, Mode: mode}
		out.Budget = pool.Node.Budget
		if b.Reserved == 0 && b.Placement.Revision > b.Placement.Ack {
			out.Effective.PendingWriteLimit = &b.Placement.Target
		}
	}
	if b.PV == "" {
		out.Effective.State = "pending"
		return out
	}
	if pool.Evidence == nil {
		return out
	}
	o := pool.Evidence
	out.Effective.ObservedAt = &o.At
	if !i.matches(pool.Policy, b) {
		return out
	}
	v, err := pool.VerifyBinding(b, now)
	if err != nil {
		return out
	}
	out.Effective = o.effective(b, v)
	if pool.Node != nil {
		out.Effective = pool.Node.effective(b, v)
	}
	if pool.Policy.Enabled && pool.Policy.AllowReplacement && i.Mode == "movable_rwo" {
		out.Capabilities.Choices = []string{"zero"}
		if pool.Node == nil || pool.Node.Policy.AllowFull {
			out.Capabilities.Choices = append(out.Capabilities.Choices, "full")
		}
	}
	return out
}

func Preview(i Intent, pool Pool, r Request, now time.Time) (View, error) {
	v := i.View(pool, now)
	if r.Size == "" && r.Reservation == "" {
		return v, nil
	}
	desired := i.Desired
	if r.Size != "" {
		desired.Size = string(r.Size)
	}
	if r.Reservation != "" {
		desired.Reservation = r.Reservation
	}
	plan := &Plan{Action: "blocked", Target: desired}
	v.Plan = plan
	a, err := Resolve(i.Desired, r)
	if err == nil {
		plan.Target = a.Spec()
		err = plan.resolve(i, pool, v, a, now)
	}
	if err != nil {
		var b *Blocker
		if !errors.As(err, &b) || b.Code == "invalid_storage_quantity" || b.Code == "storage_shrink_unsupported" {
			return View{}, err
		}
		plan.Blockers = []*Blocker{b}
		return v, nil
	}
	plan.Executable = true
	// Transient utilization must not invalidate a reviewed plan. Admission is
	// re-run under lock with live headroom, identity and authorized peak costs.
	if pool.Node != nil {
		b, _ := pool.Active(i.App)
		plan.Digest = Digest([]any{i.App, i.Hash, b.ID, b.Generation, b.PVC, b.PV, b.Backend, b.Project, b.Claim, b.Placement.Domain, b.Placement.Epoch, pool.Policy.Revision, pool.Node.Policy, plan.Target, plan.Parent, plan.Downtime, plan.Copy, plan.Retention})
	} else {
		plan.Digest = Digest([]any{i.App, i.Hash, v.VolumeID, v.Revision, pool.Policy, *plan})
	}
	return v, nil
}

func (p *Plan) resolve(i Intent, pool Pool, v View, a Amount, now time.Time) error {
	if i.Desired.Reservation == "" {
		return Unsupported("no managed binding for this existing claim; adopt only after verified migration")
	}
	if v.Pending != nil {
		return Reject("storage_operation_active", "a replacement is already in progress", "wait for the active operation or recover the retained target")
	}
	if v.Effective.State != "verified" {
		if pool.Evidence != nil {
			return Stale(pool.Evidence.At)
		}
		return Stale(time.Time{})
	}
	b, _ := pool.Active(i.App)
	if a == b.Amount() {
		p.Action = "no_change"
		return nil
	}
	// The initial executor always replaces a PVC. A stopped owner prevents any
	// rollback to stale data once a new writer could have accepted requests.
	p.Action = "replace_volume"
	p.Copy = true
	p.Downtime = true
	p.Retention = "until_verified_release"
	if pool.Node != nil {
		return pool.Node.resolve(p, i, b, a, v, now)
	}
	p.Retained = b.Reserved
	p.Tenant = a.Reserved
	if a.Reserved > (1<<63-1)-b.Reserved {
		return Invalid("capacity peak overflow")
	}
	p.PeakTenant = b.Reserved + a.Reserved
	if a.Reserved == 0 {
		p.Logical = a.Limit
	}
	if i.Mode != "movable_rwo" || !pool.Policy.AllowReplacement {
		return Unsupported("this pool cannot replace the current volume")
	}
	if !i.Stopped {
		return Reject("storage_stop_required", "stop the workload before changing its volume", "scale to zero and verify all writers have stopped, then preview again")
	}
	n, err := pool.Authorize(a, now)
	if err != nil {
		return err
	}
	p.Parent = n
	if p.Tenant > i.BudgetFree {
		return Shortage("storage_budget_exceeded", p.Tenant, i.BudgetFree)
	}
	if a.Reserved == 0 && v.Effective.Used != nil && *v.Effective.Used > pool.Evidence.Free {
		return Shortage("storage_pool_insufficient", *v.Effective.Used, pool.Evidence.Free)
	}
	return nil
}

func (v View) Confirm(r Request) error {
	if r.Revision == nil || r.Digest == "" || r.Reservation == "" && r.Size == "" {
		return Invalid("provide target, expected_binding_revision and plan_digest")
	}
	if *r.Revision != v.Revision {
		return RevisionChanged()
	}
	p := v.Plan
	if p == nil {
		return Invalid("capacity plan missing")
	}
	if len(p.Blockers) > 0 {
		return p.Blockers[0]
	}
	if !p.Executable || p.Digest != r.Digest {
		return Reject("storage_plan_changed", "storage plan changed", "request a new preview")
	}
	if p.Copy && !r.AllowReplacement || p.Downtime && !r.AllowDowntime {
		return Reject("storage_replacement_required", "replacement and downtime need explicit approval", "confirm the replacement and downtime flags after review")
	}
	return nil
}
func RevisionChanged() *Blocker {
	return Reject("storage_revision_mismatch", "specification or binding changed", "refresh the capacity preview")
}
