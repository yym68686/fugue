package storagecapacity

import "time"

// Placement is control-plane only. It never travels on the v1 binding wire.
// A contract can exist before placement and must retain its selected class.
type Placement struct {
	Quota                                       string
	Runtime, Domain, Pool, Epoch, Class, Source string
	Revision, Ack, Confirmed, Target            int64
	IntentOnly                                  bool
}

func (b Binding) Class() string {
	if b.Placement.Class != "" {
		return b.Placement.Class
	}
	return b.Amount().Class()
}
func (b Binding) Authorized() int64 {
	if b.Placement.IntentOnly {
		return 0
	}
	if b.Reserved != 0 {
		return b.Reserved
	}
	return max(b.Placement.Confirmed, b.Placement.Target)
}
func (b Binding) PendingDecrease() bool {
	return b.Placement.Target < b.Placement.Confirmed
}
func (b Binding) Detail() NodeBinding {
	p := b.Placement
	result := NodeBinding{Binding: b, Runtime: p.Runtime, Domain: p.Domain, Pool: p.Pool, Epoch: p.Epoch, Class: p.Class, Source: p.Source, Revision: p.Revision, Ack: p.Ack}
	if b.Reserved == 0 && b.Class() != AccountClass {
		result.Target = &p.Target
		result.Confirmed = &p.Confirmed
	}
	return result
}

type NodeContext struct {
	Members                 map[string]AccountMember
	Pool                    NodePool
	Policy                  RuntimePolicy
	Budget                  *Budget
	TenantLogical, Retained int64
}

func (n NodeContext) verify(b Binding, now time.Time) (Volume, error) {
	p := n.Pool
	if err := p.Fresh(now); err != nil {
		return Volume{}, err
	}
	if b.Class() == AccountClass {
		v, ok := n.Members[b.PVC]
		if !ok || !p.Device.AccountOnly() || b.Placement.Domain != p.Domain || b.Placement.Pool != p.ID || b.Placement.Epoch != p.Device.Epoch || b.Placement.Runtime != p.Device.Runtime ||
			v.Volume != b.ID || v.Generation != b.Generation || v.Quota != b.Placement.Quota || v.Project != b.Project || v.Backend != b.Backend || v.PVC != b.PVC {
			return Volume{}, Stale(p.Snapshot.At)
		}
		return Volume{Kind: AccountDirectory, PVC: v.PVC, Backend: v.Backend, Project: v.Project}, nil
	}
	v, ok := p.Snapshot.Volume(b.PVC)
	if !ok {
		return Volume{}, Stale(p.Snapshot.At)
	}
	m := b.Placement
	if m.Domain != p.Domain || m.Runtime != p.Device.Runtime || m.Epoch != p.Device.Epoch || m.Class != b.Amount().NodeClass() ||
		b.Reserved == 0 && m.Pool != p.ID || !b.matches(v) {
		return Volume{}, RevisionChanged()
	}
	if b.Reserved > 0 {
		return v, p.Snapshot.checkQuota(v, b.Amount())
	}
	if b.PendingDecrease() || m.Confirmed <= 0 || v.Kind != Project || v.Used == nil || v.Limit != m.Confirmed && v.Limit != m.Target || *v.Used > v.Limit {
		return Volume{}, Stale(p.Snapshot.At)
	}
	return v, nil
}

func (n NodeContext) effective(b Binding, v Volume) Effective {
	e := n.Pool.Snapshot.effective(b, v)
	if v.Kind == Project {
		unit := BlockUnit
		confirmed := min(v.Limit, b.Placement.Confirmed)
		e.Limit = &confirmed
		if b.Placement.Revision > b.Placement.Ack {
			e.PendingWriteLimit = &b.Placement.Target
		}
		e.Shared = nil
		e.Unit = &unit
		e.SharedPressure = n.Pool.Pressure
		if v.Used != nil {
			headroom := max(0, confirmed-*v.Used)
			e.WriteHeadroom = &headroom
		}
	}
	return e
}

func (n NodeContext) resolve(p *Plan, i Intent, b Binding, a Amount, v View, now time.Time) error {
	if i.Mode != "movable_rwo" || !n.Policy.AllowReplacement || n.Policy.Freeze {
		return Unsupported("replacement is unavailable for this contract")
	}
	if b.Placement.Revision != b.Placement.Ack {
		return Reject("storage_operation_active", "write authorization is changing", "wait for verified grant readback")
	}
	// An unmounted thick source may have no live usage measurement. Cover its
	// entire logical size when checking shared space for an offline copy.
	used := b.Limit
	if v.Effective.Used != nil {
		used = *v.Effective.Used
	}
	if a.Limit > n.Policy.Logical-n.TenantLogical {
		return Reject("storage_budget_exceeded", "tenant logical storage limit reached", "release other generations or request an increase")
	}
	// Reserve a repeatable upper bound for the copy. A change to a live usage
	// sample or a background grant cannot invalidate a reviewed cost ceiling.
	p.Tenant = a.Limit
	p.Retained = b.Authorized()
	p.PeakTenant = p.Tenant + p.Retained
	if a.Reserved == 0 {
		p.Logical = a.Limit
	}
	if n.Budget != nil {
		before := n.Budget.Authorized
		if before > 1<<63-1-a.Limit {
			return Invalid("capacity peak overflow")
		}
		peak := before + a.Limit
		p.Projection = &BudgetProjection{Before: before, Peak: peak, After: peak - b.Authorized(), Retained: n.Retained, Shortfall: max(0, peak-n.Budget.Limit)}
	}
	if err := n.Policy.AllowNew(a); err != nil {
		return err
	}
	if !i.Stopped {
		return Reject("storage_stop_required", "stop the workload before changing its volume", "scale to zero and verify all writers have stopped, then preview again")
	}
	parent, err := n.Pool.Admit(n.Policy, a, used, now)
	if err != nil {
		return err
	}
	p.Parent = parent
	if p.Tenant > i.BudgetFree {
		return Shortage("storage_budget_exceeded", p.Tenant, i.BudgetFree)
	}
	return nil
}
