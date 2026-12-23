package storagecapacity

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"slices"
)

// PilotTenants is an alternative to percentage rollout. Reject null rather
// than interpreting a malformed pilot as permission to use a percentage.
type PilotTenants []string

func (ids *PilotTenants) UnmarshalJSON(data []byte) error {
	var list []string
	if err := json.Unmarshal(data, &list); err != nil {
		return err
	}
	if list == nil {
		return Invalid("included_tenants must be an array of workspace IDs")
	}
	*ids = list
	return nil
}

// Both review and individual requests use the same precedence. Stage and
// freeze are evaluated separately so an existing claim never changes layouts.
func (p RuntimePolicy) eligible(tenant string, included, excluded bool) bool {
	if tenant == "" || excluded || (p.Contract != "shared_ceiling" && p.Contract != AccountContract) {
		return false
	}
	if p.Include != nil {
		return p.Percent == 0 && included
	}
	h := sha256.Sum256([]byte(p.Runtime + "\x00" + tenant))
	return int64(binary.BigEndian.Uint64(h[:8])%100) < p.Percent
}

func (p RuntimePolicy) Eligible(tenant string) bool {
	return p.eligible(tenant, slices.Contains(p.Include, tenant), slices.Contains(p.Exclude, tenant))
}

func (p RuntimePolicy) Select(tenant string, explicit bool) bool {
	return p.Eligible(tenant) && (p.Stage == "default" || explicit && p.Stage == "explicit")
}

// A full policy preview can compare thousands of tenants and exceptions.
// Index each list once, without caching anything across policy revisions.
func (p RuntimePolicy) Cohort() func(string) bool {
	index := make(map[string]bool, len(p.Include)+len(p.Exclude))
	for _, id := range p.Include {
		index[id] = true
	}
	for _, id := range p.Exclude {
		index[id] = false
	}
	return func(id string) bool {
		include, listed := index[id]
		return p.eligible(id, include, listed && !include)
	}
}

// BindingPolicy keeps the contract, revision and execution limits for an
// already admitted volume. The runtime owns the cohort. Copying its entire
// roster into every volume would retain unrelated workspace identities.
func (p RuntimePolicy) BindingPolicy() RuntimePolicy {
	p.Percent = 0
	p.Include, p.Exclude = nil, nil
	return p
}

func (p RuntimePolicy) AdmitsNew() bool {
	return !p.Freeze && (p.Stage == "explicit" || p.Stage == "default")
}

// A narrower cohort, a pause or a rollback must remain possible when a
// device is lost. Replacing a pilot by another of the same size can expand
// access. Counts and percentages alone cannot establish containment.
func (p RuntimePolicy) Expands(previous RuntimePolicy) bool {
	if !p.AdmitsNew() {
		return false
	}
	if !previous.AdmitsNew() || p.Contract != previous.Contract || p.Percent > previous.Percent || p.RootNodeUID != previous.RootNodeUID {
		return true
	}
	if p.Stage == "default" && previous.Stage != "default" {
		return true
	}
	if p.AllowFull && !previous.AllowFull || p.AllowReplacement && !previous.AllowReplacement || p.AllowLegacyAdoption && !previous.AllowLegacyAdoption {
		return true
	}
	if p.Logical > previous.Logical {
		return true
	}
	for _, required := range previous.Capabilities {
		if !slices.Contains(p.Capabilities, required) {
			return true
		}
	}
	// At equal or lower percentages, only an explicit addition or a
	// lifted exclusion can widen the set. Include IDs not present yet.
	was, will := previous.Cohort(), p.Cohort()
	for _, ids := range [][]string{p.Include, previous.Exclude} {
		for _, id := range ids {
			if !was(id) && will(id) {
				return true
			}
		}
	}
	return false
}

func (p RuntimePolicy) PlacementScope() string {
	switch p.Contract {
	case AccountContract:
		return "account_node"
	case "shared_ceiling":
		return "volume_node"
	default:
		return "legacy"
	}
}

func Detached() *Blocker {
	return Reject("storage_reservation_forbidden", "verified platform node attachment required", "use the active enrolled platform updater")
}

// Describe reports runtime-wide conditions and returns the device blocker
// that prevents an expansion. Admission rechecks each writer and amount.
func (r *PolicyReview) Describe(p RuntimePolicy) *Blocker {
	r.Placement = p.PlacementScope()
	r.Blockers = []Blocker{}
	var unavailable *Blocker
	add := func(b *Blocker) {
		b.RetryOwner = "platform"
		b.ObservedAt = &r.EvaluatedAt
		r.Blockers = append(r.Blockers, *b)
	}
	if r.Registered == 0 {
		unavailable = Reject("storage_pool_missing", "no storage device is registered for the runtime", "verify the platform device and publish its complete inventory")
	} else if r.Ready == 0 {
		unavailable = Reject("storage_pool_unavailable", "no compatible pool can admit the minimum new allocation", "check attachment, capabilities, inventory, physical headroom and pool approval")
	}
	if unavailable != nil {
		add(unavailable)
	}
	if p.Freeze {
		add(Reject("storage_pool_draining", "new storage assignments are paused", "review verified capacity before resuming"))
	}
	if p.Stage == "disabled" || p.Stage == "observe" {
		add(Reject("storage_policy_inactive", "this rollout stage does not assign new storage", "review an explicit pilot after device qualification"))
	} else if r.Eligible == 0 {
		add(Reject("storage_cohort_empty", "no current workspace is eligible", "review the pilot list, exclusions and rollout percentage"))
	}
	return unavailable
}
