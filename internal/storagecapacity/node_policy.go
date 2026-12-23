package storagecapacity

import (
	"math"
	"regexp"
	"slices"
	"strings"
	"time"

	"fugue/internal/model"
)

const (
	NodeElasticClass       = model.AppStorageClassNodeElastic
	NodeFullClass          = model.AppStorageClassNodeFull
	NodeRoot               = "/var/lib/fugue/pools/shared-v2/volumes"
	NodeVG                 = "fugue_shared_v2"
	NodeDriver             = "openebs-4.5.0"
	EagerAllocation        = "ext4_nodelalloc"
	GrantTask              = "storage_grant_v2"
	BlockUnit        int64 = 4096
	MaxCapacity      int64 = 1 << 60
)

func NodeClass(class string) bool {
	return class == NodeElasticClass || class == NodeFullClass || class == AccountClass
}
func Elastic(class string) bool { return class == ElasticClass || class == NodeElasticClass }
func (a Amount) NodeClass() string {
	if a.Reserved == 0 {
		return NodeElasticClass
	}
	return NodeFullClass
}

// ValidateNodeAmount restricts the execution profile to complete 4 KiB blocks.
// The host probe must also verify this block size before a device can enroll.
func (a Amount) ValidateNodeAmount() error {
	if a.Limit < BlockUnit || a.Limit > MaxCapacity || a.Limit%BlockUnit != 0 || a.Reserved != 0 && a.Reserved != a.Limit {
		return Invalid("node volumes require a positive multiple of 4 KiB and zero or full reservation")
	}
	return nil
}

func Disabled(runtime string) RuntimePolicy {
	return RuntimePolicy{Runtime: runtime, Stage: "disabled", Contract: "legacy", DefaultMode: "elastic",
		Startup: 32 << 20, Window: 256 << 20, Trigger: 112 << 20, Logical: MaxCapacity}
}

var identityPattern = regexp.MustCompile(`^[a-zA-Z0-9._:-]{1,128}$`)

func distinct(xs []string) bool {
	seen := map[string]bool{}
	for _, x := range xs {
		if !identityPattern.MatchString(x) || seen[x] {
			return false
		}
		seen[x] = true
	}
	return true
}

func (p RuntimePolicy) Validate() error {
	account := p.Contract == AccountContract
	if account && (p.DefaultMode != AccountContract || p.AllowFull || p.AllowReplacement) {
		return Invalid("account policies require account mode without per-volume reservations or replacements")
	}
	if !identityPattern.MatchString(p.Runtime) || p.Revision < 0 || p.Revision == math.MaxInt64 || p.Percent < 0 || p.Percent > 100 ||
		!slices.Contains([]string{"disabled", "observe", "explicit", "default"}, p.Stage) || !account && p.DefaultMode != "elastic" ||
		!account && p.Contract != "shared_ceiling" && p.Contract != "legacy" || p.Contract == "legacy" && (p.Stage == "explicit" || p.Stage == "default") {
		return Invalid("a valid runtime, rollout percentage and compatible shared ceiling contract are required")
	}
	if p.Startup < BlockUnit || p.Window <= p.Trigger || p.Trigger < BlockUnit || p.Window < p.Startup || p.Window > MaxCapacity || p.Logical < p.Window || p.Logical > MaxCapacity ||
		p.Startup%BlockUnit != 0 || p.Window%BlockUnit != 0 || p.Trigger%BlockUnit != 0 || p.Logical%BlockUnit != 0 {
		return Invalid("grant windows must be aligned, cover startup and exceed the growth trigger")
	}
	// Percentage zero makes an older reader fail closed when it ignores the list.
	if p.Include != nil && (p.Percent != 0 || len(p.Include) > 10000 || !distinct(p.Include)) {
		return Invalid("a storage pilot requires distinct workspace IDs and a zero rollout percentage")
	}
	if len(p.Exclude) > 10000 || len(p.Capabilities) > 32 || !distinct(p.Exclude) || !distinct(p.Capabilities) {
		return Invalid("invalid or duplicate tenant exception or node capability")
	}
	shared := slices.Contains(p.Capabilities, RootShared)
	if p.AllowLegacyAdoption && !shared {
		return Invalid("offline directory adoption requires a shared, node-scoped project pool")
	}
	if p.RootNodeUID != "" || slices.Contains(p.Capabilities, RootProject) || shared {
		if !identityPattern.MatchString(p.RootNodeUID) || !slices.Contains(p.Capabilities, RootProject) ||
			p.Contract != "shared_ceiling" || p.AllowReplacement || p.AllowFull ||
			!shared && (p.Percent != 0 || len(p.Include) != 1 || len(p.Exclude) != 0) {
			return Invalid("root storage requires one node UID and zero reservation, with verified sharing for broader cohorts")
		}
	}
	return nil
}

// AllowsAdoption is separate from online provisioning and ordinary replacement.
// A shared root may only import a reviewed standalone source on this exact node.
func (p RuntimePolicy) AllowsAdoption(d Device) bool {
	if p.Freeze || p.Contract != "shared_ceiling" {
		return false
	}
	if d.Root == nil {
		return p.AllowReplacement && p.RootNodeUID == ""
	}
	return p.AllowLegacyAdoption && d.Root.Sharing != nil && p.RootNodeUID == d.NodeUID &&
		slices.Contains(p.Capabilities, RootShared) && slices.Contains(p.Capabilities, RootProject)
}

func (p RuntimePolicy) AllowNew(a Amount) error {
	if p.Freeze {
		return Reject("storage_pool_draining", "new storage assignments are paused", "wait for an administrator to resume assignments")
	}
	if a.Reserved != 0 && !p.AllowFull {
		return Unsupported("full reservation is unavailable for this policy")
	}
	return a.ValidateNodeAmount()
}

func (n NodeBinding) Exposure() int64 {
	if n.Binding.Reserved != 0 {
		return n.Binding.Reserved
	}
	if n.Target == nil || n.Confirmed == nil {
		return n.Binding.Limit
	}
	return max(*n.Target, *n.Confirmed)
}

// Grant uses the executable unit both for truncating a budget and for covering
// the startup floor. An increase never doubles as an implicit decrease.
func (p RuntimePolicy) Grant(limit, used, confirmed, free, minimum int64) (int64, error) {
	if limit < BlockUnit || limit > MaxCapacity || limit%BlockUnit != 0 || confirmed%BlockUnit != 0 || confirmed < 0 || confirmed > limit ||
		used < 0 || used > limit || free < 0 || minimum < 0 || minimum > MaxCapacity || p.Window <= 0 || p.Window > MaxCapacity {
		return 0, Invalid("invalid write grant inputs")
	}
	floor, err := Aligned(used+minimum, BlockUnit)
	if err != nil {
		return 0, err
	}
	want, err := Aligned(max(floor, used+p.Window), BlockUnit)
	if err != nil {
		return 0, err
	}
	available := confirmed + min(free, limit-confirmed)/BlockUnit*BlockUnit
	target := min(want, available)
	if target < floor || target == 0 {
		return 0, Shortage("storage_grant_exhausted", max(BlockUnit, floor-confirmed), free)
	}
	return max(confirmed, target), nil
}

func (p RuntimePolicy) Initial(a Amount, free, copyBytes int64) (int64, error) {
	if err := p.AllowNew(a); err != nil {
		return 0, err
	}
	if a.Reserved != 0 {
		if a.Reserved > free {
			return 0, Shortage("storage_budget_exceeded", a.Reserved, free)
		}
		return a.Reserved, nil
	}
	if copyBytes < 0 || copyBytes > a.Limit-BlockUnit {
		return 0, Shortage("storage_grant_exhausted", copyBytes, max(0, a.Limit-BlockUnit))
	}
	used := copyBytes + BlockUnit
	return p.Grant(a.Limit, used, 0, free, min(p.Startup, a.Limit-used))
}

// Reclaim is usable only after an independent writer fence. A down target is
// still charged at the old maximum until matching kernel readback.
func (p RuntimePolicy) Reclaim(used, confirmed int64) (int64, error) {
	if used < 0 || used > confirmed || confirmed < BlockUnit || confirmed > MaxCapacity || p.Startup > MaxCapacity {
		return 0, Invalid("invalid stopped volume measurement")
	}
	n, err := Aligned(used+max(BlockUnit, p.Startup), BlockUnit)
	return min(confirmed, n), err
}

func (d Device) Validate() error {
	for _, id := range []string{d.Runtime, d.Cluster, d.Node, d.NodeUID, d.Epoch, d.FS, d.Device, d.Driver} {
		if !identityPattern.MatchString(id) {
			return Invalid("incomplete node or media identity")
		}
	}
	if !strings.Contains(d.Device, ":") || !slices.IsSorted(d.Capabilities) || len(d.Capabilities) > 32 || !distinct(d.Capabilities) {
		return Invalid("canonical device number and node capabilities required")
	}
	if d.Root != nil {
		return d.validateRoot()
	}
	if !identityPattern.MatchString(d.VG) || !identityPattern.MatchString(d.LV) || slices.Contains(d.Capabilities, RootProject) || slices.Contains(d.Capabilities, RootShared) ||
		!slices.IsSorted(d.PVs) || len(d.PVs) == 0 || len(d.PVs) > 128 || !distinct(d.PVs) {
		return Invalid("canonical PV identities and node capabilities required")
	}
	return nil
}

func (d Device) VerifiedAllocation() bool {
	return !d.AccountOnly() || slices.Contains(d.Capabilities, EagerAllocation)
}

func AccountAllocationRequired() *Blocker {
	b := Reject("storage_account_mount_unverified", "account mount has no verified write-time allocation profile", "qualify a dedicated device using the supported updater and nodelalloc")
	b.RetryOwner = "platform"
	return b
}

func (d Device) Supports(p RuntimePolicy) bool {
	if d.AccountOnly() != (p.Contract == AccountContract) || d.Driver != NodeDriver || d.Runtime != p.Runtime {
		return false
	}
	// Older journals can keep reporting usage and serving existing
	// bindings. A new account assignment needs the verified allocation mode.
	if !d.VerifiedAllocation() {
		return false
	}
	backend := "linear_lv"
	if d.Root != nil {
		// Enrollment verifies device support before any placement
		// policy is enabled. Admit applies the mandatory target pin.
		if d.validateRoot() != nil || p.AllowFull || p.AllowReplacement ||
			(p.RootNodeUID != "" && d.NodeUID != p.RootNodeUID) {
			return false
		}
		backend = RootProject
	} else if p.RootNodeUID != "" {
		return false
	}
	for _, c := range append([]string{"boot_guard", "ext4_project", "idmap", backend, GrantTask}, p.Capabilities...) {
		if !slices.Contains(d.Capabilities, c) {
			return false
		}
	}
	return true
}

func (l PoolLimits) Validate() error {
	if l.Device < 1<<20 || l.Device > MaxCapacity || l.Device%(1<<20) != 0 || l.Logical < l.Device || l.Logical > MaxCapacity || l.MaxVolumes < 1 || l.MaxVolumes > 10000 || l.Inodes < 2 || l.Inodes > math.MaxUint32 {
		return Invalid("invalid node device, logical, inode or volume limits")
	}
	return nil
}

func (p NodePool) LegacyPolicy() Policy {
	return Policy{Node: p.Device.Node, NodeUID: p.Device.NodeUID, Runtime: p.Device.Runtime, Updater: p.Updater, FS: p.Device.FS, VG: p.Device.VG, Root: p.Device.Root, Elastic: p.Limits.Device, Logical: p.Limits.Logical, MaxVolumes: p.Limits.MaxVolumes, Inodes: p.Limits.Inodes, Enabled: p.State == "ready", Revision: p.Revision}
}

func Pressure(o *Observation, previous string, recovering bool) (string, bool) {
	if o == nil || !o.Complete || !o.Quota || o.TotalInodes <= 0 || o.FSTotal <= 0 {
		return "unknown", false
	}
	if o.Free <= o.FSTotal/10 || o.FreeInodes <= o.TotalInodes/10 {
		return "blocked", false
	}
	if previous == "blocked" {
		if o.Free < o.FSTotal*3/20 || o.FreeInodes < o.TotalInodes*3/20 {
			return "blocked", false
		}
		if !recovering {
			return "blocked", true
		}
	}
	if o.Free < o.FSTotal/5 || o.FreeInodes < o.TotalInodes/5 {
		return "warning", false
	}
	return "normal", false
}

// A recent sample is not authoritative after the updater or its exact
// device delegation has been detached. All grant and binding checks use this.
func (p NodePool) Fresh(now time.Time) error {
	if !p.Attached {
		return Detached()
	}
	if p.State == "quarantined" || p.State == "retired" {
		return Reject("storage_pool_quarantined", "node storage identity or enforcement is unavailable", "wait for operator verification")
	}
	o := p.Snapshot
	if o == nil {
		return Stale(time.Time{})
	}
	if !o.Complete || !o.Quota || (p.Device.Root == nil && !o.Thick) {
		return Stale(o.At)
	}
	if p.Device.Root != nil {
		if err := p.ValidateLimits(); err != nil {
			return err
		}
	}
	return o.Validate(p.LegacyPolicy(), now)
}

// Admit is shared by candidate filtering, assignment under lock and preview.
// Only new thick devices debit the VG. Grants never reserve filesystem blocks.
func (p NodePool) Admit(r RuntimePolicy, a Amount, startup int64, now time.Time) (int64, error) {
	if p.Device.AccountOnly() || r.Contract == AccountContract {
		return 0, AccountUnavailable("this device does not support individual grants")
	}
	if err := a.ValidateNodeAmount(); err != nil {
		return 0, err
	}
	if err := p.Fresh(now); err != nil {
		return 0, err
	}
	if p.State != "ready" || !p.Device.Supports(r) {
		return 0, Unsupported("no compatible ready storage device at this node")
	}
	if p.Device.Root != nil && (a.Reserved != 0 || r.Contract != "shared_ceiling" ||
		r.RootNodeUID != p.Device.NodeUID || !slices.Contains(r.Capabilities, RootProject) ||
		(p.Device.Root.Sharing != nil) != slices.Contains(r.Capabilities, RootShared)) {
		return 0, Unsupported("a directory pool requires a scoped zero-reservation policy")
	}
	if p.Count >= p.Limits.MaxVolumes {
		return 0, Reject("storage_pool_insufficient", "node volume limit reached", "select another eligible node or release retained volumes")
	}
	if a.Reserved == 0 {
		if err := p.checkSharedOrder(r, a); err != nil {
			return 0, err
		}
		if a.Limit > p.Limits.Logical-p.Logical {
			return 0, Reject("storage_pool_insufficient", "logical pool limit reached", "release unused volumes or request capacity")
		}
		if err := p.CanGrow(startup); err != nil {
			return 0, err
		}
	}
	q := Pool{Evidence: p.Snapshot, Holds: p.Holds}
	return q.checkPhysicalCapacity(a, false)
}
func (p NodePool) CanGrow(startup int64) error {
	o := p.Snapshot
	if o == nil {
		return Stale(time.Time{})
	}
	if o.FreeInodes <= o.TotalInodes/10 || o.FreeInodes < 2 {
		return Reject("storage_inode_exhausted", "insufficient free inodes", "remove files or ask the operator to expand capacity")
	}
	if p.Pressure == "blocked" || p.Pressure == "unknown" || startup < 0 || o.Free-o.FSTotal/10-p.CopyPeak < max(BlockUnit, startup) {
		return Reject("storage_pool_insufficient", "shared storage cannot accept more write pressure", "free space or wait for storage capacity")
	}
	if p.Device.Root != nil {
		return p.rootHeadroom()
	}
	return nil
}
