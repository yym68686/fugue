package storagecapacity

import (
	"crypto/sha256"
	"encoding/hex"
	"math"
	"regexp"
	"slices"
	"strings"

	"fugue/internal/localpvsafety"
)

// RootProject is an explicit executor profile. It never implies linear LV
// support. The owner delegates the directory inode, host reserve and ceiling
// as part of the same immutable device fingerprint as the filesystem UUID.
const RootProject = "root_project_v1"
const RootShared = "root_shared_v2"

// RootSharing is opt-in. The protected slice belongs to the original
// project for the life of this enrollment, even while its app is stopped.
// A newly enrolled empty device has no protected project.
type RootSharing struct {
	MaxVolumes       int64 `json:"max_volumes"`
	VolumeLimit      int64 `json:"volume_limit_bytes"`
	ProtectedProject int64 `json:"protected_project_id"`
	ProtectedBytes   int64 `json:"protected_bytes"`
}

type RootDirectory struct {
	Sharing    *RootSharing `json:"sharing,omitempty"`
	HostID     string       `json:"system_uuid_sha256"`
	Directory  int64        `json:"directory_inode"`
	Reserve    int64        `json:"host_reserve_bytes"`
	Budget     int64        `json:"budget_bytes"`
	Inodes     int64        `json:"inode_limit"`
	Image      int64        `json:"legacy_image_inode"`
	ImageBytes int64        `json:"legacy_image_bytes"`
}

type RootUsage struct {
	Archive *LegacyArchive `json:"archive,omitempty"`
	Growth  int64          `json:"legacy_growth_bytes"`
	Bytes   int64          `json:"used_bytes"`
	Inodes  int64          `json:"used_inodes"`
}

var systemUUID = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

// MatchesHost adds the live firmware identity to the existing node UID
// check. Dedicated devices retain their existing registration contract.
func (r *RootDirectory) MatchesHost(id string) bool {
	if r == nil {
		return true
	}
	id = strings.ToLower(strings.TrimSpace(id))
	if !systemUUID.MatchString(id) || id == "00000000-0000-0000-0000-000000000000" || id == "ffffffff-ffff-ffff-ffff-ffffffffffff" {
		return false
	}
	raw := sha256.Sum256([]byte(id))
	return r.HostID == hex.EncodeToString(raw[:])
}

func (d Device) validateRoot() error {
	r := d.Root
	if (r.Sharing != nil) != slices.Contains(d.Capabilities, RootShared) {
		return Invalid("shared directories require an explicit matching device capability")
	}
	if !slices.Contains(d.Capabilities, EagerAllocation) {
		return Invalid("root project storage requires verified ext4 allocation at write time")
	}
	if _, err := hex.DecodeString(r.HostID); len(r.HostID) != 64 || err != nil || strings.ToLower(r.HostID) != r.HostID {
		return Invalid("verified host identity required for directory storage")
	}
	if d.VG != "" || d.LV != "" || d.PVs == nil || len(d.PVs) != 0 || d.AccountOnly() ||
		slices.Contains(d.Capabilities, "linear_lv") || !slices.Contains(d.Capabilities, RootProject) {
		return Invalid("directory storage cannot attest to a dedicated volume group")
	}
	if r.Directory <= 1 || r.Reserve < localpvsafety.MinimumFreeBytes || r.Reserve > MaxCapacity ||
		r.Budget < BlockUnit || r.Budget%BlockUnit != 0 || r.Budget > MaxCapacity ||
		r.Inodes < 2 || r.Inodes > math.MaxUint32 ||
		r.Image < 0 || r.Image == 1 || r.Image == r.Directory || r.ImageBytes < 0 || r.ImageBytes > MaxCapacity ||
		(r.Image == 0) != (r.ImageBytes == 0) {
		return Invalid("invalid root directory identity or host reserve")
	}
	if s := r.Sharing; s != nil {
		if s.MaxVolumes < 2 || s.MaxVolumes > 64 || s.VolumeLimit < BlockUnit ||
			s.VolumeLimit%BlockUnit != 0 || s.VolumeLimit > MaxCapacity/s.MaxVolumes ||
			s.ProtectedBytes < 0 || s.ProtectedBytes >= r.Budget || s.ProtectedBytes%BlockUnit != 0 ||
			(s.ProtectedProject == 0) != (s.ProtectedBytes == 0) ||
			s.ProtectedProject != 0 && (s.ProtectedProject < 10000 || s.ProtectedProject >= 1048576 || s.ProtectedBytes > s.VolumeLimit) {
			return Invalid("invalid shared directory count, volume limit or protected grant")
		}
	}
	return nil
}

func (r RootDirectory) maxVolumes() int64 {
	if r.Sharing != nil {
		return r.Sharing.MaxVolumes
	}
	return 1
}

func (r RootDirectory) Limits(device int64) PoolLimits {
	l := PoolLimits{Device: device, Logical: r.Budget, MaxVolumes: r.maxVolumes(), Inodes: r.Inodes}
	if r.Sharing != nil {
		l.Logical = r.Sharing.VolumeLimit * l.MaxVolumes
	}
	return l
}

// The root device size is an observation. Logical limits are independently
// bounded by the delegation and never count as free writable disk.
func (p NodePool) ValidateLimits() error {
	r, l := p.Device.Root, p.Limits
	if r == nil {
		return l.Validate()
	}
	if err := p.Device.Validate(); err != nil {
		return err
	}
	maximum := r.Limits(l.Device)
	if l.Device <= 0 || l.Device > MaxCapacity || l.Device%BlockUnit != 0 ||
		l.Logical < BlockUnit || l.Logical%BlockUnit != 0 || l.Logical > maximum.Logical ||
		l.MaxVolumes != maximum.MaxVolumes || l.Inodes != r.Inodes || l.Sellable != 0 || l.SellableInodes != 0 {
		return Invalid("directory pool limits exceed the approved profile")
	}
	return nil
}

func (o Observation) validateRoot(r *RootDirectory) error {
	u := o.Root
	if u == nil || !o.Quota || o.Thick || o.VG != "" || o.VGTotal != 0 || o.VGFree != 0 || o.Extent != 0 ||
		o.Device != o.FSTotal || o.Device%BlockUnit != 0 || o.Device > MaxCapacity ||
		u.Growth < 0 || u.Growth > r.ImageBytes || u.Bytes < 0 || u.Bytes > r.Budget ||
		u.Inodes < 0 || u.Inodes > r.Inodes*r.maxVolumes() || r.Budget > o.FSTotal-r.Reserve || r.Inodes*r.maxVolumes() > o.TotalInodes ||
		int64(len(o.Volumes)) > r.maxVolumes() {
		return Invalid("invalid root filesystem or directory usage")
	}
	if u.Archive != nil && (u.Growth != 0 || !u.Archive.valid(r, o.FSTotal)) {
		return Invalid("invalid legacy archive evidence")
	}
	// App reads include only that app's volume. Exact equality against the
	// aggregate is required at the complete inventory boundary, before slicing.
	var used, inodes, grants int64
	if s := r.Sharing; s != nil {
		grants = s.ProtectedBytes
	}
	for _, v := range o.Volumes {
		if v.Kind != Project || v.Project < 10000 || v.Project >= 1048576 || v.Limit < BlockUnit || v.Limit%BlockUnit != 0 || v.InodeLimit != r.Inodes ||
			v.Used == nil || *v.Used < 0 || *v.Used > v.Limit || v.InodesUsed == nil || *v.InodesUsed < 0 || *v.InodesUsed > r.Inodes {
			return Invalid("root usage must match the project readback")
		}
		if s := r.Sharing; s != nil && v.Project == s.ProtectedProject {
			if v.Limit > s.ProtectedBytes {
				return Invalid("protected quota exceeds its approved share")
			}
		} else {
			if v.Limit > r.Budget-grants || r.Sharing != nil && v.Limit > r.Sharing.VolumeLimit {
				return Invalid("aggregate root quota exceeds delegation")
			}
			grants += v.Limit
		}
		used += *v.Used
		inodes += *v.InodesUsed
	}
	if used > u.Bytes || inodes > u.Inodes || len(o.Volumes) > 0 && r.Sharing == nil && (used != u.Bytes || inodes != u.Inodes) {
		return Invalid("root usage differs from the observed projects")
	}
	return nil
}

// Include the maximum unallocated legacy image and outstanding elastic
// writes exactly once. The statvfs reading already excludes allocated blocks.
// Growth stops under pressure, but serving an installed grant remains possible.
// RootBudgetCeiling includes bytes already consumed by elastic projects.
func (p NodePool) RootBudgetCeiling() int64 {
	r, o := p.Device.Root, p.Snapshot
	if r == nil || o == nil || o.Root == nil {
		return 0
	}
	return max(0, o.Free-max(r.Reserve, localpvsafety.RequiredFreeBytes(o.FSTotal))-o.Root.Growth+o.Root.Bytes)
}

func (p NodePool) rootHeadroom() error {
	r, o := p.Device.Root, p.Snapshot
	if o == nil || o.Root == nil {
		return Invalid("missing root inventory")
	}
	if p.RootBudgetCeiling() < r.Budget ||
		o.FreeInodes-o.TotalInodes/10 < r.Inodes*r.maxVolumes()-o.Root.Inodes {
		return Reject("storage_pool_insufficient", "root filesystem cannot cover the host reserve and outstanding writes", "restore host block and inode headroom before increasing grants")
	}
	return nil
}

// GrantRoom is evaluated again under the pool row lock. A growing or
// unacknowledged writer and a retained claim both keep their exposure.
func (p NodePool) GrantRoom(project, confirmed int64) int64 {
	r := p.Device.Root
	if r == nil {
		return MaxCapacity
	}
	if r.Sharing == nil {
		return max(0, r.Budget-confirmed)
	}
	s := r.Sharing
	if project != 0 && project == s.ProtectedProject {
		return max(0, s.ProtectedBytes-confirmed)
	}
	if p.SharedGranted == nil || *p.SharedGranted < 0 || *p.SharedGranted > r.Budget-s.ProtectedBytes {
		return 0
	}
	return r.Budget - s.ProtectedBytes - *p.SharedGranted
}

func (p NodePool) checkSharedOrder(policy RuntimePolicy, a Amount) error {
	r := p.Device.Root
	if r == nil || r.Sharing == nil {
		return nil
	}
	if a.Limit > r.Sharing.VolumeLimit {
		return Reject("storage_pool_insufficient", "service limit exceeds the approved logical ceiling", "choose a smaller service limit or expand the pool")
	}
	// Check the full initial window, including the directory block. A
	// tenant's own remaining budget may further restrict its initial grant.
	first, err := policy.Initial(a, MaxCapacity, 0)
	if err != nil {
		return err
	}
	available := p.GrantRoom(0, 0)
	if first > available {
		return Shortage("storage_pool_insufficient", first, available)
	}
	return nil
}
