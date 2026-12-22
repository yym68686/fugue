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

type RootDirectory struct {
	HostID     string `json:"system_uuid_sha256"`
	Directory  int64  `json:"directory_inode"`
	Reserve    int64  `json:"host_reserve_bytes"`
	Budget     int64  `json:"budget_bytes"`
	Inodes     int64  `json:"inode_limit"`
	Image      int64  `json:"legacy_image_inode"`
	ImageBytes int64  `json:"legacy_image_bytes"`
}

type RootUsage struct {
	Growth int64 `json:"legacy_growth_bytes"`
	Bytes  int64 `json:"used_bytes"`
	Inodes int64 `json:"used_inodes"`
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
	return nil
}

// Only one independent project can use a root profile. The filesystem size
// is an observed fact, not the number of bytes available for application use.
func (p NodePool) ValidateLimits() error {
	r, l := p.Device.Root, p.Limits
	if r == nil {
		return l.Validate()
	}
	if err := p.Device.Validate(); err != nil {
		return err
	}
	if l.Device <= 0 || l.Device > MaxCapacity || l.Device%BlockUnit != 0 ||
		l.Logical < BlockUnit || l.Logical%BlockUnit != 0 || l.Logical > r.Budget ||
		l.MaxVolumes != 1 || l.Inodes != r.Inodes || l.Sellable != 0 || l.SellableInodes != 0 {
		return Invalid("directory pool requires one project within its delegated budget")
	}
	return nil
}

func (o Observation) validateRoot(r *RootDirectory) error {
	u := o.Root
	if u == nil || !o.Quota || o.Thick || o.VG != "" || o.VGTotal != 0 || o.VGFree != 0 || o.Extent != 0 ||
		o.Device != o.FSTotal || o.Device%BlockUnit != 0 || o.Device > MaxCapacity ||
		u.Growth < 0 || u.Growth > r.ImageBytes || u.Bytes < 0 || u.Bytes > r.Budget ||
		u.Inodes < 0 || u.Inodes > r.Inodes || r.Budget > o.FSTotal-r.Reserve || r.Inodes > o.TotalInodes ||
		len(o.Volumes) > 1 {
		return Invalid("invalid root filesystem or directory usage")
	}
	for _, v := range o.Volumes {
		if v.Kind != Project || v.Project < 10000 || v.Project >= 1048576 || v.Limit > r.Budget || v.InodeLimit != r.Inodes ||
			v.Used == nil || *v.Used != u.Bytes || v.InodesUsed == nil || *v.InodesUsed != u.Inodes {
			return Invalid("root usage must match the project readback")
		}
	}
	return nil
}

// Include the maximum unallocated legacy image and outstanding elastic
// writes exactly once. The statvfs reading already excludes allocated blocks.
// Growth stops under pressure, but serving an installed grant remains possible.
func (p NodePool) rootHeadroom() error {
	r, o := p.Device.Root, p.Snapshot
	if o == nil || o.Root == nil {
		return Invalid("missing root inventory")
	}
	reserve := max(r.Reserve, localpvsafety.RequiredFreeBytes(o.FSTotal))
	if o.Free-reserve-o.Root.Growth < r.Budget-o.Root.Bytes ||
		o.FreeInodes-o.TotalInodes/10 < r.Inodes-o.Root.Inodes {
		return Reject("storage_pool_insufficient", "root filesystem cannot cover the host reserve and outstanding writes", "restore host block and inode headroom before increasing grants")
	}
	return nil
}
