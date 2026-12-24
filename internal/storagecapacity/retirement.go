package storagecapacity

import (
	"regexp"
	"slices"
)

// Archive is a host observation, separate from the durable elastic identity.
// Allocated counts the original st_blocks even after the file has gone.
type LegacyArchive struct {
	State     string   `json:"state"`
	Handles   []string `json:"handles"`
	Allocated int64    `json:"allocated_bytes"`
	Plan      string   `json:"plan_sha256,omitempty"`
	Before    int64    `json:"free_before_bytes,omitempty"`
	After     int64    `json:"free_after_bytes,omitempty"`
}

var archiveDigest = regexp.MustCompile("^[a-f0-9]{64}$")

func (a LegacyArchive) valid(r *RootDirectory, size int64) bool {
	if r.Sharing == nil || a.Allocated <= 0 || a.Allocated%512 != 0 || a.Allocated > size || len(a.Handles) == 0 || len(a.Handles) > 64 {
		return false
	}
	for i, h := range a.Handles {
		if len(h) != 40 || h[:4] != "pvc-" || !systemUUID.MatchString(h[4:]) || i > 0 && a.Handles[i-1] >= h {
			return false
		}
	}
	switch a.State {
	case "archived":
		return r.Image > 1 && a.Plan == "" && a.Before == 0 && a.After == 0
	case "detached":
		return r.Image == 0 && archiveDigest.MatchString(a.Plan) && a.Before == 0 && a.After == 0
	case "retired":
		return r.Image == 0 && archiveDigest.MatchString(a.Plan) && a.Before > 0 && a.After > 0 && a.Before <= size && a.After <= size
	}
	return false
}

type RetainedCopy struct {
	Operation string       `json:"operation_id"`
	App       string       `json:"app_id"`
	Copy      string       `json:"copy_sha256"`
	Source    LegacySource `json:"source"`
	Claim     string       `json:"claim_name"`
	PVC       string       `json:"pvc_uid"`
	PV        string       `json:"pv_uid"`
	Backend   string       `json:"backend_id"`
}

// The review pins the complete image, every source and every committed
// destination. Meter changes and inventory sequence numbers do not change it.
type RetirementPlan struct {
	Pool      string         `json:"pool_id"`
	Domain    string         `json:"domain_id"`
	Updater   string         `json:"updater_id"`
	Device    string         `json:"device_digest"`
	Inode     int64          `json:"image_inode"`
	Size      int64          `json:"image_bytes"`
	Allocated int64          `json:"allocated_bytes"`
	Volumes   []RetainedCopy `json:"volumes"`
}

func (p RetirementPlan) Handles() []string {
	handles := make([]string, len(p.Volumes))
	for i, v := range p.Volumes {
		handles[i] = v.Source.Handle
	}
	return handles
}

type LegacyRetirement struct {
	Phase  string         `json:"phase"`
	Plan   RetirementPlan `json:"plan"`
	Digest string         `json:"plan_sha256"`
	Boot   string         `json:"boot_id"`
	Task   string         `json:"task_id,omitempty"`
	Pool   NodePool       `json:"pool"`
}

type RetirementRequest struct {
	Action string `json:"action"`
	Digest string `json:"plan_sha256"`
	Boot   string `json:"boot_id"`
}

func RetirementBlocked() *Blocker {
	return Reject("storage_retirement_unverified", "the full archived set, active migrated writers or their quota evidence could not be verified", "check archived image identity, committed copies, active projects and a current guarded inventory")
}

func (p RetirementPlan) Verify(n NodePool) error {
	if n.Device.Root == nil || n.Device.Root.Sharing == nil || p.Pool != n.ID || p.Domain != n.Domain || p.Updater != n.Updater || p.Inode <= 1 || p.Size <= 0 || p.Allocated <= 0 || len(p.Volumes) == 0 || int64(len(p.Volumes)) > n.Count {
		return RetirementBlocked()
	}
	orig := n.Device
	r := *orig.Root
	r.Image, r.ImageBytes = p.Inode, p.Size
	orig.Root = &r
	if orig.Validate() != nil || Digest(orig) != p.Device {
		return RevisionChanged()
	}
	for i, v := range p.Volumes {
		s := v.Source
		if !s.Valid() || s.Node != n.Device.Node || s.UID != n.Device.NodeUID || s.PVName != s.Handle ||
			v.Operation == "" || v.App == "" || !archiveDigest.MatchString(v.Copy) || v.Claim == "" || v.PVC == "" || v.PV == "" || v.Backend == "" ||
			v.Claim == s.Claim || v.PVC == s.PVC || v.PV == s.PV || i > 0 && p.Volumes[i-1].Source.Handle >= s.Handle {
			return RetirementBlocked()
		}
	}
	return nil
}

func (p RetirementPlan) Matches(a *LegacyArchive) bool {
	return a != nil && a.Allocated == p.Allocated && slices.Equal(a.Handles, p.Handles()) && (a.State == "archived" || a.Plan == Digest(p))
}
