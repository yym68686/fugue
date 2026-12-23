package storagecapacity

import (
	"bytes"
	"encoding/json"
	"math"
	"time"
)

// Use sorted object keys and retain exact integer tokens for the Python node
// client. The digest field is the empty string when computing the digest.
func (part InventoryPart) Checksum() string {
	part.Digest = ""
	raw, err := json.Marshal(part)
	if err != nil {
		return ""
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var data any
	if dec.Decode(&data) != nil {
		return ""
	}
	return Digest(data)
}

func (part InventoryPart) Validate(now time.Time) error {
	if err := part.Device.Validate(); err != nil {
		return err
	}
	o := part.Snapshot
	records := len(o.Volumes) + len(part.Accounts) + len(part.Members)
	if part.Device.AccountOnly() {
		if part.Schema != 3 || len(o.Volumes)+len(part.Cleared)+len(part.Revisions) != 0 {
			return Invalid("expected a dedicated account inventory")
		}
	} else if part.Schema != 2 || part.Parts > 64 || part.Count > 10000 || len(part.Accounts)+len(part.Members) != 0 {
		return Invalid("unexpected storage account evidence")
	}
	if records > 256 || part.Sequence <= 0 || part.Sequence == math.MaxInt64 || part.Index < 0 || part.Index >= part.Parts || part.Parts > 80 ||
		part.Count < 0 || part.Count > 20000 || part.Count > part.Parts*256 || part.Allocation < 0 || len(o.Volumes) > 256 || o.Volumes == nil ||
		part.Revisions == nil || len(part.Revisions) > len(o.Volumes) || part.Cleared == nil || len(part.Cleared) > 256 ||
		part.Digest == "" || part.Digest != part.Checksum() {
		return Invalid("invalid inventory version, shard bounds or digest")
	}
	if o.NodeUID != part.Device.NodeUID || o.FS != part.Device.FS || o.VG != part.Device.VG || o.At.After(now.Add(2*time.Second)) || now.Sub(o.At) > FreshFor {
		return Stale(o.At)
	}
	if o.Device < 1<<20 || o.Device > MaxCapacity || o.TotalInodes > MaxCapacity {
		return Invalid("invalid physical storage counters")
	}
	if r := part.Device.Root; r != nil {
		if part.Parts != 1 || part.Count > r.maxVolumes() || part.Count != int64(len(o.Volumes)) {
			return Invalid("directory inventory must be a single complete part")
		}
		return o.validateRoot(r)
	}
	if o.Root != nil || o.VGTotal > MaxCapacity || o.VGTotal < o.Device || o.VGFree < 0 || o.VGFree > o.VGTotal-o.Device {
		return Invalid("invalid physical storage counters")
	}
	return nil
}

func (part InventoryPart) header() string {
	part.Snapshot.Volumes = nil
	part.Accounts = nil
	part.Members = nil
	part.Revisions = nil
	part.Cleared = nil
	part.Index = 0
	part.Digest = ""
	return Digest(part)
}

// Assemble only after all parts have arrived. Missing evidence never inherits
// the time of a newer snapshot and cannot be used as proof of release.
func Assemble(parts []InventoryPart, p NodePool, now time.Time) (InventoryPart, error) {
	if len(parts) == 0 {
		return InventoryPart{}, Stale(time.Time{})
	}
	head := parts[0].header()
	all := parts[0]
	all.Snapshot.Volumes = []Volume{}
	all.Accounts = nil
	all.Members = nil
	all.Revisions = map[string]int64{}
	all.Cleared = []int64{}
	if int64(len(parts)) != all.Parts || all.Allocation != p.Allocation || p.Fingerprint != Digest(all.Device) {
		return all, RevisionChanged()
	}
	cleared := map[int64]bool{}
	for i, part := range parts {
		if part.header() != head || part.Index != int64(i) {
			return all, RevisionChanged()
		}
		all.Accounts = append(all.Accounts, part.Accounts...)
		all.Members = append(all.Members, part.Members...)
		for _, id := range part.Cleared {
			if id <= 0 || id > math.MaxUint32 || cleared[id] {
				return all, Invalid("invalid project clearance")
			}
			cleared[id] = true
			all.Cleared = append(all.Cleared, id)
		}
		for _, v := range part.Snapshot.Volumes {
			if !identityPattern.MatchString(v.PVC) || !identityPattern.MatchString(v.Backend) || v.Limit > MaxCapacity ||
				v.Used != nil && *v.Used > v.Limit || v.Kind == Project && (part.Revisions[v.PVC] <= 0 || v.Limit%BlockUnit != 0 || v.InodesUsed == nil || *v.InodesUsed > v.InodeLimit) {
				return all, Invalid("invalid physical volume identity, usage or command revision")
			}
			if v.Kind == Project {
				all.Revisions[v.PVC] = part.Revisions[v.PVC]
			}
			all.Snapshot.Volumes = append(all.Snapshot.Volumes, v)
		}
	}
	for _, v := range all.Snapshot.Volumes {
		if cleared[v.Project] {
			return all, Invalid("project still present during cleanup")
		}
	}
	o := all.Snapshot
	if all.Schema == 3 {
		if err := validateAccountInventory(all, p); err != nil {
			return all, err
		}
	}
	if int64(len(o.Volumes)+len(all.Accounts)+len(all.Members)) != all.Count || !o.Quota || (p.Device.Root == nil && !o.Thick) || !o.Complete {
		return all, Stale(o.At)
	}
	policy := p.LegacyPolicy()
	if p.State == "discovered" {
		if all.Count != 0 {
			return all, Unsupported("candidate pool must be a dedicated empty device")
		}
		policy.Elastic = o.Device
	}
	if err := o.Validate(policy, now); err != nil {
		return all, err
	}
	if p.Device.Root != nil {
		var used, files int64
		for _, v := range o.Volumes {
			used += *v.Used
			files += *v.InodesUsed
		}
		if used != o.Root.Bytes || files != o.Root.Inodes {
			return all, Invalid("unattributed root project usage")
		}
	}
	return all, nil
}
