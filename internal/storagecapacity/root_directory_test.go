package storagecapacity

import (
	"testing"
	"time"
)

func testRoot(now time.Time) (NodePool, RuntimePolicy, InventoryPart) {
	c := Disabled("runtime")
	c.Stage, c.Contract, c.Capabilities = "default", "shared_ceiling", []string{RootProject}
	c.Include = PilotTenants{"workspace"}
	c.RootNodeUID = "uid"
	root := &RootDirectory{HostID: "a23d006bb020a81dfd1afa15968e07dcae8a9e0016934b97496d839b8aac8fea", Directory: 42, Reserve: 11 << 30, Budget: 1 << 30, Inodes: 10000, Image: 77, ImageBytes: 8 << 30}
	d := Device{Runtime: c.Runtime, Cluster: "cluster", Node: "node", NodeUID: "uid", Epoch: "epoch", FS: "fs", Device: "252:3", PVs: []string{}, Driver: NodeDriver, Root: root, Capabilities: []string{"boot_guard", EagerAllocation, "ext4_project", "idmap", RootProject, GrantTask}}
	o := Observation{NodeUID: d.NodeUID, FS: d.FS, At: now, FSTotal: 39 << 30, Device: 39 << 30, Free: 18 << 30, TotalInodes: 2000000, FreeInodes: 1000000, Quota: true, Complete: true, Volumes: []Volume{}, Root: &RootUsage{Growth: 6 << 30}}
	p := NodePool{Device: d, State: "ready", Snapshot: &o, Attached: true, Fingerprint: Digest(d), Limits: PoolLimits{Device: o.Device, Logical: root.Budget, MaxVolumes: 1, Inodes: root.Inodes}, Pressure: "normal"}
	part := InventoryPart{Device: d, Schema: 2, Sequence: 1, Parts: 1, Revisions: map[string]int64{}, Cleared: []int64{}, Snapshot: o}
	part.Digest = part.Checksum()
	return p, c, part
}

func TestRootPilotScope(t *testing.T) {
	pool, c, _ := testRoot(time.Now())
	delayed := pool.Device
	delayed.Capabilities = []string{"boot_guard", "ext4_project", "idmap", RootProject, GrantTask}
	if delayed.Validate() == nil || delayed.Supports(c) {
		t.Fatal("root project on an unverified allocation profile was accepted")
	}
	if !pool.Device.Root.MatchesHost("01234567-89AB-CDEF-0123-456789ABCDEF") ||
		pool.Device.Root.MatchesHost("01234567-89ab-cdef-0123-456789abcdee") || pool.Device.Root.MatchesHost("") {
		t.Fatal("firmware identity not enforced")
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*RuntimePolicy){
		"no node":         func(p *RuntimePolicy) { p.RootNodeUID = "" },
		"no feature":      func(p *RuntimePolicy) { p.Capabilities = nil },
		"all tenants":     func(p *RuntimePolicy) { p.Include = nil; p.Percent = 100 },
		"several tenants": func(p *RuntimePolicy) { p.Include = PilotTenants{"a", "b"} },
		"full":            func(p *RuntimePolicy) { p.AllowFull = true },
		"replacement":     func(p *RuntimePolicy) { p.AllowReplacement = true },
	} {
		bad := c
		mutate(&bad)
		if bad.Validate() == nil {
			t.Error(name)
		}
	}
	moved := c
	moved.RootNodeUID = "another"
	if !moved.Expands(c) {
		t.Fatal("new node escaped preview")
	}
}

func TestRootDirectoryAdmission(t *testing.T) {
	now := time.Now().UTC()
	p, c, part := testRoot(now)
	if err := part.Validate(now); err != nil {
		t.Fatal(err)
	}
	if _, err := Assemble([]InventoryPart{part}, p, now); err != nil {
		t.Fatal(err)
	}
	want := Amount{Limit: 1 << 30}
	if hold, err := p.Admit(c, want, c.Startup, now); err != nil || hold != 0 {
		t.Fatal(hold, err)
	}
	for name, bad := range map[string]func(*NodePool, *RuntimePolicy){
		"volume limit":        func(p *NodePool, c *RuntimePolicy) { p.Count = 1 },
		"stale":               func(p *NodePool, c *RuntimePolicy) { p.Snapshot.At = now.Add(-time.Minute) },
		"wrong profile":       func(p *NodePool, c *RuntimePolicy) { c.Capabilities = nil },
		"wrong node UID":      func(p *NodePool, c *RuntimePolicy) { c.RootNodeUID = "other" },
		"replacement":         func(p *NodePool, c *RuntimePolicy) { c.AllowReplacement = true },
		"other node":          func(p *NodePool, c *RuntimePolicy) { p.Snapshot.NodeUID = "different" },
		"lost quota":          func(p *NodePool, c *RuntimePolicy) { p.Snapshot.Quota = false },
		"old image":           func(p *NodePool, c *RuntimePolicy) { p.Snapshot.Root.Growth += 4096 },
		"missing usage":       func(p *NodePool, c *RuntimePolicy) { p.Snapshot.Root = nil },
		"wrong LV":            func(p *NodePool, c *RuntimePolicy) { p.Device.LV = "another" },
		"wrong PV set":        func(p *NodePool, c *RuntimePolicy) { p.Device.PVs = nil },
		"unsupported thick":   func(p *NodePool, c *RuntimePolicy) { p.Snapshot.Thick = true },
		"unbounded":           func(p *NodePool, c *RuntimePolicy) { p.Limits.Logical += BlockUnit },
		"second project":      func(p *NodePool, c *RuntimePolicy) { p.Limits.MaxVolumes++ },
		"wrong inode ceiling": func(p *NodePool, c *RuntimePolicy) { p.Limits.Inodes++ },
		"too few inodes": func(p *NodePool, c *RuntimePolicy) {
			p.Snapshot.FreeInodes = p.Snapshot.TotalInodes/10 + p.Limits.Inodes - 1
		},
		"negative growth": func(p *NodePool, c *RuntimePolicy) { p.Snapshot.Root.Growth = -1 },
		"invented usage":  func(p *NodePool, c *RuntimePolicy) { p.Snapshot.Root.Bytes = p.Device.Root.Budget + 1 },
		"lost delegation": func(p *NodePool, c *RuntimePolicy) { p.Attached = false },
	} {
		t.Run(name, func(t *testing.T) {
			x, y, _ := testRoot(now)
			bad(&x, &y)
			if _, err := x.Admit(y, want, y.Startup, now); err == nil {
				t.Fatal("unqualified root admitted")
			}
		})
	}
	if _, err := p.Admit(c, Amount{Limit: BlockUnit, Reserved: BlockUnit}, c.Startup, now); err == nil {
		t.Fatal("accepted reserved allocation")
	}
	p.Snapshot.Free -= BlockUnit
	p.Snapshot.Root.Bytes = BlockUnit
	if err := p.CanGrow(BlockUnit); err != nil {
		t.Fatal("double charged allocated data", err)
	}
	if _, err := Assemble([]InventoryPart{part}, p, now); err == nil {
		t.Fatal("credited usage without a project")
	}
}

func TestSharedRootWriteCeilingAndDefaultOrder(t *testing.T) {
	now := time.Now().UTC()
	p, policy, part := testRoot(now)
	policy.Include, policy.Percent = nil, 100
	policy.Capabilities = []string{RootProject, RootShared}
	if err := policy.Validate(); err != nil || !policy.Eligible("future-workspace") {
		t.Fatal("shared cohort", err)
	}
	root := p.Device.Root
	root.Budget = 2 << 30
	root.Sharing = &RootSharing{MaxVolumes: 4, VolumeLimit: 10 << 30, ProtectedProject: 10000, ProtectedBytes: 1 << 30}
	p.Device.Capabilities = []string{"boot_guard", EagerAllocation, "ext4_project", "idmap", RootProject, RootShared, GrantTask}
	p.Fingerprint = Digest(p.Device)
	p.Limits = root.Limits(p.Snapshot.Device)
	p.Snapshot.Free = 19 << 30
	p.Count, p.Logical = 1, 1<<30
	if p.CheckNewOrder(policy, BlockUnit, now) == nil {
		t.Fatal("unknown grant exposure admitted")
	}
	initial, err := policy.Initial(Amount{Limit: 10 << 30}, MaxCapacity, 0)
	if err != nil || initial != 256<<20+4096 {
		t.Fatal("wrong initial grant", initial, err)
	}
	consumed := int64(1<<30) - initial
	p.SharedGranted = &consumed
	if err = p.CheckNewOrder(policy, BlockUnit, now); err != nil {
		t.Fatal(err)
	}
	if p.GrantRoom(10000, initial) != 1<<30-initial {
		t.Fatal("incumbent share lost")
	}
	consumed += BlockUnit
	if p.CheckNewOrder(policy, BlockUnit, now) == nil {
		t.Fatal("initial directory charge was ignored")
	}
	consumed -= BlockUnit
	p.Limits.Logical = p.Logical + (9 << 30)
	if p.CheckNewOrder(policy, BlockUnit, now) == nil {
		t.Fatal("advertised readiness only for tiny orders")
	}
	p.Limits = root.Limits(p.Snapshot.Device)
	p.Snapshot.FreeInodes = p.Snapshot.TotalInodes/10 + root.Inodes*4 - 1
	if p.CheckNewOrder(policy, BlockUnit, now) == nil {
		t.Fatal("inode reserve does not cover all projects")
	}
	p.Snapshot.FreeInodes++
	part.Snapshot = *p.Snapshot
	part.Device = p.Device
	part.Count = 2
	bytes, files := int64(BlockUnit), int64(1)
	part.Snapshot.Root = &RootUsage{Bytes: 2 * bytes, Inodes: 2 * files, Growth: 6 << 30}
	part.Snapshot.Volumes = []Volume{
		{Project: 10000, PVC: "original", Backend: "one", Used: &bytes, InodesUsed: &files, Limit: initial, InodeLimit: root.Inodes, Kind: Project},
		{Project: 10001, PVC: "new", Backend: "two", Used: &bytes, InodesUsed: &files, Limit: 1 << 30, InodeLimit: root.Inodes, Kind: Project},
	}
	part.Revisions = map[string]int64{"original": 1, "new": 1}
	validate := func() error {
		part.Digest = part.Checksum()
		if err := part.Validate(now); err != nil {
			return err
		}
		_, err := Assemble([]InventoryPart{part}, p, now)
		return err
	}
	if err := validate(); err != nil {
		t.Fatal(err)
	}
	part.Snapshot.Volumes[1].Limit += BlockUnit
	if validate() == nil {
		t.Fatal("unwritten original grant lent to another volume")
	}
	part.Snapshot.Volumes[1].Limit -= BlockUnit
	part.Snapshot.Root.Bytes += BlockUnit
	if validate() == nil {
		t.Fatal("unattributed usage inflated physical headroom")
	}
	part.Snapshot.Root.Bytes -= BlockUnit
	part.Snapshot.Volumes[1].Project = 10000
	if validate() == nil {
		t.Fatal("duplicate project accepted")
	}
}
