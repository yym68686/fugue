package nodeinstaller

import (
	"encoding/json"
	"os/exec"
	"slices"
	"strings"
	"testing"

	sc "fugue/internal/storagecapacity"
)

func TestNodeStorageExecutorIsOptInAndUsesInventoryContract(t *testing.T) {
	script := Render("https://control.example", "", "")
	if strings.Contains(script, "__FUGUE_NODE_STORAGE_PYTHON__") || !strings.Contains(script, "storage-guard|storage-register|storage-cycle|storage-watch)") || !strings.Contains(script, "if [ -f /etc/fugue/node-storage-v2.json ]") {
		t.Fatal("storage activation is missing or automatic")
	}
	source := nodeStoragePython()
	if strings.Contains(source, "def inventory_projects(") || strings.Contains(source, "def submit(") {
		t.Fatal("pilot writer reached v2 updater")
	}
	cmd := exec.Command("python3", "-I", "-")
	cmd.Stdin = strings.NewReader(strings.Split(source, "if __name__ ==")[0] + `
import tempfile
identity=dict(runtime_id="runtime", cluster_id="cluster",node_name="node",node_uid="uid",node_epoch="epoch",
              pv_uuids=["physical"],vg_uuid="vg",lv_uuid="lv",filesystem_uuid="fs",device_number="253:4",
              driver_version="openebs-4.5.0",capabilities=CAPABILITIES)
state=dict(identity=identity,domain_id="domain",pool_id="pool",sequence=7,allocation_revision=3)
policy=dict(inode_limit=256)
payload={k:identity[k] for k in ("node_epoch","node_uid","vg_uuid","lv_uuid","filesystem_uuid")}
payload.update(pool_id="pool",domain_id="domain",volume_id="vol_1_af",generation="1",project_id="10001",grant_revision="2",
               pvc_uid="00000000-0000-0000-0000-000000000001",inode_limit="256",target_bytes="8192",confirmed_bytes="4096")
assert validate_command(state,payload,policy)==(10001,2,4096,8192)
for key,value in [("node_epoch","previous"),("target_bytes","0"),("inode_limit","0"),("project_id","0"),("pvc_uid","../foreign"),("target_bytes","8193")]:
    try: validate_command(state,dict(payload,**{key:value}),policy)
    except ValueError: continue
    raise AssertionError(key)
with tempfile.TemporaryDirectory() as root:
    record=Path(root)/"state.json"
    persist(record,state)
    assert json.loads(record.read_text())==state
obs=dict(node_uid="uid",filesystem_uuid="fs",vg_uuid="vg",observed_at="2026-12-19T11:23:45.6789Z",filesystem_bytes=268435456,
         available_bytes=134217728,total_inodes=4096,free_inodes=3500,vg_bytes=536870912,vg_free_bytes=268435456,
         extent_bytes=4194304,elastic_device_bytes=268435456,inventory_complete=True,quota_enforced=True,thick_verified=True,
         volumes=[dict(kind="project_blocks",pvc_uid=payload["pvc_uid"],project_id=10001,used_bytes=4096,inodes_used=1,
                       allocated_bytes=0,backend_id="fs:10001:1",limit_bytes=8192,inode_limit=256)])
print(json.dumps(next(shards(state,obs,{payload["pvc_uid"]:2},[]))))
`)
	raw, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("executor: %s: %v", raw, err)
	}
	var part sc.InventoryPart
	if err = json.Unmarshal(raw, &part); err != nil {
		t.Fatal(err)
	}
	if err = part.Validate(part.Snapshot.At); err != nil {
		t.Fatalf("python shard incompatible: %v", err)
	}
	if !part.Device.Supports(sc.Disabled("runtime")) {
		t.Fatal("driver capability mismatch")
	}
}

func TestRootProfileRequiresExplicitApprovalAndNeverFreezesRoot(t *testing.T) {
	cmd := exec.Command("python3", "-I", "-")
	cmd.Stdin = strings.NewReader(strings.Split(nodeStoragePython(), "if __name__ ==")[0] + `
with tempfile.TemporaryDirectory() as root:
    STATE = Path(root)
    CONFIG = STATE / "node-storage.json"
    PRODUCT_UUID = STATE / "firmware"
    PRODUCT_UUID.write_text("01234567-89AB-CDEF-0123-456789ABCDEF\n")
    trusted = lambda path, *args: path
    profile = dict(inode_limit=512, node_epoch="a"*20, driver_version="openebs-4.5.0",
                   boot_guard_verified=True, physical_backing_attested=True, user_namespaces_verified=True,
                   directory_driver_verified=True, pod_fence_verified=True, exclusive_project_ids_verified=True)
    r = dict(system_uuid_sha256=host_identity(), directory_inode=30, host_reserve_bytes=11<<30,
             budget_bytes=1<<30, inode_limit=512, legacy_image_inode=0, legacy_image_bytes=0)
    profile.update(root_directory=r)
    CONFIG.write_text(json.dumps(profile))
    assert control_mount(read_policy()) == Path("/")
    assert read_policy()["_eager_allocation"]
    require_storage_options(read_policy(), ["rw", "prjquota", "nodelalloc"])
    for bad in (["rw", "prjquota"], ["rw", "prjquota", "delalloc", "nodelalloc"]):
        try: require_storage_options(read_policy(), bad)
        except ValueError: continue
        raise AssertionError(bad)
    for change in [dict(root_directory=None),dict(account_v3=True),dict(vg_name=VG_NAME),dict(dedicated_v2=True),
                   dict(pod_fence_verified=False),dict(exclusive_project_ids_verified=False),
                   dict(user_namespaces_verified=False),dict(inode_limit=513),
                   dict(root_directory=dict(r,legacy_image_bytes=1)),dict(root_directory=dict(r,system_uuid_sha256="0"*64))]:
        CONFIG.write_text(json.dumps(dict(profile, **change)))
        try: read_policy()
        except ValueError: continue
        raise AssertionError(change)
    share = dict(max_volumes=4, volume_limit_bytes=10<<30, protected_project_id=10000, protected_bytes=1<<30)
    shared = dict(r, budget_bytes=2<<30, sharing=share)
    root_policy(dict(profile,root_directory=shared))
    root_limits(shared, {10000:1<<30, 10001:512<<20, 10002:512<<20})
    for grants in ({10000:4096, 10001:(1<<30)+4096}, {10001:(1<<30)+4096},
                   {10000:(1<<30)+4096}, {10001:0}, {9999:4096},
                   {i:4096 for i in range(10000,10005)}):
        try: root_limits(shared, grants)
        except ValueError: continue
        raise AssertionError(grants)
    for changes in (dict(max_volumes=65),dict(max_volumes=True),dict(volume_limit_bytes=7),
                    dict(protected_bytes=0),dict(protected_project_id=0),dict(protected_bytes=2<<30)):
        try: root_policy(dict(profile, root_directory=dict(shared, sharing=dict(share, **changes))))
        except ValueError: continue
        raise AssertionError(changes)
    WATCH_PROOF=STATE / "watch.json"
    service = dict(capabilities=[ROOT_PROJECT, ROOT_SHARED], root_directory=shared)
    def manager(*args):
        assert args == ("systemctl", "show", "fugue-node-storage-guard.service", "-p", "MainPID", "--value")
        return "57"
    run = manager
    digest=hashlib.sha256(canonical(service)).hexdigest()
    for pid, key in [(56, digest), (57, "wrong")]:
        persist(WATCH_PROOF, dict(pid=pid, digest=key))
        try: require_shared_watch(service)
        except ValueError: continue
        raise AssertionError("stale supervisor")
    persist(WATCH_PROOF, dict(pid=57, digest=digest))
    require_shared_watch(service)
    actions=[]
    freeze_pods=lambda:actions.append("pods")
    fcntl.ioctl=lambda *args:actions.append("ioctl")
    fd=os.open("/",os.O_RDONLY)
    try:
        fence(fd, "same device fallback")
        fence(fd, "explicit", host=True)
    finally:
        os.close(fd)
    assert actions==["pods","pods"] and (STATE/"fenced").exists()
`)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("root profile: %s %v", out, err)
	}
}

func TestRootExpansionAfterRejectedInventory(t *testing.T) {
	cmd := exec.Command("python3", "-I", "-")
	cmd.Stdin = strings.NewReader(strings.Split(nodeStoragePython(), "if __name__ ==")[0] + `
from unittest.mock import Mock
with tempfile.TemporaryDirectory() as tmp:
    STATE = Path(tmp)
    CONFIG, WATCH_PROOF = STATE / "config", STATE / "watch"
    trusted = lambda p, *args: p
    share = dict(max_volumes=4, protected_project_id=10000, protected_bytes=1<<30, volume_limit_bytes=10<<30)
    r = dict(budget_bytes=2<<30, sharing=share)
    change = dict(previous_budget_bytes=2<<30, previous_max_volumes=4, budget_bytes=3<<30, max_volumes=6)
    target = dict(r, budget_bytes=3<<30, sharing=dict(share, max_volumes=6))
    def profile(root):
        return dict(root_directory=root, capabilities=[ROOT_PROJECT, ROOT_SHARED])
    before, after = profile(r), profile(target)
    persist(CONFIG,before)
    persist(STATE/"node.json",dict(identity=before, sequence=41, pool_id="pool",domain_id="domain"))
    persist(STATE/"project-10000.json",dict(complete=True))
    def witness(identity):
        persist(WATCH_PROOF,dict(pid=15,digest=hashlib.sha256(canonical(identity)).hexdigest()))
    witness(before)
    run = lambda *args:"15"
    read_policy = lambda:json.loads(CONFIG.read_text())
    check_root_projects = lambda *args:({10000:4096},4096,1)
    check_root_growth, check_pod_group, root_policy = Mock(),Mock(),Mock()
    inventory = Mock()
    media = lambda p:("dev",p,{})
    timer, agent, guard = "fugue-node-storage.timer", "k3s-agent.service", "fugue-node-storage-guard.service"
    actions = []
    def unit(*args):
        if args==("show",agent,"-p","KillMode","--value"):return "process"
        if args==("show",timer,"-p","ActiveState","--value"):return "active"
        # During verifying the API rejects old enrollment. A dead oneshot
        # remains failed until the next cycle, including while its timer is off.
        if args==("show","fugue-node-storage.service","-p","ActiveState","--value"):return "failed"
        if args==("is-active",agent):return "active"
        if args==("restart",guard,agent):
            assert read_policy()==after and journal(after)["sequence"]==41
            witness(after)
        actions.append(args)
    expand_root(before,change,True)
    assert not actions and read_policy()==before
    # A live cycle still owns the journal even if the service manager
    # has already recorded a failure. Advance only the timeout clock.
    with storage_cycle_lock():
        clock=time.monotonic
        time.monotonic=Mock(side_effect=[0,61])
        try:
            expand_root(before,change,False)
        except BlockingIOError:
            pass
        else:
            raise AssertionError("expanded while a cycle owned the journal")
        finally:
            time.monotonic=clock
    assert actions==[("stop",timer),("start",timer)]
    assert read_policy()==before and journal(before)["sequence"]==41
    actions.clear()
    expand_root(before,change,False)
    assert actions==[("stop",timer),("restart",guard,agent),("start",timer)]
    assert journal(after)["sequence"]==41 and read_policy()==after
    require_shared_watch(after)
    # A replay after the journal has advanced finishes the config swap.
    persist(CONFIG,before)
    actions.clear()
    expand_root(before,change,False)
    assert actions==[("stop",timer),("start",timer)] and read_policy()==after
    assert inventory.call_count==1
`)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("expansion after old inventory was rejected: %s %v", out, err)
	}
}

func TestAccountAllocationProofSurvivesUpgrade(t *testing.T) {
	// Run the same Python the installer emits against synthetic journals.
	// The test never opens a host device or touches the real profile.
	source := strings.Split(nodeStoragePython(), "if __name__ ==")[0]
	cmd := exec.Command("python3", "-I", "-")
	cmd.Stdin = strings.NewReader(source + `
with tempfile.TemporaryDirectory() as root:
    base = Path(root)
    CONFIG, STATE = base / "policy.json", base / "journal"
    trusted = lambda path, *args: path
    profile = dict(vg_name=VG_NAME, driver_version="openebs-4.5.0", dedicated_v2=True,
                   boot_guard_verified=True, user_namespaces_verified=True,
                   physical_backing_attested=True, inode_limit=4096, node_epoch="x"*24)
    CONFIG.write_text(json.dumps(profile))
    normal = ["rw","prjquota"]
    require_storage_options(read_policy(),normal)
    profile.update(account_v3=True,directory_driver_verified=True,_eager_allocation=False)
    CONFIG.write_text(json.dumps(profile))
    def verify_mount():
        policy=read_policy()
        require_storage_options(policy,normal+["nodelalloc"])
        for bad in (normal,normal+["delalloc"],["ro","prjquota","nodelalloc"],
                    normal+["delalloc","nodelalloc"],["rw","nodelalloc"]):
            try: require_storage_options(policy,bad)
            except ValueError: continue
            raise AssertionError(bad)
    verify_mount()
    STATE.mkdir()
    journal=STATE/"node.json"
    old=[*CAPABILITIES,ACCOUNT_TASK]
    journal.write_text(json.dumps(dict(identity=dict(capabilities=old))))
    require_storage_options(read_policy(),normal)
    assert not read_policy()["_eager_allocation"]
    journal.write_text(json.dumps(dict(identity=dict(capabilities=sorted(old+[EAGER_ALLOCATION])))))
    verify_mount()
    print(json.dumps(sorted(old+[EAGER_ALLOCATION])))
`)
	raw, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("mount proof: %s %v", raw, err)
	}
	var caps []string
	if err = json.Unmarshal(raw, &caps); err != nil {
		t.Fatal(err)
	}
	policy := sc.Disabled("fixture")
	policy.Contract, policy.DefaultMode = sc.AccountContract, sc.AccountContract
	device := sc.Device{Driver: sc.NodeDriver, Runtime: policy.Runtime, Capabilities: caps}
	if !device.Supports(policy) {
		t.Fatal("new node proof did not match the server")
	}
	device.Capabilities = slices.DeleteFunc(caps, func(s string) bool { return s == sc.EagerAllocation })
	if !device.AccountOnly() || device.Supports(policy) {
		t.Fatal("older account device offered to a new order")
	}
}
