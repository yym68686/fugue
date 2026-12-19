package nodeinstaller

import (
	"encoding/json"
	"os/exec"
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
