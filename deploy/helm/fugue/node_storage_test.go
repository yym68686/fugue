package fuguechart_test

import (
	"strings"
	"testing"
)

func TestRootPilotRestrictsTopologyAndOnlyPublishesDirectoryClass(t *testing.T) {
	out := helmTemplate(t, "-f", "examples/node-storage.yaml", "--set", "nodeStorage.rootPilotNodeName=worker-a")
	for _, scope := range []string{"name: fugue-elastic-ext4-v2", "key: kubernetes.io/hostname", `values: ["worker-a"]`,
		"fugue-node-storage-claims", "fugue-node-storage-consumers", "has(object.spec.hostUsers)", "SYS_RESOURCE"} {
		if !strings.Contains(out, scope) {
			t.Fatalf("missing guard %s", scope)
		}
	}
	for _, class := range []string{"name: fugue-reserved-lvm-v2", "name: fugue-account-ext4-v3"} {
		if strings.Contains(out, class) {
			t.Fatalf("unexpected class %s", class)
		}
	}
}

func TestNodeStorageClassesHaveOneQuotaWriter(t *testing.T) {
	normal := helmTemplate(t)
	enabled := helmTemplate(t, "-f", "examples/node-storage.yaml")
	for _, name := range []string{"fugue-elastic-ext4-v2", "fugue-reserved-lvm-v2"} {
		if strings.Contains(normal, name) {
			t.Fatalf("unexpected V2 class by default: %s", name)
		}
		count := 0
		for _, doc := range strings.Split(enabled, "\n---\n") {
			if !strings.Contains(doc, "kind: StorageClass") || !strings.Contains(doc, "name: "+name) {
				continue
			}
			count++
			for _, required := range []string{"volumeBindingMode: WaitForFirstConsumer", "reclaimPolicy: Retain", "allowVolumeExpansion: false"} {
				if !strings.Contains(doc, required) {
					t.Fatalf("%s missing %s", name, required)
				}
			}
			if strings.Contains(doc, "is-default-class") || strings.Contains(doc, "EXT4Quota") {
				t.Fatal("automatic selection or competing quota authority")
			}
			if strings.Contains(name, "elastic") && !strings.Contains(doc, "/var/lib/fugue/pools/shared-v2/volumes") {
				t.Fatal("shared path must be dedicated")
			}
			if strings.Contains(name, "reserved") && (!strings.Contains(doc, `thinProvision: "no"`) || !strings.Contains(doc, `volgroup: "fugue_shared_v2"`)) {
				t.Fatal("missing thick backing")
			}
		}
		if count != 1 {
			t.Fatalf("expected one %s class, got %d", name, count)
		}
	}
	for _, guard := range []string{"fugue-node-storage-claims", "fugue-node-storage-consumers", "validationActions: [Deny]", "SYS_RESOURCE"} {
		if !strings.Contains(enabled, guard) {
			t.Fatalf("admission policy missing %s", guard)
		}
	}
}
