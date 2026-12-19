package fuguechart_test

import (
	"strings"
	"testing"
)

func TestStorageCapacityPilotIsOptInAndPreservesExistingClasses(t *testing.T) {
	normal := helmTemplate(t)
	pilot := helmTemplate(t, "-f", "examples/storage-capacity-pilot.yaml")
	for _, name := range []string{"fugue-workspace-rwo", "fugue-local-rwo", "fugue-postgres-rwo"} {
		found := false
		for _, doc := range strings.Split(normal, "\n---\n") {
			if strings.Contains(doc, "kind: StorageClass") && strings.Contains(doc, name) {
				found = true
				if !strings.Contains(pilot, doc) {
					t.Fatalf("pilot changed existing class %s", name)
				}
			}
		}
		if !found {
			t.Fatalf("missing baseline class %s", name)
		}
	}
	for _, name := range []string{"fugue-elastic-ext4-v1", "fugue-reserved-lvm-v1"} {
		if strings.Contains(normal, name) {
			t.Fatalf("enrolled %s by default", name)
		}
		found := false
		for _, doc := range strings.Split(pilot, "\n---\n") {
			if !strings.Contains(doc, "kind: StorageClass") || !strings.Contains(doc, name) {
				continue
			}
			found = true
			for _, required := range []string{"reclaimPolicy: Retain", "volumeBindingMode: WaitForFirstConsumer"} {
				if !strings.Contains(doc, required) {
					t.Fatalf("%s missing %s", name, required)
				}
			}
			if strings.Contains(name, "ext4") && (!strings.Contains(doc, "EXT4Quota") || !strings.Contains(doc, `hardLimitGrace: "0%"`) || !strings.Contains(doc, "/var/lib/fugue/pools/elastic/volumes")) {
				t.Fatal("project quota configuration missing")
			}
			if strings.Contains(name, "lvm") && !strings.Contains(doc, `thinProvision: "no"`) {
				t.Fatal("thick provisioning required")
			}
		}
		if !found {
			t.Fatalf("pilot missing %s", name)
		}
	}
}
