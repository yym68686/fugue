package platformproducer

import (
	"reflect"
	"testing"
)

func TestFleetMaintenancePreservesOtherPolicy(t *testing.T) {
	quota := map[string]any{"edge_id": "third", "reason": "quota_exhausted", "recovery": map[string]any{"success_threshold": 4}}
	source := map[string]any{"offline_edges": []any{quota}, "generation": "previous", "minimum_healthy_edges": 2}
	next, err := MaintenanceDNS(source, "exclude", "first", "group", "192.0.2.1", "revision")
	if err != nil {
		t.Fatal(err)
	}
	if rows := next["offline_edges"].([]any); len(rows) != 2 || !reflect.DeepEqual(rows[1], quota) {
		t.Fatal("unrelated hold lost or changed")
	}
	back, err := MaintenanceDNS(next, "restore", "first", "group", "192.0.2.1", "revision2")
	if err != nil {
		t.Fatal(err)
	}
	back["generation"] = "previous"
	if !reflect.DeepEqual(back, source) {
		t.Fatal("restore changed predecessor policy")
	}
	for _, action := range []string{"exclude", "restore"} {
		if _, err := MaintenanceDNS(next, action, "third", "group", "192.0.2.1", "revision2"); err == nil {
			t.Fatal("accepted a protected hold")
		}
		if _, err := MaintenanceDNS(next, action, "first", "group", "192.0.2.2", "revision2"); err == nil {
			t.Fatal("accepted wrong endpoint")
		}
	}
	source = map[string]any{"offline_edges": []any{map[string]any{"edge_id": "first", "edge_group_id": "group", "public_ipv4": "192.0.2.1", "reason": "maintenance", "recovery": map[string]any{}}}}
	if _, err := MaintenanceDNS(source, "restore", "first", "group", "192.0.2.1", "revision2"); err == nil {
		t.Fatal("removed recovery rules")
	}
}
