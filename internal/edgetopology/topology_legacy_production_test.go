package edgetopology

import (
	"encoding/json"
	"os"
	"testing"
)

func TestProductionTopologyRetainsLegacyAuthorityBindings(t *testing.T) {
	file, err := os.Open("../../deploy/edge/topology.json")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	intent, err := Decode(file)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile("../../deploy/releases/edge-groups.json")
	if err != nil {
		t.Fatal(err)
	}
	var registry struct {
		Groups []struct {
			GroupID string `json:"groupId"`
		} `json:"groups"`
	}
	if err := json.Unmarshal(raw, &registry); err != nil {
		t.Fatal(err)
	}
	configured := make(map[string]struct{}, len(intent.Cells))
	for _, cell := range intent.Cells {
		configured[cell.LegacyGroupID] = struct{}{}
	}
	if len(configured) != len(registry.Groups) {
		t.Fatalf("topology and serving registry differ: cells=%d groups=%d", len(configured), len(registry.Groups))
	}
	for _, group := range registry.Groups {
		if _, ok := configured[group.GroupID]; !ok {
			t.Fatalf("serving group %q has no shadow authority cell", group.GroupID)
		}
	}
}
