package declarativerelease

import (
	"fugue/internal/testkit"
	"os"
	"slices"
	"testing"
)

func TestLocalPVHostReleaseSourceOwnership(t *testing.T) {
	f := testkit.Must(os.Open("../../deploy/releases/components.json"))(t)
	defer f.Close()
	registry := testkit.Must(DecodeRegistry(f))(t)
	for _, tc := range []struct {
		path string
		want []string
	}{
		{"internal/localpvsafety/host/localpv_unit.go", []string{"api"}},
		{"internal/localpvsafety/host/localpv_unit.py", []string{"api"}},
		{"internal/localpvsafety/inventory/scheduler.go", []string{"api", "controller"}},
		{"internal/store/localpv_inventory_tasks.go", []string{"api", "controller", "ssh-control"}},
		{"internal/localpvsafety/host/test_localpv_unit.py", nil},
		{"internal/localpvsafety/hostcontract/prepare_test.go", nil},
		{"scripts/prepare_fugue_lvm_localpv_node.sh", nil},
	} {
		var got []string
		for _, component := range registry.Components {
			for _, root := range component.SourceRoots {
				if pathMatchesRoot(tc.path, root) {
					got = append(got, component.ID)
					break
				}
			}
		}
		testkit.Checkf(t, slices.Equal(got, tc.want), "source owners for %s = %v, want %v", tc.path, got, tc.want)
	}
}
