package declarativerelease

import (
	"fugue/internal/testkit"
	"os"
	"slices"
	"testing"
)

func TestQueueAndReadModelReleaseSourceOwnership(t *testing.T) {
	f, err := os.Open("../../deploy/releases/components.json")
	mustNoErr(t, err)
	defer f.Close()
	registry, err := DecodeRegistry(f)
	mustNoErr(t, err)
	for _, tc := range []struct {
		path string
		want []string
	}{
		{"internal/operationqueue/selection.go", []string{"controller"}},
		{"internal/operationqueue/topology/activation.go", []string{"api", "controller"}},
		{"internal/operationview/repository.go", []string{"api"}},
		{"internal/operationview/contract/contract.go", []string{"api", "controller", "ssh-control"}},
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
		slices.Sort(got)
		testkit.Checkf(t, slices.Equal(got, tc.want), "source owners for %s = %v, want %v", tc.path, got, tc.want)
	}
}
