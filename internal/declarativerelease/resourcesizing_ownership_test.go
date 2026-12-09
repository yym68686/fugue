package declarativerelease

import (
	"fugue/internal/testkit"
	"os"
	"slices"
	"testing"
)

func TestResourceSizingReleaseSourceOwnership(t *testing.T) {
	f, err := os.Open("../../deploy/releases/components.json")
	mustNoErr(t, err)
	defer f.Close()
	registry, err := DecodeRegistry(f)
	mustNoErr(t, err)
	for _, tc := range []struct {
		path string
		want []string
	}{
		{"internal/resourcesizing/recommendation.go", []string{"api"}},
		{"internal/resourcesizing/periodic.go", []string{"api"}},
		{"internal/store/resource_sizing.go", []string{"api", "controller", "ssh-control"}},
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
