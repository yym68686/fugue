package declarativerelease

import (
	"fugue/internal/testkit"
	"os"
	"slices"
	"testing"
)

func TestBuildAdmissionReleaseSourceOwnership(t *testing.T) {
	f, err := os.Open("../../deploy/releases/components.json")
	mustNoErr(t, err)
	defer f.Close()
	registry, err := DecodeRegistry(f)
	mustNoErr(t, err)
	cases := []struct {
		path string
		want []string
	}{
		{"internal/buildadmission/placement.go", []string{"controller"}},
		{"internal/buildadmission/contract/checkpoints.go", []string{"api", "controller", "ssh-control"}},
		{"internal/store/builder_admission_checkpoint.go", []string{"api", "controller", "ssh-control"}},
	}
	for _, tc := range cases {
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
