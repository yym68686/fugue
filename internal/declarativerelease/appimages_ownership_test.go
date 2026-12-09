package declarativerelease

import (
	"fugue/internal/testkit"
	"os"
	"slices"
	"testing"
)

func TestApplicationImageReleaseSourceOwnership(t *testing.T) {
	f := testkit.Must(os.Open("../../deploy/releases/components.json"))(t)
	defer f.Close()
	registry := testkit.Must(DecodeRegistry(f))(t)
	for _, path := range []string{"internal/appimages/remote_registry.go", "internal/appimages/usage_snapshots.go", "internal/appimages/distributed_evidence.go"} {
		var got []string
		for _, component := range registry.Components {
			if slices.ContainsFunc(component.SourceRoots, func(root string) bool {
				return pathMatchesRoot(path, root)
			}) {
				got = append(got, component.ID)
			}
		}
		slices.Sort(got)
		if want := []string{"api", "controller"}; !slices.Equal(got, want) {
			t.Errorf("source owners for %s = %v, want %v", path, got, want)
		}
	}
}
