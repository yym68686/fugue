package declarativerelease

import (
	"fugue/internal/testkit"
	"os"
	"slices"
	"testing"
)

func TestOperationCancellationReleaseSourceOwnership(t *testing.T) {
	f := testkit.Must(os.Open("../../deploy/releases/components.json"))(t)
	defer f.Close()
	registry := testkit.Must(DecodeRegistry(f))(t)
	var got []string
	for _, component := range registry.Components {
		for _, root := range component.SourceRoots {
			if pathMatchesRoot("internal/operationcancel/cancel.go", root) {
				got = append(got, component.ID)
				break
			}
		}
	}
	slices.Sort(got)
	want := []string{"api", "controller", "ssh-control"}
	testkit.Requiref(t, slices.Equal(got, want), "operation cancellation source owners = %v, want %v", got, want)
}
