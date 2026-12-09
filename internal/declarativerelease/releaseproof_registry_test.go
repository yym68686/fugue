package declarativerelease

import (
	"fugue/internal/testkit"
	"os"
	"reflect"
	"testing"
)

func TestSharedReleaseProofSelectsBothRuntimeObservers(t *testing.T) {
	f, err := os.Open("../../deploy/releases/components.json")
	mustNoErr(t, err)
	defer f.Close()
	r, err := DecodeRegistry(f)
	mustNoErr(t, err)
	p, err := BuildPlan(r, testSHA1, testSHA2, []string{"internal/releaseproof/readiness.go", "deploy/releases/api/intent.json", "deploy/releases/controller/intent.json"})
	mustNoErr(t, err)
	var got []string
	for _, release := range p.Releases {
		testkit.Requiref(t, reflect.DeepEqual(release.ChangedPaths, []string{"internal/releaseproof/readiness.go"}), "shared readiness gate missing from %s lane: %v", release.ComponentID, release.ChangedPaths)
		got = append(got, release.ComponentID)
	}
	testkit.Requiref(t, reflect.DeepEqual(got, []string{"api", "controller"}), "readiness gate change must rebuild both observers only: %v", got)
}
