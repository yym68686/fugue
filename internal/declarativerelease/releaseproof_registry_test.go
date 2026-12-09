package declarativerelease

import (
	"fugue/internal/testkit"
	"os"
	"reflect"
	"testing"
)

func TestSharedReleaseProofSelectsBothRuntimeObservers(t *testing.T) {
	f := testkit.Must(os.Open("../../deploy/releases/components.json"))(t)
	defer f.Close()
	r := testkit.Must(DecodeRegistry(f))(t)
	p := testkit.Must(BuildPlan(r, testSHA1, testSHA2, []string{"internal/releaseproof/readiness.go", "deploy/releases/api/intent.json", "deploy/releases/controller/intent.json"}))(t)
	var got []string
	for _, release := range p.Releases {
		testkit.Requiref(t, reflect.DeepEqual(release.ChangedPaths, []string{"internal/releaseproof/readiness.go"}), "shared readiness gate missing from %s lane: %v", release.ComponentID, release.ChangedPaths)
		got = append(got, release.ComponentID)
	}
	testkit.Requiref(t, reflect.DeepEqual(got, []string{"api", "controller"}), "readiness gate change must rebuild both observers only: %v", got)
}
