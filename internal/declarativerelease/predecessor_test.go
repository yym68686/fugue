package declarativerelease

import (
	"strings"
	"testing"
)

func TestReadOnlyPredecessorCheckDoesNotTreatRetryAsOwnership(t *testing.T) {
	sha, other := strings.Repeat("c", 40), strings.Repeat("b", 40)
	digest := "sha256:" + strings.Repeat("a", 64)
	r := PlanRelease{ExpectedPreviousPresent: true, ExpectedPreviousConfigSHA: sha, ExpectedPreviousManifestSHA: sha,
		ExpectedPreviousOCIRevision: sha, ExpectedPreviousImageDigest: digest, Artifact: Artifact{Repository: "registry.invalid/service"}, Workload: Workload{Kind: "Deployment", FieldManager: "owner"}}
	o := Observation{Present: true, UID: "workload", ResourceVersion: "12", Generation: 2, ImageRef: r.Artifact.Repository + "@" + digest, ConfigSHA: sha, ManifestSHA: sha, OCIRevision: sha, TemplateDigest: digest, FieldManagers: []string{"owner"}}
	check := func(want bool) {
		t.Helper()
		if err := o.CheckPredecessor(r); (err == nil) != want {
			t.Fatalf("want admitted=%t, error=%v", want, err)
		}
	}
	check(true)
	o.ConfigSHA, o.ManifestSHA, o.OCIRevision = other, other, other
	check(false)
	r.RetrySameLKG = true
	check(true)
	o.FieldManagers = []string{"another-owner"}
	check(false)
	o.FieldManagers = []string{"owner"}
	o.ImageRef = "registry.invalid/foreign@" + digest
	check(false)
	o.ImageRef = r.Artifact.Repository + "@" + digest
	o.ConfigSHA = sha
	check(false)
	r.RetrySameLKG, r.SupersedesFailedConfigSHA = false, other
	check(true)
	o = Observation{}
	check(false)
	r.ExpectedPreviousPresent = false
	check(true)
}
