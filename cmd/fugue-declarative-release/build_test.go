package main

import (
	"fugue/internal/declarativerelease"
	"fugue/internal/testkit"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestCandidateHasNoPublishAccessAndBindsPlanAndRevision(t *testing.T) {
	release := declarativerelease.PlanRelease{Artifact: declarativerelease.Artifact{Repository: "ghcr.io/example/fugue-api", Dockerfile: "Dockerfile.api", Context: ".", BuildPackage: "./cmd/fugue-api"}}
	sha := strings.Repeat("a", 40)
	plan := declarativerelease.Plan{HeadSHA: sha, PlanDigest: "sha256:" + strings.Repeat("b", 64)}
	arguments := buildArguments(release, plan, "/tmp/candidate")
	got := strings.Join(arguments, " ")
	testkit.ContainsAll(t, got, "buildx build", "--platform linux/amd64", "--file Dockerfile.api", "--label org.opencontainers.image.revision="+sha, "--tag ghcr.io/example/fugue-api:"+sha, "--metadata-file /tmp/candidate/build.json", "--label dev.fugue.release.plan="+plan.PlanDigest, "--output type=oci,tar=false,dest=/tmp/candidate/image .", "--provenance=mode=min")
	testkit.NotContainsAny(t, got, "--build-arg", "--load", "--push", "--cache-to")
}

func TestImmutableTagPreflightIsAbsentOrFullyVerified(t *testing.T) {
	image := "ghcr.io/example/fugue-api:" + strings.Repeat("a", 40)
	if existing, err := decodeTagPreflight([]byte(`{"exists":false,"image":"`+image+`"}`), image); err != nil || existing != nil {
		t.Fatalf("valid missing-tag receipt: existing=%+v err=%v", existing, err)
	}
	digest := "sha256:" + strings.Repeat("b", 64)
	verified := `{"blob_count":4,"config_digest":"sha256:` + strings.Repeat("c", 64) + `","image":"ghcr.io/example/fugue-api@` + digest + `","index_digest":"` + digest + `","layer_get_probe_count":3,"manifest_digest":"sha256:` + strings.Repeat("d", 64) + `","oci_revision":"` + strings.Repeat("a", 40) + `","platform":"linux/amd64","request_count":12,"total_layer_bytes":4096,"verification":"registry_manifest_config_and_layer_get"}`
	if existing, err := decodeTagPreflight([]byte(verified), image); err != nil || existing == nil || existing.Image != "ghcr.io/example/fugue-api@"+digest {
		t.Fatalf("valid existing-tag receipt: existing=%+v err=%v", existing, err)
	}
	for _, invalid := range []string{`{"exists":true,"image":"` + image + `"}`, `{"exists":false,"image":"other"}`, `{"exists":false,"image":"` + image + `","extra":true}`, strings.Replace(verified, "registry_manifest_config_and_layer_get", "registry_manifest_config_get", 1), strings.Replace(verified, `"layer_get_probe_count":3`, `"layer_get_probe_count":0`, 1)} {
		testkit.WantErrf(t, testkit.Err(decodeTagPreflight([]byte(invalid), image)), "invalid tag receipt was accepted: %s", invalid)
	}
}

func TestBuildMetadataRequiresCanonicalDigest(t *testing.T) {
	digest := "sha256:" + strings.Repeat("b", 64)
	got, err := topDigestFromBuildMetadata([]byte(`{"containerimage.digest":"` + digest + `"}`))
	testkit.Requiref(t, !(err != nil || got != digest), "parse build metadata: got=%q err=%v", got, err)
	for _, invalid := range []string{`{}`, `{"containerimage.digest":"sha256:short"}`, `{"containerimage.digest":"sha256:` + strings.Repeat("B", 64) + `"}`} {
		testkit.WantErrf(t, testkit.Err(topDigestFromBuildMetadata([]byte(invalid))), "invalid build metadata was accepted: %s", invalid)
	}
}

// Exercise BuildKit's real OCI layout, including its attestation, without
// needing registry credentials, release declarations, or a live deployment.
func TestCandidateRoundTrip(t *testing.T) {
	if os.Getenv("FUGUE_TEST_OCI_CANDIDATE") != "1" {
		t.Skip("set FUGUE_TEST_OCI_CANDIDATE=1 on a disposable Buildx runner")
	}
	dir := t.TempDir()
	server := httptest.NewServer(registry.New())
	defer server.Close()
	repo := strings.TrimPrefix(server.URL, "http://") + "/fixture"
	plan := declarativerelease.Plan{HeadSHA: strings.Repeat("a", 40), PlanDigest: "sha256:" + strings.Repeat("b", 64)}
	release := declarativerelease.PlanRelease{Artifact: declarativerelease.Artifact{Repository: repo, Dockerfile: filepath.Join(dir, "Dockerfile"), Context: dir}}
	testkit.NoErr(t, os.WriteFile(release.Artifact.Dockerfile, []byte("FROM scratch\nCOPY note /note\n"), 0600))
	testkit.NoErr(t, os.WriteFile(filepath.Join(dir, "note"), []byte("fixture"), 0600))
	out := t.TempDir()
	if log, err := exec.Command("docker", buildArguments(release, plan, out)...).CombinedOutput(); err != nil {
		t.Fatalf("export OCI candidate: %v, %s", err, log)
	}
	index, digest, err := loadCandidate(out, plan, repo)
	testkit.NoErr(t, err)
	for _, change := range []string{"revision", "plan", "repository"} {
		bad := plan
		target := repo
		switch change {
		case "revision":
			bad.HeadSHA = strings.Repeat("c", 40)
		case "plan":
			bad.PlanDigest = "sha256:" + strings.Repeat("d", 64)
		case "repository":
			target += "-wrong"
		}
		if _, _, err := loadCandidate(out, bad, target); err == nil {
			t.Fatalf("accepted changed %s", change)
		}
	}
	ref, err := name.NewTag(repo+":"+plan.HeadSHA, name.StrictValidation)
	testkit.NoErr(t, err)
	testkit.NoErr(t, remote.WriteIndex(ref, index))
	published, err := remote.Get(ref)
	testkit.NoErr(t, err)
	if published.Digest.String() != digest {
		t.Fatalf("published %s, built %s", published.Digest, digest)
	}
	manifest, err := index.IndexManifest()
	testkit.NoErr(t, err)
	image, err := index.Image(manifest.Manifests[0].Digest)
	testkit.NoErr(t, err)
	doc, err := image.Manifest()
	testkit.NoErr(t, err)
	for _, blob := range []string{doc.Layers[0].Digest.Hex, doc.Config.Digest.Hex, manifest.Manifests[0].Digest.Hex, strings.TrimPrefix(digest, "sha256:")} {
		path := filepath.Join(out, "image", "blobs", "sha256", blob)
		data := testkit.Must(os.ReadFile(path))(t)
		// The OCI exporter makes blobs read-only. Replace only this temporary copy.
		testkit.NoErr(t, os.Remove(path))
		testkit.NoErr(t, os.WriteFile(path, append(data, ' '), 0600))
		if _, _, err := loadCandidate(out, plan, repo); err == nil {
			t.Fatalf("accepted altered OCI blob %s", blob)
		}
		testkit.NoErr(t, os.WriteFile(path, data, 0600))
	}
	t.Logf("OCI round trip preserved %s", digest)
}
