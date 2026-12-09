package imagecachegraph

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestOrphanBlobGrantFitsCompleteTaskClaimBound(t *testing.T) {
	blobs := make([]model.ImageCachePruneBlobCandidate, 1500)
	for i := range blobs {
		blobs[i].Digest = fmt.Sprintf("sha256:%064x", i)
	}
	for _, padding := range []int{0, 48 * 1024, 60*1024 - 100} {
		t.Run(fmt.Sprint(padding), func(t *testing.T) {
			payload := map[string]string{"targets_json": strings.Repeat("x", padding), "dry_run": "false"}
			SetOrphanBlobGrant(payload, blobs)
			raw, err := json.Marshal(payload)
			testkit.Requiref(t, !(err != nil || len(raw)+2*len(payload) > 60*1024), "task exceeds safe claim budget: bytes=%d err=%v", len(raw), err)
			var digests []string
			if err := json.Unmarshal([]byte(payload["unreferenced_blob_digests"]), &digests); err != nil || digests == nil {
				t.Fatalf("grant must remain an explicit array: %v %q", err, payload["unreferenced_blob_digests"])
			}
			testkit.Requiref(t, len(digests) < 1024, "entry count alone did not bound a 64 KiB task: %d", len(digests))
			testkit.Require(t, !(padding < 48*1024 && len(digests) == 0), "empty grant despite available budget")
		})
	}
}

func TestProtectManifestGraphPropagatesParentDisposition(t *testing.T) {
	t.Parallel()

	const (
		protectedChild = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		deletedChild   = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
		unknownChild   = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	)
	manifests := []model.ImageCacheManifest{
		{Repo: "fugue-apps/demo", Target: "protected-parent", Digest: "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd", ReferencedManifests: []string{protectedChild}},
		{Repo: "fugue-apps/demo", Target: protectedChild, Digest: protectedChild},
		{Repo: "fugue-apps/demo", Target: "deleted-parent", Digest: "sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee", ReferencedManifests: []string{deletedChild}},
		{Repo: "fugue-apps/demo", Target: deletedChild, Digest: deletedChild},
		{Repo: "fugue-apps/demo", Target: "unknown-parent", Digest: "sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", ReferencedManifests: []string{unknownChild}},
		{Repo: "fugue-apps/demo", Target: unknownChild, Digest: unknownChild},
	}
	candidates := []model.ImageCachePruneCandidate{
		{Repo: manifests[0].Repo, Target: manifests[0].Target, Digest: manifests[0].Digest, Protected: true, SkipReason: "current_workload"},
		{Repo: manifests[1].Repo, Target: manifests[1].Target, Digest: manifests[1].Digest, Reason: "missing_control_plane_image"},
		{Repo: manifests[2].Repo, Target: manifests[2].Target, Digest: manifests[2].Digest, Reason: "deleted_image_generation", MatchedImageIDs: []string{"img_deleted"}},
		{Repo: manifests[3].Repo, Target: manifests[3].Target, Digest: manifests[3].Digest, Reason: "missing_control_plane_image"},
		{Repo: manifests[4].Repo, Target: manifests[4].Target, Digest: manifests[4].Digest, Reason: "missing_control_plane_image"},
		{Repo: manifests[5].Repo, Target: manifests[5].Target, Digest: manifests[5].Digest, Reason: "missing_control_plane_image"},
	}

	got := ProtectManifestGraph(manifests, candidates)
	testkit.Requiref(t, !(!got[1].Protected || got[1].SkipReason != "referenced_by_protected_manifest"), "protected parent did not protect child: %+v", got[1])
	if got[3].Protected || got[3].Reason != "deleted_image_generation" || len(got[3].MatchedImageIDs) != 1 {
		t.Fatalf("authorized parent disposition did not reach child: %+v", got[3])
	}
	testkit.Requiref(t, !(!got[5].Protected || got[5].SkipReason != "referenced_by_quarantined_manifest"), "untracked parent did not quarantine child: %+v", got[5])
}

func TestProtectManifestGraphQuarantinesIndexWithoutChildEvidence(t *testing.T) {
	t.Parallel()

	manifests := []model.ImageCacheManifest{
		{
			Repo:      "fugue-apps/demo",
			Target:    "legacy-index",
			Digest:    "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
			MediaType: "application/vnd.oci.image.index.v1+json; charset=utf-8",
		},
		{
			Repo:      "fugue-apps/demo",
			Target:    "ordinary-manifest",
			Digest:    "sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
			MediaType: "application/vnd.oci.image.manifest.v1+json",
		},
		{
			Repo:   "fugue-apps/demo",
			Target: "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
			Digest: "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
		},
	}
	candidates := []model.ImageCachePruneCandidate{
		{Repo: manifests[0].Repo, Target: manifests[0].Target, Digest: manifests[0].Digest, Reason: "missing_control_plane_image"},
		{Repo: manifests[1].Repo, Target: manifests[1].Target, Digest: manifests[1].Digest, Reason: "deleted_image_generation"},
		{Repo: manifests[2].Repo, Target: manifests[2].Target, Digest: manifests[2].Digest, Reason: "missing_control_plane_image"},
	}

	got := ProtectManifestGraph(manifests, candidates)
	testkit.Requiref(t, !(!got[0].Protected || got[0].Reason != "" || got[0].SkipReason != "manifest_graph_evidence_missing"), "index without child evidence was not quarantined: %+v", got[0])
	testkit.Requiref(t, !(got[1].Protected || got[1].Reason != "deleted_image_generation"), "ordinary manifest was changed: %+v", got[1])
	testkit.Requiref(t, !(!got[2].Protected || got[2].SkipReason != "manifest_graph_evidence_missing"), "same-digest alias was not quarantined: %+v", got[2])
}

func TestOrderCandidatesParentsFirstBeforeApplyingTargetLimit(t *testing.T) {
	t.Parallel()

	const childDigest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	candidates := []model.ImageCachePruneCandidate{
		{
			Repo:               "fugue-apps/demo",
			Target:             childDigest,
			Digest:             childDigest,
			Reason:             "deleted_image_generation",
			PlannedDeleteBytes: 10 << 30,
		},
		{
			Repo:                "fugue-apps/demo",
			Target:              "deleted-parent",
			Digest:              "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
			Reason:              "deleted_image_generation",
			PlannedDeleteBytes:  1,
			ReferencedManifests: []string{childDigest},
		},
	}

	got := OrderCandidatesParentsFirst(candidates)
	testkit.Requiref(t, !(len(got) != 2 || got[0].Target != "deleted-parent" || got[1].Target != childDigest), "candidate order = %+v, want parent before larger child", got)
}

func TestSelectCandidatesKeepsImageAliasesTogether(t *testing.T) {
	t.Parallel()

	const digest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	candidates := []model.ImageCachePruneCandidate{
		{Repo: "fugue-apps/synthetic", Target: "git-deadbeef-build-operation", Digest: digest, Reason: "deleted_image_generation", PlannedDeleteBytes: 100},
		{Repo: "fugue-apps/synthetic", Target: digest, Digest: digest, Reason: "deleted_image_generation", PlannedDeleteBytes: 100},
		{Repo: "fugue-apps/other", Target: "git-cafebabe-build-operation", Digest: "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", Reason: "deleted_image_generation"},
	}

	got := SelectCandidatesWithGraphClosure(candidates, 1)
	testkit.Requiref(t, !(len(got) != 2 || got[0].Digest != digest || got[1].Digest != digest), "selected candidates split an image alias group: %+v", got)
}

func TestSelectCandidatesWithGraphClosureUsesSoftLimit(t *testing.T) {
	t.Parallel()

	const childDigest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	candidates := []model.ImageCachePruneCandidate{
		{
			Repo:                "fugue-apps/demo",
			Target:              "deleted-parent",
			Digest:              "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
			Reason:              "deleted_image_generation",
			ReferencedManifests: []string{childDigest},
		},
		{Repo: "fugue-apps/demo", Target: childDigest, Digest: childDigest, Reason: "deleted_image_generation"},
		{
			Repo:   "fugue-apps/demo",
			Target: "unrelated",
			Digest: "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
			Reason: "deleted_image_generation",
		},
	}

	got := SelectCandidatesWithGraphClosure(candidates, 1)
	testkit.Requiref(t, !(len(got) != 2 || got[0].Target != "deleted-parent" || got[1].Target != childDigest), "selected candidates = %+v, want complete parent graph despite limit", got)
}
