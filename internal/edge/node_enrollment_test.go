package edge

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestPrivateEdgeEnrollmentCannotOverrideActivationOrRenewLease(t *testing.T) {
	now := time.Now().UTC()
	root := t.TempDir()
	activation := filepath.Join(root, "activation.json")
	intent := model.EdgeNodeEnrollment{ID: "enrollment-fixture", NodeID: "node-new", EdgeGroupID: "edge-group-fixture", AuthorityRecordDigest: "sha256:" + strings.Repeat("a", 64), Slot: "a", FenceSequence: 7, BundleVersion: "bundle-fixture.p9.r0", WorkerSourceSHA: strings.Repeat("b", 40), WorkerImageDigest: "sha256:" + strings.Repeat("c", 64), IssuedAt: now, ExpiresAt: now.Add(time.Minute)}
	s := &Service{Config: config.EdgeConfig{EdgeID: intent.NodeID, EdgeGroupID: intent.EdgeGroupID, EdgeSlot: "a"}, edgeEnrollment: &intent, RouteBundleSource: RouteBundleSourceConfig{URL: "http://edge-control-fixture.fugue-system.svc:8092/v1/edge/routes", CandidateURL: "http://edge-control-fixture.fugue-system.svc:8092/v1/edge/candidate-routes", TokenFile: filepath.Join(root, "token"), VerifierKeyringFile: filepath.Join(root, "verifier"), ActivationStateFile: activation}}
	selected, err := s.selectRouteBundleSource()
	testkit.Requiref(t, !(err != nil || selected.enrollment.ID == "" || selected.candidate || selected.expectedPublicationSequence != 9), "private preparation rejected: %+v %v", selected, err)
	if _, err = os.Stat(activation); !os.IsNotExist(err) {
		t.Fatal("reading enrollment created activation")
	}
	testkit.NoErr(t, s.validateRouteBundleSourceSelection(selected))
	second, err := s.selectRouteBundleSource()
	testkit.Require(t, !(err != nil || second != selected), "same enrollment yielded unstable route selection identity", err)
	testkit.NoErr(t, os.WriteFile(activation, []byte("corrupt"), 0600))
	if _, err = s.selectRouteBundleSource(); err == nil {
		t.Fatal("corrupt activation fell back to enrollment")
	}
	if err = s.validateRouteBundleSourceSelection(selected); err == nil {
		t.Fatal("activation race accepted")
	}
	testkit.NoErr(t, os.Remove(activation))
	s.edgeEnrollment.ExpiresAt = now.Add(-time.Second)
	if _, err = s.selectRouteBundleSource(); err == nil {
		t.Fatal("expired lease accepted")
	}
	testkit.Require(t, !s.edgeEnrollment.ExpiresAt.After(now), "read renewed lease")
	s.edgeEnrollment.ExpiresAt = now.Add(time.Minute)
	s.edgeEnrollment.NodeID = "node-other"
	if _, err = s.selectRouteBundleSource(); err == nil {
		t.Fatal("foreign node enrollment accepted")
	}
}
