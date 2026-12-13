package store

import (
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
)

func TestTimedOutGrayRequiresContinuousAuthorityAndExactBaseline(t *testing.T) {
	now := time.Now().UTC()
	const scope = "authority-cell:cell-alpha"
	for _, change := range []string{"eligible", "single publication", "operator", "different cohort", "other policy", "stale pin", "replaced full", "expired baseline", "too early", "verified gray", "different scope", "wrong role", "missing digest"} {
		t.Run(change, func(t *testing.T) {
			policy := platformproducer.Policy{TargetScope: scope, Mode: "serving", PublicationRole: platformconfig.PublicationRoleCellRoutes, Serving: &platformproducer.ServingPolicy{CanaryRuleRef: "cohort=complete", RolloutTimeoutSeconds: 60}}
			full := model.PlatformArtifactRelease{ID: "full", ArtifactID: "base", VerificationState: model.PlatformArtifactVerificationStateVerified, ReleasedAt: now.Add(-2 * time.Minute)}
			lkg := model.PlatformLKGSnapshot{ArtifactID: "base", VerifiedByReleaseID: "full", Generation: "prior", ExpiresAt: now.Add(time.Hour)}
			gray := model.PlatformArtifactRelease{ArtifactID: "trial", ReleaseChannel: "gray", ReleasedByType: model.ActorTypeBootstrap, ReleasedByID: platformproducer.Actor, VerificationState: model.PlatformArtifactVerificationStateServingUnverified, ReleasedAt: now.Add(-time.Minute), PinnedRollbackGeneration: "prior", CanaryRuleRef: "cohort=complete"}
			old := model.PlatformArtifact{ScopeKey: scope, ID: "trial", Metadata: map[string]string{platformproducer.PolicyReleaseMetadata: "policy", platformproducer.SourceDigestMetadata: "sha256:" + strings.Repeat("a", 64)}}
			switch change {
			case "single publication":
				policy.Serving.SinglePublication = true
			case "operator":
				gray.ReleasedByType = "user"
			case "different cohort":
				gray.CanaryRuleRef = "cohort=other"
			case "other policy":
				old.Metadata[platformproducer.PolicyReleaseMetadata] = "other"
			case "stale pin":
				gray.PinnedRollbackGeneration = "other"
			case "replaced full":
				full.ID = "new"
			case "expired baseline":
				lkg.ExpiresAt = now
			case "too early":
				gray.ReleasedAt = gray.ReleasedAt.Add(time.Nanosecond)
			case "verified gray":
				gray.VerificationState = model.PlatformArtifactVerificationStateVerified
			case "different scope":
				old.ScopeKey = "global"
			case "wrong role":
				policy.PublicationRole = platformconfig.PublicationRoleCellDNS
			case "missing digest":
				delete(old.Metadata, platformproducer.SourceDigestMetadata)
			}
			if got := CanReplaceTimedOutGray(policy, "policy", full, gray, old, &lkg, now); got != (change == "eligible") {
				t.Fatalf("replacement eligibility=%v", got)
			}
		})
	}
}
