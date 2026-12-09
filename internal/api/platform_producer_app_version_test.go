package api

import (
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestAppVersionShadowWaitIsBounded(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	p := platformproducer.Policy{IntervalSeconds: 60, RefreshSeconds: 600,
		Serving: &platformproducer.ServingPolicy{RolloutTimeoutSeconds: 600}}
	digest := "sha256:" + strings.Repeat("a", 64)
	binding := platformconfig.AppVersionPublication{
		TenantID: "tenant", AppID: "app", Revision: 1, BusinessDigest: digest,
		Predecessor: model.PlatformPublicationPrecondition{ArtifactID: "set", ReleaseID: "full", ContentHash: digest, FencingToken: 1},
		LKGID:       "lkg", LKGEvidence: digest, ValidUntil: now.Add(2 * time.Hour),
	}
	parent := model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindReleaseSet, ScopeKey: "global"}
	check := func(released, expires time.Time, stage string) bool {
		binding.ValidUntil = expires
		raw, err := binding.Encode()
		mustNoErr(t, err)
		parent.Metadata = map[string]string{platformconfig.AppVersionPublicationMetadata: raw}
		return keepAppVersionShadowForRetryableAdmission(p, parent, model.PlatformArtifactRelease{ReleasedAt: released}, stage, now)
	}
	pending := store.PlatformReleaseStageTrafficCapabilityPending
	testkit.Require(t, check(now.Add(-time.Minute), now.Add(2*time.Hour), pending), "did not retain the exact shadow to receive authenticated ACKs")
	testkit.Require(t, !(check(now.Add(-150*time.Second), now.Add(2*time.Hour), pending) ||
		check(now.Add(-time.Minute), now.Add(30*time.Minute), pending) ||
		check(now.Add(-time.Minute), now.Add(2*time.Hour), "")), "wait was not bounded by stage, shadow age and evidence lifetime")
}

func TestAppVersionDeclarationComparisonIncludesDNSAliases(t *testing.T) {
	before := platformconfig.PlatformIntent{
		Routes: []platformconfig.RouteIntent{{Hostname: "app.example", AppID: "app", TenantID: "tenant", DeploymentGeneration: "old"}},
		DNS:    []platformconfig.DNSIntent{{Hostname: "alias.example", Type: "AAAA", TTL: 60, Route: &platformconfig.DNSRouteIntent{Hostnames: []string{"app.example"}}}},
	}
	live := before
	live.Routes = append([]platformconfig.RouteIntent(nil), before.Routes...)
	live.Routes[0].DeploymentGeneration = "new"
	work := store.AppTrafficShadowWork{TenantID: "tenant", AppID: "app"}
	testkit.Require(t, sameAppVersionDeclarations(before, live, work), "a deployment generation change is not a declaration change")
	live.DNS = append([]platformconfig.DNSIntent(nil), before.DNS...)
	live.DNS[0].TTL++
	testkit.Require(t, !sameAppVersionDeclarations(before, live, work), "accepted an alias change without going through ordinary capture")
}
