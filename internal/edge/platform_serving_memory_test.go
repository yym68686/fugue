package edge

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/routeartifact"
	"fugue/internal/testkit"
)

func servingMemoryFixture(tb testing.TB) (*Service, model.EdgeRouteBundle, model.EdgeRouteIntentSnapshot) {
	tb.Helper()
	req := platformconfig.CompileRequest{
		Intent: platformconfig.PlatformIntent{Generation: "intent", Scope: "global"},
		Policy: platformconfig.PolicySnapshot{Generation: "policy", Scope: "global"},
	}
	for i := range 180 {
		req.Intent.Routes = append(req.Intent.Routes, platformconfig.RouteIntent{
			Hostname: fmt.Sprintf("route-%03d.example.test", i), Enabled: true,
			UpstreamURL: "http://origin:8080", TLSPolicy: model.EdgeRouteTLSPolicyPlatform,
		})
	}
	compiled, err := platformconfig.Compile(req)
	testkit.NoErr(tb, err)
	projection, err := routeartifact.Project(compiled.RouteArtifact)
	testkit.NoErr(tb, err)
	bundle, err := routeartifact.MaterializeSnapshotForGroup(projection, "edge-group-test")
	testkit.NoErr(tb, err)
	now := time.Now().UTC()
	bundle.GeneratedAt, bundle.ValidUntil = now, now.Add(time.Hour)
	s := NewService(config.EdgeConfig{EdgeGroupID: "edge-group-test", CachePath: filepath.Join(tb.TempDir(), "routes.json"), CaddyEnabled: true}, nil)
	s.recordSyncSuccess(bundle, "", now, false)
	s.recordCaddyApply(bundle.Version, len(bundle.Routes), "config", nil)
	raw, err := json.Marshal(cacheFile{Version: cacheFileVersion, Bundle: bundle})
	testkit.NoErr(tb, err)
	testkit.NoErr(tb, os.WriteFile(s.Config.CachePath, raw, 0600))
	return s, bundle, projection
}

// One observation checks the live executor and disk before probing, before
// persisting its receipt and before each of the two authenticated reports.
func BenchmarkServingValidationCycle(b *testing.B) {
	s, bundle, projection := servingMemoryFixture(b)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		verified, err := preparePlatformServingProjection(projection, s.Config.EdgeGroupID)
		testkit.NoErr(b, err)
		for range 4 {
			testkit.NoErr(b, s.validatePlatformServingBundle(bundle, verified))
		}
	}
}

func TestServingProjectionReuseRechecksLiveState(t *testing.T) {
	for _, change := range []string{"bundle", "index", "disk", "duplicate"} {
		t.Run(change, func(t *testing.T) {
			s, bundle, projection := servingMemoryFixture(t)
			verified, err := preparePlatformServingProjection(projection, s.Config.EdgeGroupID)
			mustNoErr(t, err)
			testkit.NoErr(t, s.validatePlatformServingBundle(bundle, verified))
			switch change {
			case "bundle":
				s.bundle.Routes[0].UpstreamURL = "http://changed:8080"
			case "index":
				other := bundle
				other.Routes = append([]model.EdgeRouteBinding(nil), bundle.Routes...)
				other.Routes[0].UpstreamURL = "http://changed:8080"
				s.routeIndex.Store(buildEdgeRouteIndex(other, s.Config.EdgeGroupID, routePublicationMetadata{}))
			case "disk":
				cached := cacheFile{Version: cacheFileVersion, Bundle: bundle}
				cached.Bundle.Signature = "corrupted-with-same-version"
				raw, _ := json.Marshal(cached)
				if err = os.WriteFile(s.Config.CachePath, raw, 0600); err != nil {
					t.Fatal(err)
				}
			case "duplicate":
				s.bundle.Routes[1] = s.bundle.Routes[0]
			}
			if err = s.validatePlatformServingBundle(bundle, verified); err == nil {
				t.Fatal("changed live state reused positive evidence")
			}
		})
	}
}
