package api

import (
	"math"
	"reflect"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestEqualConsumerArtifactLookupMatchesReflectDeepEqual(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 7, 1, 2, 3, 4, time.UTC)
	verifiedAt := now.Add(time.Second)
	overrideAt := now.Add(2 * time.Second)
	base := func() consumerArtifactLookup {
		vAt := verifiedAt
		oAt := overrideAt
		return consumerArtifactLookup{
			Assignment: model.PlatformConsumerAssignment{
				ExpectedConsumerSetID:     "set-1",
				ReleaseSetID:              "relset-1",
				ArtifactReleaseID:         "release-1",
				ArtifactKind:              model.PlatformArtifactKindEdgeRouteBundle,
				ScopeKey:                  "global",
				ExpectedGeneration:        "gen-1",
				Revision:                  4,
				ArtifactID:                "art-1",
				ContentHash:               "sha256:abc",
				GenerationSequence:        7,
				ReleaseChannel:            model.PlatformArtifactReleaseChannelFull,
				FencingToken:              9,
				ExpectedProtocolVersion:   "v1",
				ExpectedSchemaVersion:     "v1",
				CompatibilityCapabilities: []string{"cap-a", "cap-b"},
				HeartbeatDeadline:         now.Add(10 * time.Second),
				ConvergenceDeadline:       now.Add(20 * time.Second),
			},
			Release: model.PlatformArtifactRelease{
				ID:                          "release-1",
				ArtifactID:                  "relset-1",
				ArtifactKind:                model.PlatformArtifactKindReleaseSet,
				Scope:                       model.PlatformArtifactScope{ScopeType: "global", Key: "global"},
				ScopeKey:                    "global",
				Generation:                  "gen-1",
				ReleaseChannel:              model.PlatformArtifactReleaseChannelFull,
				Status:                      model.PlatformArtifactReleaseStatusActive,
				LaneKey:                     "lane-1",
				FencingToken:                9,
				Version:                     3,
				IdempotencyKey:              "idem-1",
				CandidateGeneration:         "gen-1",
				ServingUnverifiedGeneration: "gen-0",
				VerifiedLKGGeneration:       "gen-0",
				PinnedRollbackGeneration:    "gen-0",
				VerificationState:           "verified",
				VerificationEvidence:        map[string]string{"k": "v"},
				VerifiedAt:                  &vAt,
				RollbackTargetGeneration:    "gen-0",
				CanaryRuleRef:               "canary-1",
				OverrideMode:                "none",
				OverrideExpiresAt:           &oAt,
				BypassedInvariants:          []string{"inv-1"},
				Reason:                      "rollout",
				ReleasedByType:              "system",
				ReleasedByID:                "producer",
				ReleasedAt:                  now,
				CreatedAt:                   now,
				UpdatedAt:                   now,
			},
			Artifact: model.PlatformArtifact{
				ID:                 "art-1",
				ArtifactKind:       model.PlatformArtifactKindEdgeRouteBundle,
				Scope:              model.PlatformArtifactScope{ScopeType: "global", Key: "global"},
				ScopeKey:           "global",
				SchemaVersion:      "v1",
				Generation:         "gen-1",
				GenerationSequence: 7,
				Status:             model.PlatformArtifactStatusValidated,
				ContentHash:        "sha256:abc",
				Content: map[string]any{
					"routes": []any{
						map[string]any{"host": "a.example", "weight": float64(10), "enabled": true, "extra": nil},
					},
				},
				ValidationResults: []model.PlatformArtifactValidationResult{
					{Name: "check", Pass: true, Severity: "info", Message: "ok", Evidence: map[string]string{"e": "1"}},
				},
				CompatibilityFloor: "v1",
				Metadata:           map[string]string{"m": "1"},
				CreatedByType:      "system",
				CreatedByID:        "producer",
				Provenance: model.PlatformArtifactProvenance{
					Issuer:    "iss",
					KeyID:     "kid",
					Algorithm: "ed25519",
					Signature: "sig",
					SignedAt:  now,
				},
				CreatedAt: now,
				UpdatedAt: now,
			},
		}
	}

	a, b := base(), base()
	testkit.Require(t, equalConsumerArtifactLookup(a, b), "identical lookups reported unequal")

	// Ensure every struct field is covered so schema additions do not drift silently.
	if got := reflect.TypeOf(consumerArtifactLookup{}).NumField(); got != 3 {
		t.Fatalf("consumerArtifactLookup field count changed: %d", got)
	}
	if got := reflect.TypeOf(model.PlatformConsumerAssignment{}).NumField(); got != 17 {
		t.Fatalf("PlatformConsumerAssignment field count changed: %d", got)
	}
	if got := reflect.TypeOf(model.PlatformArtifactRelease{}).NumField(); got != 30 {
		t.Fatalf("PlatformArtifactRelease field count changed: %d", got)
	}
	if got := reflect.TypeOf(model.PlatformArtifact{}).NumField(); got != 18 {
		t.Fatalf("PlatformArtifact field count changed: %d", got)
	}

	mutations := map[string]func(*consumerArtifactLookup){
		"assignment-hash": func(v *consumerArtifactLookup) { v.Assignment.ContentHash = "sha256:diff" },
		"assignment-caps": func(v *consumerArtifactLookup) { v.Assignment.CompatibilityCapabilities[0] = "cap-x" },
		"assignment-nil":  func(v *consumerArtifactLookup) { v.Assignment.CompatibilityCapabilities = nil },
		"release-version": func(v *consumerArtifactLookup) { v.Release.Version++ },
		"release-evid":    func(v *consumerArtifactLookup) { v.Release.VerificationEvidence["k"] = "diff" },
		"release-time":    func(v *consumerArtifactLookup) { t2 := now.Add(time.Minute); v.Release.VerifiedAt = &t2 },
		"release-niltime": func(v *consumerArtifactLookup) { v.Release.VerifiedAt = nil },
		"artifact-meta":   func(v *consumerArtifactLookup) { v.Artifact.Metadata["m"] = "2" },
		"artifact-val":    func(v *consumerArtifactLookup) { v.Artifact.ValidationResults[0].Pass = false },
		"artifact-prov":   func(v *consumerArtifactLookup) { v.Artifact.Provenance.Signature = "bad" },
		"content-nested": func(v *consumerArtifactLookup) {
			v.Artifact.Content["routes"].([]any)[0].(map[string]any)["enabled"] = false
		},
		"content-negzero": func(v *consumerArtifactLookup) {
			v.Artifact.Content["routes"].([]any)[0].(map[string]any)["weight"] = math.Copysign(0, -1)
		},
		"content-extra": func(v *consumerArtifactLookup) { v.Artifact.Content["extra"] = nil },
		"content-nil":   func(v *consumerArtifactLookup) { v.Artifact.Content = nil },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			left := base()
			right := base()
			mutate(&right)
			testkit.Requiref(t, !equalConsumerArtifactLookup(left, right), "mutation %s was not detected", name)
			testkit.Requiref(t, !(reflect.DeepEqual(left, right) && name != "content-negzero"), "mutation %s unexpectedly equal under reflect.DeepEqual", name)
		})
	}
}
