package materialization

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/store"
)

type memoryArtifacts map[string]model.PlatformArtifact

func (memoryArtifacts) EnsurePlatformCompilationInputsContext(context.Context, platformconfig.CompileResult) error {
	return nil
}

func (memoryArtifacts) PreservePlatformArtifactCreator(*model.PlatformArtifact) error { return nil }

func (m memoryArtifacts) EnsurePlatformArtifactContext(_ context.Context, a model.PlatformArtifact) (model.PlatformArtifact, bool, error) {
	a.ID = a.ArtifactKind
	a.Scope, a.ScopeKey = store.NormalizePlatformArtifactScope(a.Scope)
	m[a.ID] = a
	return a, true, nil
}

func (m memoryArtifacts) ValidatePlatformArtifactContext(_ context.Context, id string, _ []model.PlatformArtifactValidationResult) (model.PlatformArtifact, error) {
	return m[id], nil
}

func TestMaterializerPreservesTrustedAppVersionBinding(t *testing.T) {
	digest := "sha256:" + strings.Repeat("a", 64)
	want := platformconfig.AppVersionPublication{
		TenantID: "tenant", AppID: "application", Revision: 3, BusinessDigest: digest,
		Predecessor: model.PlatformPublicationPrecondition{ArtifactID: "set", ReleaseID: "previous", ContentHash: digest, FencingToken: 7},
		LKGID:       "lkg", LKGEvidence: digest, ValidUntil: time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC),
	}
	encoded, err := want.Encode()
	if err != nil {
		t.Fatal(err)
	}
	compiled := platformconfig.CompileResult{
		InputSnapshot: platformconfig.RuntimeSnapshot{Facts: map[string]any{
			"configuration_producer":                     map[string]any{"policy_release_id": "policy", "source_digest": digest},
			platformconfig.AppVersionPublicationMetadata: encoded,
		}},
		ReleaseSet:    platformconfig.ReleaseSet{Scope: "global", Generation: "fixture"},
		RouteArtifact: model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindEdgeRouteBundle},
		DNSArtifact:   model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindDNSAnswerBundle},
		TLSArtifact:   model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindCaddyRouteConfig},
	}
	for _, tc := range []struct {
		name, binding, scope string
		principal            model.Principal
		wantBinding          bool
		wantConflict         bool
	}{
		{"trusted producer", encoded, "global", platformproducer.Principal(), true, false},
		{"unsigned runtime fact is not authority", "", "global", platformproducer.Principal(), false, false},
		{"other actors cannot attach binding", encoded, "global", model.Principal{ActorType: model.ActorTypeBootstrap, ActorID: "other"}, false, true},
		{"malformed binding", "invalid", "global", platformproducer.Principal(), false, true},
		{"non-global parent", encoded, "cell-boundary", platformproducer.Principal(), false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			artifacts := memoryArtifacts{}
			m := Materializer{
				Store:                   artifacts,
				ValidateCellDNS:         func(platformconfig.CompileResult) error { return nil },
				ValidateRetainedTraffic: func(context.Context, platformconfig.CompileResult) error { return nil },
				ValidateReferences: func(model.PlatformArtifact) model.PlatformArtifactValidationResult {
					return model.PlatformArtifactValidationResult{Pass: true}
				},
			}
			value := compiled
			value.ReleaseSet.Scope = tc.scope
			got, err := m.Persist(t.Context(), value, tc.principal, &store.PlatformProducerInputs{},
				Source{PolicyReleaseID: "policy", SourceDigest: digest, AppVersion: tc.binding})
			if tc.wantConflict {
				if _, written := artifacts[model.PlatformArtifactKindReleaseSet]; !errors.Is(err, store.ErrConflict) || written {
					t.Fatalf("invalid authority persisted a parent: err=%v written=%v", err, written)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			gotBinding, err := platformconfig.AppVersionPublicationFromArtifact(got.ReleaseArtifact)
			if err != nil || (gotBinding != nil) != tc.wantBinding || gotBinding != nil && *gotBinding != want {
				t.Fatalf("unexpected persisted app version binding: %+v (%v)", gotBinding, err)
			}
		})
	}
}
