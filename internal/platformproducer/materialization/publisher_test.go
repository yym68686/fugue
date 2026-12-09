package materialization

import (
	"context"
	"errors"
	"slices"
	"testing"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

type publicationStoreFixture struct {
	inputs  func(context.Context) (store.PlatformProducerInputs, error)
	release func(string, string, string, model.Principal) (model.PlatformArtifactRelease, error)
}

func (f publicationStoreFixture) EnsurePlatformProducerInputs(ctx context.Context, _ platformconfig.CompileResult, _ model.Principal) (store.PlatformProducerInputs, error) {
	return f.inputs(ctx)
}

func (f publicationStoreFixture) ReleaseProducedPlatformArtifactContext(_ context.Context, id, authority, predecessor string, principal model.Principal) (model.PlatformArtifact, model.PlatformArtifactRelease, model.PlatformReleaseMessage, *model.PlatformLKGSnapshot, error) {
	release, err := f.release(id, authority, predecessor, principal)
	return model.PlatformArtifact{}, release, model.PlatformReleaseMessage{}, nil, err
}

func TestPublisherPreservesAuthorityAndPreparationOrder(t *testing.T) {
	const shadowID = "shadow-release"
	parent := model.PlatformArtifact{ID: "compiled-parent"}
	principal := platformproducer.Principal()
	publication := Publication{
		Authority: model.PlatformArtifactRelease{ID: "signed-policy"},
		Previous:  model.PlatformArtifactRelease{ID: "predecessor"},
		Principal: principal, Source: Source{SourceDigest: "fingerprint"}, BusinessRevision: "business-revision",
	}
	inputs := store.PlatformProducerInputs{Intent: model.PlatformArtifact{ID: "bound-intent"}}
	failure := errors.New("injected publication failure")
	for _, tc := range []struct {
		name, mode, stop string
		wantErr          error
		want             []string
	}{
		{"shadow only", "shadow", "", nil, []string{"inputs", "persist", "warm", "release", "prepare", "audit"}},
		{"serving prepares before staging", "serving", "", nil, []string{"inputs", "persist", "warm", "release", "prepare", "audit", "stage"}},
		{"canceled before publication", "serving", "warm", context.Canceled, []string{"inputs", "persist", "warm"}},
		{"stale authority stops all downstream writes", "serving", "release", failure, []string{"inputs", "persist", "warm", "release"}},
		{"failed preparation does not stage traffic", "serving", "prepare", failure, []string{"inputs", "persist", "warm", "release", "prepare"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var trace []string
			step := func(name string) error {
				trace = append(trace, name)
				if tc.stop == name {
					return failure
				}
				return nil
			}
			p := Publisher{
				Store: publicationStoreFixture{
					inputs: func(ctx context.Context) (store.PlatformProducerInputs, error) {
						if _, bounded := ctx.Deadline(); !bounded {
							t.Error("compiler input persistence is unbounded")
						}
						return inputs, step("inputs")
					},
					release: func(id, authority, predecessor string, actor model.Principal) (model.PlatformArtifactRelease, error) {
						testkit.Check(t, !(id != parent.ID || authority != publication.Authority.ID || predecessor != publication.Previous.ID || actor.ActorID != principal.ActorID), "publication dropped the authority or predecessor CAS")
						return model.PlatformArtifactRelease{ID: shadowID}, step("release")
					},
				},
				Persist: func(_ context.Context, _ platformconfig.CompileResult, _ model.Principal, bound *store.PlatformProducerInputs, sources ...Source) (Result, error) {
					testkit.Check(t, !(bound == nil || bound.Intent.ID != inputs.Intent.ID || len(sources) != 1 || sources[0] != publication.Source), "materialization did not receive the verified inputs and provenance")
					return Result{ReleaseArtifact: parent}, step("persist")
				},
				Warm: func(_ context.Context, _ platformproducer.Policy, _ model.PlatformArtifact) {
					if step("warm") != nil {
						cancel()
					}
				},
				Prepare: func(ctx context.Context, _ model.Principal, got model.PlatformArtifact, release model.PlatformArtifactRelease) ([]model.PlatformExpectedConsumerSet, error) {
					if _, bounded := ctx.Deadline(); !bounded || got.ID != parent.ID || release.ID != shadowID {
						t.Error("preparation is unbounded or not pinned to the published shadow")
					}
					return nil, step("prepare")
				},
				Audit: func(_ model.Principal, action, target, id, tenant string, fields map[string]string) {
					testkit.Check(t, !(action != "platform_config.shadow_produced" || target != "platform_release_set" || id != parent.ID || tenant != "" ||
						fields["policy_release_id"] != publication.Authority.ID || fields["source_digest"] != publication.Source.SourceDigest ||
						fields["business_snapshot_revision"] != publication.BusinessRevision || fields["release_id"] != shadowID), "existing audit identity or provenance changed")
					_ = step("audit")
				},
				Stage: func(_ context.Context, _ platformproducer.Policy, authority model.PlatformArtifactRelease, got model.PlatformArtifact) error {
					testkit.Check(t, !(authority.ID != publication.Authority.ID || got.ID != parent.ID), "serving received a different authority or parent")
					return step("stage")
				},
			}
			value := publication
			value.Policy.Mode = tc.mode
			if err := p.Publish(ctx, value, nil); !errors.Is(err, tc.wantErr) || !slices.Equal(trace, tc.want) {
				t.Fatalf("publish err = %v, trace = %v; want %v and %v", err, trace, tc.wantErr, tc.want)
			}
		})
	}
}
