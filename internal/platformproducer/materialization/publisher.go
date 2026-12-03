package materialization

import (
	"context"
	"log"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/store"
)

type PublicationStore interface {
	EnsurePlatformProducerInputs(context.Context, platformconfig.CompileResult, model.Principal) (store.PlatformProducerInputs, error)
	ReleaseProducedPlatformArtifactContext(context.Context, string, string, string, model.Principal) (model.PlatformArtifact, model.PlatformArtifactRelease, model.PlatformReleaseMessage, *model.PlatformLKGSnapshot, error)
}

// Publisher runs one already-admitted compilation through the existing
// shadow and serving boundaries. Its caller is responsible for ownership and
// capture admission; publication still relies on the Store's authority CAS.
type Publisher struct {
	Store   PublicationStore
	Log     *log.Logger
	Persist func(context.Context, platformconfig.CompileResult, model.Principal, *store.PlatformProducerInputs, ...Source) (Result, error)
	Warm    func(context.Context, platformproducer.Policy, model.PlatformArtifact)
	Prepare func(context.Context, model.Principal, model.PlatformArtifact, model.PlatformArtifactRelease) ([]model.PlatformExpectedConsumerSet, error)
	Audit   func(model.Principal, string, string, string, string, map[string]string)
	Stage   func(context.Context, platformproducer.Policy, model.PlatformArtifactRelease, model.PlatformArtifact) error
}

type Publication struct {
	Policy           platformproducer.Policy
	Authority        model.PlatformArtifactRelease
	Previous         model.PlatformArtifactRelease
	Principal        model.Principal
	Compilation      platformconfig.CompileResult
	Source           Source
	BusinessRevision string
}

func (p Publisher) Publish(ctx context.Context, v Publication, advance func(string)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.Store == nil || p.Persist == nil || p.Warm == nil || p.Prepare == nil || p.Audit == nil ||
		(v.Policy.Mode == "serving" && p.Stage == nil) {
		return store.ErrInvalidInput
	}
	if advance == nil {
		advance = func(string) {}
	}
	// The input write has its own two-minute ceiling. Start the outer
	// allowance after compilation so child artifact checks have time to run.
	persistCtx, cancelPersist := context.WithTimeout(ctx, 3*time.Minute)
	defer cancelPersist()
	advance("persist_inputs")
	inputs, err := p.Store.EnsurePlatformProducerInputs(persistCtx, v.Compilation, v.Principal)
	if err != nil {
		return err
	}
	advance("persist_artifacts")
	result, err := p.Persist(persistCtx, v.Compilation, v.Principal, &inputs, v.Source)
	if err != nil {
		return err
	}
	if err := persistCtx.Err(); err != nil {
		return err
	}
	cancelPersist()
	advance("publish_shadow")
	p.Warm(ctx, v.Policy, result.ReleaseArtifact)
	if err := ctx.Err(); err != nil {
		return err
	}
	parent := result.ReleaseArtifact
	_, release, _, _, err := p.Store.ReleaseProducedPlatformArtifactContext(ctx, parent.ID, v.Authority.ID, v.Previous.ID, v.Principal)
	if err != nil {
		return err
	}
	advance("prepare_consumers")
	prepareCtx, cancelPrepare := context.WithTimeout(ctx, 2*time.Minute)
	defer cancelPrepare()
	if _, err := p.Prepare(prepareCtx, v.Principal, parent, release); err != nil {
		return err
	}
	cancelPrepare()
	p.Audit(v.Principal, "platform_config.shadow_produced", "platform_release_set", parent.ID, "", map[string]string{
		"policy_release_id": v.Authority.ID, "source_digest": v.Source.SourceDigest,
		"business_snapshot_revision": v.BusinessRevision, "release_id": release.ID,
	})
	if p.Log != nil {
		if v.Source.AppVersion != "" {
			binding, _ := platformconfig.AppVersionPublicationFromArtifact(parent)
			if binding != nil {
				p.Log.Printf("app version producer shadow app=%s revision=%d artifact=%s release=%s predecessor=%s valid_until=%s", binding.AppID, binding.Revision, parent.ID, release.ID, binding.Predecessor.ReleaseID, binding.ValidUntil)
			}
		}
		p.Log.Printf("platform configuration producer published policy_release=%s release=%s artifact=%s source_digest=%s business_revision=%s", v.Authority.ID, release.ID, parent.ID, v.Source.SourceDigest, v.BusinessRevision)
	}
	if v.Policy.Mode == "serving" {
		advance("stage_traffic")
		return p.Stage(ctx, v.Policy, v.Authority, parent)
	}
	return nil
}
