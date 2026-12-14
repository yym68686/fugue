// Package retainedtraffic reads the durable predecessor used for traffic
// continuity decisions. A successful read is evidence, not write authority.
package retainedtraffic

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformsafety"
	"fugue/internal/store"
)

type Source struct {
	Parent, Route model.PlatformArtifact
	Release       model.PlatformArtifactRelease
	LKG           model.PlatformLKGSnapshot
	Intent        platformconfig.PlatformIntent
	Policy        platformconfig.PolicySnapshot
	Snapshot      platformconfig.RuntimeSnapshot
	Routes        map[string][]platformconfig.CompiledRoute
	Inputs        []model.PlatformArtifact
}

type Store interface {
	GetActivePlatformArtifact(kind, scope, channel string) (model.PlatformArtifact, model.PlatformArtifactRelease, bool, error)
	GetPlatformArtifact(id string) (model.PlatformArtifact, error)
	GetPlatformLKG(kind, scope string) (*model.PlatformLKGSnapshot, error)
	GetPlatformArtifactByIdentity(kind, scope, generation string) (model.PlatformArtifact, error)
	GetPlatformArtifactRuntimeInputContext(context.Context, model.PlatformArtifact) (platformconfig.RuntimeSnapshot, error)
}

type Observer struct {
	Store          Store
	Keyring        bundleauth.Keyring
	CheckConsumers func(context.Context, model.PlatformArtifact, bool) model.PlatformArtifactValidationResult
}

var ErrFullConsumerNotConverged = errors.New("retained partition current consumer evidence unavailable")

// Observe resolves the selected full release, signed LKG and exact compiler
// inputs. Its caller must re-read the selection after checking the complete
// input proof, and must never authorize reuse based on a partial result.
func (o Observer) Observe(ctx context.Context, scope string, requireLiveConvergence bool) (Source, error) {
	return o.observe(ctx, scope, requireLiveConvergence, nil)
}

// ObserveOfflineRollback reads live consumer identities from the current fence.
// No other capture may substitute the earlier positive verification.
func (o Observer) ObserveOfflineRollback(ctx context.Context, proof store.OfflineRollback) (Source, error) {
	return o.observe(ctx, platformconfig.GlobalScopeKey, false, &proof)
}

func (o Observer) observe(ctx context.Context, scope string, requireLiveConvergence bool, proof *store.OfflineRollback) (Source, error) {
	var source Source
	if o.Store == nil || o.CheckConsumers == nil {
		return source, errors.New("retained partition observer is not configured")
	}
	parent, release, found, err := o.Store.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, scope, model.PlatformArtifactReleaseChannelFull)
	if err != nil || !found || release.VerifiedLKGGeneration != parent.Generation || !platformconfig.ValidateReleaseSetReferences(parent, o.Store.GetPlatformArtifact).Pass {
		return source, fmt.Errorf("retained partition has no verified full source")
	}
	lkg, err := o.Store.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, scope)
	if err != nil || lkg == nil || !platformsafety.EvaluatePlatformLKGSnapshot(*lkg, parent, o.Keyring, time.Now().UTC()).Pass {
		return source, fmt.Errorf("retained partition positive LKG unavailable")
	}
	if proof != nil {
		if !proof.Matches(release, *lkg) {
			return source, fmt.Errorf("offline rollback changed during capture")
		}
	} else if release.VerificationState != model.PlatformArtifactVerificationStateVerified || lkg.VerifiedByReleaseID != release.ID {
		return source, fmt.Errorf("retained partition has no verified full source")
	}
	route, err := o.routeChild(parent)
	if err != nil || !platformsafety.EvaluateArtifactIntegrity(route, o.Keyring).Pass {
		return source, fmt.Errorf("retained partition route signature unavailable")
	}
	for _, in := range []struct {
		kind, generation string
		target           any
	}{
		{model.PlatformArtifactKindPlatformIntent, parent.Metadata["intent_generation"], &source.Intent},
		{model.PlatformArtifactKindPolicySnapshot, parent.Metadata["policy_generation"], &source.Policy},
	} {
		a, err := o.Store.GetPlatformArtifactByIdentity(in.kind, scope, in.generation)
		if err != nil || a.Status != model.PlatformArtifactStatusValidated || !platformsafety.EvaluateArtifactIntegrity(a, o.Keyring).Pass {
			return source, fmt.Errorf("retained partition source input unavailable")
		}
		raw, err := json.Marshal(a.Content)
		if err != nil || json.Unmarshal(raw, in.target) != nil {
			return source, fmt.Errorf("retained partition source input invalid")
		}
		source.Inputs = append(source.Inputs, a)
	}
	if digest, _ := platformconfig.Digest(source.Intent); digest != parent.Metadata["intent_digest"] {
		return source, fmt.Errorf("retained partition intent lineage differs")
	}
	if digest, _ := platformconfig.Digest(source.Policy); digest != parent.Metadata["policy_digest"] {
		return source, fmt.Errorf("retained partition policy lineage differs")
	}
	var routes []platformconfig.CompiledRoute
	raw, _ := json.Marshal(route.Content["routes"])
	if json.Unmarshal(raw, &routes) != nil {
		return source, fmt.Errorf("retained partition route payload invalid")
	}
	source.Routes = map[string][]platformconfig.CompiledRoute{}
	for _, r := range routes {
		key := r.TenantID + "\x00" + r.AppID
		source.Routes[key] = append(source.Routes[key], r)
	}
	source.Parent, source.Route, source.Release, source.LKG = parent, route, release, *lkg
	if gate := o.CheckConsumers(ctx, parent, requireLiveConvergence); !gate.Pass {
		if requireLiveConvergence && gate.Evidence["expected_consumer_set_id"] != "" {
			return source, ErrFullConsumerNotConverged
		}
		return source, fmt.Errorf("retained partition current consumer evidence unavailable: %s", gate.Message)
	}
	// Preserve positive authority and signed routes on observation read failure
	// so a handoff can distinguish an unreadable predecessor from no source.
	source.Snapshot, err = o.Store.GetPlatformArtifactRuntimeInputContext(ctx, parent)
	if err != nil {
		return source, fmt.Errorf("retained partition source observations unavailable: %w", err)
	}
	if source.Snapshot.IntentGeneration != source.Intent.Generation || source.Snapshot.PolicyGeneration != source.Policy.Generation {
		return source, fmt.Errorf("retained partition source observation lineage differs")
	}
	return source, nil
}

func (o Observer) routeChild(parent model.PlatformArtifact) (model.PlatformArtifact, error) {
	ids, idsOK := parent.Content["artifact_ids"].([]any)
	kinds, kindsOK := parent.Content["artifact_kinds"].([]any)
	if !idsOK || !kindsOK || len(ids) != len(kinds) {
		return model.PlatformArtifact{}, errors.New("invalid release set references")
	}
	for i, kind := range kinds {
		if kind != model.PlatformArtifactKindEdgeRouteBundle {
			continue
		}
		id, ok := ids[i].(string)
		if !ok {
			return model.PlatformArtifact{}, errors.New("invalid release set artifact id")
		}
		return o.Store.GetPlatformArtifact(id)
	}
	return model.PlatformArtifact{}, errors.New("release set route artifact not found")
}
