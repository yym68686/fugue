package materialization

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
	"fugue/internal/store"
)

type ConsumerStore interface {
	VerifyPlatformArtifactIntegrity(model.PlatformArtifact) error
	GetActivePlatformArtifact(string, string, string) (model.PlatformArtifact, model.PlatformArtifactRelease, bool, error)
	ListPlatformExpectedConsumerSets(model.PlatformExpectedConsumerSetFilter) ([]model.PlatformExpectedConsumerSet, error)
	ListPlatformExpectedConsumerSetsContext(context.Context, model.PlatformExpectedConsumerSetFilter) ([]model.PlatformExpectedConsumerSet, error)
	GetPlatformArtifact(string) (model.PlatformArtifact, error)
	CreatePlatformExpectedConsumerSetContext(context.Context, model.PlatformExpectedConsumerSet) (model.PlatformExpectedConsumerSet, error)
}

type ConsumerPreparation struct {
	Store              ConsumerStore
	ValidateReferences func(model.PlatformArtifact) bool
	Topology           func(context.Context, model.Principal, model.PlatformArtifact) (platformcontrol.ExpectedConsumerTopology, error)
}

// Prepare verifies active authority and records each release's expected consumer set.
func (p ConsumerPreparation) Prepare(ctx context.Context, principal model.Principal, releaseSet model.PlatformArtifact, release model.PlatformArtifactRelease) ([]model.PlatformExpectedConsumerSet, error) {
	if releaseSet.Status != model.PlatformArtifactStatusValidated || release.ArtifactID != releaseSet.ID || release.ArtifactKind != model.PlatformArtifactKindReleaseSet ||
		release.ScopeKey != releaseSet.ScopeKey || release.Generation != releaseSet.Generation ||
		release.Status != model.PlatformArtifactReleaseStatusActive || release.FencingToken <= 0 {
		return nil, &ReferenceError{"artifact release does not match the active release set"}
	}
	if p.Store.VerifyPlatformArtifactIntegrity(releaseSet) != nil || !p.ValidateReferences(releaseSet) {
		return nil, &ReferenceError{"release set references or integrity are invalid"}
	}
	activeParent, activeRelease, found, activeErr := p.Store.GetActivePlatformArtifact(releaseSet.ArtifactKind, releaseSet.ScopeKey, release.ReleaseChannel)
	if activeErr != nil || !found || activeParent.ID != releaseSet.ID || activeRelease.ID != release.ID || activeRelease.FencingToken != release.FencingToken {
		return nil, &ReferenceError{"consumer expectations require the active release authority"}
	}
	topology, err := p.Topology(ctx, principal, releaseSet)
	if err != nil {
		return nil, err
	}
	if release.ReleaseChannel == model.PlatformArtifactReleaseChannelGray {
		groups, err := platformconfig.ResolveTrafficCanary(releaseSet, release.CanaryRuleRef)
		if err != nil {
			return nil, &ReferenceError{err.Error()}
		}
		for _, group := range groups {
			edge, dns := false, false
			for _, n := range topology.EdgeNodes {
				edge = edge || n.EdgeGroupID == group
			}
			for _, n := range topology.DNSNodes {
				dns = dns || n.EdgeGroupID == group
			}
			if (!edge && releaseSet.Content["publication_role"] != platformconfig.PublicationRoleCellDNS) || (!dns && releaseSet.Content["publication_role"] != platformconfig.PublicationRoleCellRoutes) {
				return nil, &ReferenceError{"traffic canary group lacks complete declared topology for its publication role"}
			}
		}
	}
	ids, okIDs := releaseSet.Content["artifact_ids"].([]any)
	kinds, okKinds := releaseSet.Content["artifact_kinds"].([]any)
	if !okIDs || !okKinds || len(ids) != len(kinds) {
		return nil, &ReferenceError{"release set references are invalid"}
	}
	sets := make([]model.PlatformExpectedConsumerSet, 0, len(kinds))
	history, err := p.Store.ListPlatformExpectedConsumerSets(model.PlatformExpectedConsumerSetFilter{ReleaseSetID: releaseSet.ID})
	if err != nil {
		return nil, err
	}
	var revision int64
	latest := map[string]model.PlatformExpectedConsumerSet{}
	for _, set := range history {
		if set.Revision > revision {
			revision = set.Revision
		}
		if set.ArtifactReleaseID == release.ID && set.Revision > latest[set.ArtifactKind].Revision {
			latest[set.ArtifactKind] = set
		}
	}
	for i, rawKind := range kinds {
		kind, ok := rawKind.(string)
		if !ok {
			return nil, &ReferenceError{"release set artifact kind is invalid"}
		}
		artifactID, ok := ids[i].(string)
		if !ok {
			return nil, &ReferenceError{"release set artifact ID is invalid"}
		}
		child, childErr := p.Store.GetPlatformArtifact(artifactID)
		if childErr != nil {
			return nil, childErr
		}
		if revision == math.MaxInt64 {
			return nil, &ReferenceError{"expected consumer revision exhausted"}
		}
		set, buildErr := platformcontrol.BuildExpectedConsumerSet(platformcontrol.ExpectedConsumerSetBuildRequest{ReleaseSetID: releaseSet.ID, ArtifactReleaseID: release.ID, ArtifactKind: kind, Scope: child.Scope, ScopeKey: child.ScopeKey, Generation: child.Generation, Revision: revision + 1, PreparedAt: time.Now().UTC(), Topology: topology})
		if buildErr != nil {
			return nil, &ReferenceError{buildErr.Error()}
		}
		if prior, ok := latest[kind]; ok && prior.TopologyRevision == set.TopologyRevision && prior.ExpectedGeneration == set.ExpectedGeneration && prior.ScopeKey == set.ScopeKey {
			if err := platformcontrol.ValidateDeclaredTrafficConsumerSet(releaseSet, prior); err != nil {
				return nil, &ReferenceError{err.Error()}
			}
			sets = append(sets, prior)
			continue
		}
		created, createErr := p.Store.CreatePlatformExpectedConsumerSetContext(ctx, set)
		if createErr != nil {
			if errors.Is(createErr, store.ErrPlatformConsumerRetired) {
				return nil, &ReferenceError{fmt.Sprintf("%s: artifact kind %s, scope %s", createErr, set.ArtifactKind, set.ScopeKey)}
			}
			if errors.Is(createErr, store.ErrConflict) {
				existing, listErr := p.Store.ListPlatformExpectedConsumerSetsContext(ctx, model.PlatformExpectedConsumerSetFilter{ReleaseSetID: releaseSet.ID, ArtifactReleaseID: release.ID, ArtifactKind: kind})
				if listErr != nil {
					return nil, errors.Join(createErr, listErr)
				}
				var same *model.PlatformExpectedConsumerSet
				for i := range existing {
					if same == nil || existing[i].Revision > same.Revision {
						same = &existing[i]
					}
				}
				if same == nil {
					return nil, createErr
				}
				if same.TopologyRevision != set.TopologyRevision || same.ExpectedGeneration != set.ExpectedGeneration || same.ScopeKey != set.ScopeKey {
					if same.Revision == set.Revision {
						return nil, &ReferenceError{"expected consumer set already exists with conflicting identity"}
					}
					return nil, createErr
				}
				created = *same
			} else {
				return nil, createErr
			}
		}
		if created.Revision > revision {
			revision = created.Revision
		}
		sets = append(sets, created)
	}
	return sets, nil
}
