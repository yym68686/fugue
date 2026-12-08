package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"fmt"
	"fugue/internal/bundleauth"
	"fugue/internal/cellpublication"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
	"time"
)

// Called while the publication transaction holds its authority locks. A DNS
// publication cannot endorse a stale Cell fence read before that transaction.
func validateCellDNSReferencesInState(state *storeProjection, child model.PlatformArtifact, keys bundleauth.Keyring) error {
	return validateCellDNSReferencesInStateWithTrace(state, child, keys, nil)
}

func validateCellDNSReferencesInStateWithTrace(state *storeProjection, child model.PlatformArtifact, keys bundleauth.Keyring, admission *platformAdmissionTrace) error {
	trace := beginPlatformDNSReferenceTrace(admission)
	defer trace.finish()
	_, err := cellpublication.VerifyDNSArtifact(child, keys)
	if err != nil {
		return fmt.Errorf("%w: %s", ErrConflict, err)
	}
	trace.advance(dnsReferenceProducerBindings)
	if err := validateDNSRouteProducerBindings(state, child, keys); err != nil {
		return err
	}
	fail := func() error {
		return platformReleaseRejected("routing_source_selection", fmt.Errorf("%w: referenced Cell publication is no longer selected", ErrConflict))
	}
	trace.advance(dnsReferenceDependencyDecode)
	dependencies, err := platformconfig.DNSRouteDependencies(child)
	if err != nil {
		return fmt.Errorf("%w: %s", ErrConflict, err)
	}
	trace.advance(dnsReferenceSourceAuthorization)
	sources, err := platformconfig.DNSRouteSourceAuthorizations(child)
	if err != nil {
		return fail()
	}
	if len(sources) > 0 {
		trace.advance(dnsReferenceSourceObservation)
		now := time.Now().UTC()
		_, err := observeDNSRouteSources(context.Background(), child, stateDNSRouteSourceReader(state), keys, now)
		if err != nil {
			return fail()
		}
	}

	trace.advance(dnsReferenceDependencyLedger)
	for _, dependency := range dependencies {
		for _, embedded := range dependency.Artifacts {
			index := platformArtifactIndex(state.PlatformArtifacts, embedded.ID)
			if index < 0 {
				return fail()
			}
			a := state.PlatformArtifacts[index]
			if a.ContentHash != embedded.ContentHash || a.GenerationSequence != embedded.GenerationSequence || a.ScopeKey != embedded.ScopeKey || a.Status != model.PlatformArtifactStatusValidated || !platformsafety.EvaluateArtifactIntegrity(a, keys).Pass {
				return fail()
			}
		}
		if len(sources) > 0 {
			if !dnsHistoricalSourceBinding(state, dependency, time.Now().UTC()) {
				return fail()
			}
			continue
		}

		var selected *model.PlatformArtifactRelease
		for _, r := range state.PlatformArtifactReleases {
			if r.ScopeKey != dependency.Parent.ScopeKey || r.ArtifactKind != model.PlatformArtifactKindReleaseSet || r.Status != model.PlatformArtifactReleaseStatusActive || (r.ReleaseChannel != "gray" && r.ReleaseChannel != "full") {
				continue
			}
			lane, ok := platformReleaseLaneByKey(state.PlatformReleaseLanes, r.LaneKey)
			if !ok || lane.Frozen || lane.ActiveReleaseID != r.ID || lane.FencingToken != r.FencingToken {
				return fail()
			}
			index := platformArtifactIndex(state.PlatformArtifacts, r.ArtifactID)
			if index < 0 {
				return fail()
			}
			if r.ReleaseChannel == "gray" {
				groups, err := platformconfig.ResolveTrafficCanary(state.PlatformArtifacts[index], r.CanaryRuleRef)
				if err != nil {
					return fail()
				}
				if !platformconfig.TrafficCanaryContains(groups, dependency.GroupID) {
					continue
				}
			}
			if selected != nil && selected.ReleasedAt.Equal(r.ReleasedAt) && selected.ID != r.ID {
				return fail()
			}
			if selected == nil || r.ReleasedAt.After(selected.ReleasedAt) {
				copy := r
				selected = &copy
			}
		}
		if selected == nil || selected.ArtifactID != dependency.Parent.ID || selected.Generation != dependency.Parent.Generation || selected.ReleaseChannel != dependency.ReleaseChannel || selected.CanaryRuleRef != dependency.CanaryRuleRef {
			return fail()
		}
		if selected.ID != dependency.ReleaseID || selected.FencingToken != dependency.FencingToken {
			return fail()
		}
		if dependency.RequireVerified && (selected.VerificationState != model.PlatformArtifactVerificationStateVerified || selected.VerifiedLKGGeneration != dependency.Parent.Generation) {
			return fail()
		}
	}
	return nil
}

// The baseline proves the signed DNS configuration's provenance, not current
// routing selection. Dynamic serving authority is independently observed above.
// Failed/rolled-back history must never become valid through a newer producer.
func dnsHistoricalSourceBinding(state *storeProjection, dependency platformconfig.DNSRouteDependency, now time.Time) bool {
	index := platformArtifactReleaseIndex(state.PlatformArtifactReleases, dependency.ReleaseID)
	if index < 0 {
		return false
	}
	r := state.PlatformArtifactReleases[index]
	if r.ArtifactID != dependency.Parent.ID || r.ArtifactKind != model.PlatformArtifactKindReleaseSet || r.ScopeKey != dependency.Parent.ScopeKey || r.Generation != dependency.Parent.Generation || r.ReleaseChannel != dependency.ReleaseChannel || r.CanaryRuleRef != dependency.CanaryRuleRef || r.FencingToken != dependency.FencingToken || r.LaneKey != platformsafety.ReleaseLaneKey(r.ArtifactKind, r.ScopeKey, r.ReleaseChannel) || (r.Status != model.PlatformArtifactReleaseStatusActive && r.Status != model.PlatformArtifactReleaseStatusSuperseded) || r.VerificationState == model.PlatformArtifactVerificationStateFailed || r.ReleasedAt.IsZero() || r.ReleasedAt.After(now) {
		return false
	}
	return !dependency.RequireVerified || (r.VerificationState == model.PlatformArtifactVerificationStateVerified && r.VerifiedLKGGeneration == dependency.Parent.Generation)
}

func validateDNSRouteProducerBindings(state *storeProjection, child model.PlatformArtifact, keys bundleauth.Keyring) error {
	sources, err := platformconfig.DNSRouteSourceAuthorizations(child)
	if err != nil {
		return fmt.Errorf("%w: %s", ErrConflict, err)
	}
	if len(sources) == 0 {
		return nil
	}
	fail := func() error { return fmt.Errorf("%w: DNS routing source producer policy binding invalid", ErrConflict) }
	for _, source := range sources {
		index := platformArtifactIndex(state.PlatformArtifacts, source.PolicyArtifactID)
		if index < 0 {
			return fail()
		}
		artifact := state.PlatformArtifacts[index]
		policy, err := platformproducer.Decode(artifact)
		role := platformconfig.PublicationRoleCellRoutes
		if source.ScopeKey == platformconfig.GlobalScopeKey {
			role = ""
		}
		if err != nil || artifact.ContentHash != source.PolicyDigest || artifact.Status != model.PlatformArtifactStatusValidated || !platformsafety.EvaluateArtifactIntegrity(artifact, keys).Pass || policy.TargetScope != source.ScopeKey || policy.PublicationRole != role || policy.Mode != "serving" || policy.Serving.SinglePublication {
			return fail()
		}
	}
	check := func(parent model.PlatformArtifact, binding *model.PlatformPublicationPrecondition) error {
		if binding == nil {
			return fail()
		}
		index := platformArtifactReleaseIndex(state.PlatformArtifactReleases, binding.ReleaseID)
		if index < 0 {
			return fail()
		}
		release := state.PlatformArtifactReleases[index]
		scope, err := platformproducer.PolicyScopeForTarget(parent.ScopeKey)
		policyIndex := platformArtifactIndex(state.PlatformArtifacts, binding.ArtifactID)
		if policyIndex < 0 {
			return fail()
		}
		artifact := state.PlatformArtifacts[policyIndex]
		if err != nil || release.ArtifactID != binding.ArtifactID || artifact.ContentHash != binding.ContentHash || release.Generation != artifact.Generation || release.ScopeKey != scope || release.ArtifactKind != model.PlatformArtifactKindPolicySnapshot || release.ReleaseChannel != "shadow" || release.FencingToken != binding.FencingToken || (release.Status != model.PlatformArtifactReleaseStatusActive && release.Status != model.PlatformArtifactReleaseStatusSuperseded) || parent.Metadata[platformproducer.PolicyReleaseMetadata] != release.ID {
			return fail()
		}
		return nil
	}
	cells, err := platformconfig.DecodeCellRoutePublications(child)
	if err != nil {
		return fail()
	}
	for _, cell := range cells {
		if err := check(cell.Parent, cell.ProducerPolicy); err != nil {
			return err
		}
	}
	previous, err := platformconfig.DecodePreviousTrafficPublication(child)
	if err != nil {
		return fail()
	}
	if previous != nil {
		return check(previous.Parent, previous.ProducerPolicy)
	}
	return nil
}

// ValidateDNSPublicationReferences checks one coherent read snapshot during
// compilation. Serving publication repeats these same checks under its own
// transaction; compiling immutable content is never a serving grant.
func (s *Store) ValidateDNSPublicationReferences(child model.PlatformArtifact) error {
	dependencies, err := platformconfig.DNSRouteDependencies(child)
	if err != nil {
		return fmt.Errorf("%w: %s", ErrConflict, err)
	}
	if len(dependencies) == 0 {
		return nil
	}
	keys := s.platformArtifactSigningKeyring()

	return s.withTimeout(10*time.Second, func(ctx context.Context) error {
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		state := &storeProjection{PlatformArtifacts: []model.PlatformArtifact{child}}
		parent := model.PlatformArtifact{ScopeKey: child.ScopeKey, Content: map[string]any{"publication_role": platformconfig.PublicationRoleCellDNS}}
		if err := s.pgLoadCellDNSReferences(ctx, tx, parent, state); err != nil {
			return err
		}
		return validateCellDNSReferencesInState(state, child, keys)
	})
}

func (s *Store) pgLoadCellDNSReferences(ctx context.Context, tx *sql.Tx, parent model.PlatformArtifact, state *storeProjection) error {
	if parent.Content["publication_role"] != platformconfig.PublicationRoleCellDNS {
		return nil
	}
	var dependencies []platformconfig.DNSRouteDependency
	var dynamicChildren []model.PlatformArtifact
	var producerArtifacts, producerReleases []string
	for _, child := range state.PlatformArtifacts {
		if child.ArtifactKind != model.PlatformArtifactKindDNSAnswerBundle || child.ScopeKey != parent.ScopeKey {
			continue
		}
		evidence, err := platformconfig.DecodeDNSRouteDependencyEvidence(child)
		if err != nil {
			return fmt.Errorf("%w: %s", ErrConflict, err)
		}
		dependencies = evidence.Dependencies
		sources, err := platformconfig.DNSRouteSourceAuthorizations(child)
		if err != nil {
			return err
		}
		for _, source := range sources {
			producerArtifacts = append(producerArtifacts, source.PolicyArtifactID)
		}
		if len(sources) > 0 {
			dynamicChildren = append(dynamicChildren, child)
			// The dependency decoder already decoded and validated these
			// exact typed views of this child; reuse them only in this read.
			for _, cell := range evidence.Publications {
				if cell.ProducerPolicy == nil {
					return ErrConflict
				}
				producerReleases = append(producerReleases, cell.ProducerPolicy.ReleaseID)
			}
			if previous := evidence.Previous; previous != nil {
				if previous.ProducerPolicy == nil {
					return ErrConflict
				}
				producerReleases = append(producerReleases, previous.ProducerPolicy.ReleaseID)
			}
		}
	}
	if len(dependencies) == 0 {
		return ErrConflict
	}
	// The DNS transaction already owns its own scope. Never wait on a routing
	// scope while holding that lock: a concurrent cross-scope mutation causes a
	// bounded conflict and preserves the prior positive publication instead.
	lockedScopes := map[string]bool{}
	scopes := []string{}
	for _, dependency := range dependencies {
		scopes = append(scopes, dependency.Parent.ScopeKey)
		if len(producerArtifacts) > 0 {
			policyScope, err := platformproducer.PolicyScopeForTarget(dependency.Parent.ScopeKey)
			if err != nil {
				return err
			}
			scopes = append(scopes, policyScope)
		}
	}
	for _, scope := range scopes {
		if lockedScopes[scope] {
			continue
		}
		lockedScopes[scope] = true
		sum := sha256.Sum256([]byte("fugue.platform.release-set-promotion/v1\x00" + scope))
		var locked bool
		if err := tx.QueryRowContext(ctx, "SELECT pg_try_advisory_xact_lock_shared($1)", int64(binary.BigEndian.Uint64(sum[:8]))).Scan(&locked); err != nil {
			return err
		}
		if !locked {
			return platformReleaseRejected(PlatformReleaseStageDNSRoutingSourceBusy, fmt.Errorf("%w: referenced Cell publication is changing", ErrConflict))
		}
	}
	for _, id := range producerArtifacts {
		if platformArtifactIndex(state.PlatformArtifacts, id) >= 0 {
			continue
		}
		artifact, err := pgGetPlatformArtifactForUpdate(ctx, tx, id, false)
		if err != nil {
			return err
		}
		state.PlatformArtifacts = append(state.PlatformArtifacts, artifact)
	}
	for _, id := range producerReleases {
		if platformArtifactReleaseIndex(state.PlatformArtifactReleases, id) >= 0 {
			continue
		}
		release, err := pgGetPlatformArtifactRelease(ctx, tx, id, false)
		if err != nil {
			return err
		}
		state.PlatformArtifactReleases = append(state.PlatformArtifactReleases, release)
	}
	// Dynamic sources retain their exact historical baseline publication.
	// Preserve its exact original publication row for the historical identity
	// check; active lane reads alone would lose that superseded authority.
	if len(producerArtifacts) > 0 {
		for _, dependency := range dependencies {
			if platformArtifactReleaseIndex(state.PlatformArtifactReleases, dependency.ReleaseID) >= 0 {
				continue
			}
			release, err := pgGetPlatformArtifactRelease(ctx, tx, dependency.ReleaseID, false)
			if err != nil {
				return err
			}
			state.PlatformArtifactReleases = append(state.PlatformArtifactReleases, release)
		}
	}
	loadedParents := map[string]bool{}
	for _, p := range dependencies {
		if loadedParents[p.Parent.ID] {
			continue
		}
		loadedParents[p.Parent.ID] = true
		stored, err := pgGetPlatformArtifactForUpdate(ctx, tx, p.Parent.ID, false)
		if err != nil {
			return err
		}
		if stored.Content["publication_role"] != p.Parent.Content["publication_role"] || stored.ScopeKey != p.Parent.ScopeKey || stored.ContentHash != p.Parent.ContentHash {
			return ErrConflict
		}
		view, err := s.pgRoutingReleaseSetSnapshot(ctx, tx, stored)
		if err != nil {
			return err
		}
		for _, r := range view.PlatformArtifactReleases {
			if platformArtifactIndex(view.PlatformArtifacts, r.ArtifactID) >= 0 {
				continue
			}
			a, err := pgGetPlatformArtifactForUpdate(ctx, tx, r.ArtifactID, false)
			if err != nil {
				return err
			}
			view.PlatformArtifacts = append(view.PlatformArtifacts, a)
		}
		state.PlatformArtifacts = append(state.PlatformArtifacts, view.PlatformArtifacts...)
		state.PlatformArtifactReleases = append(state.PlatformArtifactReleases, view.PlatformArtifactReleases...)
		state.PlatformReleaseLanes = append(state.PlatformReleaseLanes, view.PlatformReleaseLanes...)
	}
	// Load only the bounded current source read set, under the same scope locks.
	// This includes rejected/unapproved selections so the shared in-memory
	// validator sees exactly the same ledger; no historical scan is needed.
	for _, child := range dynamicChildren {
		read := pgDNSRouteSourceReader(ctx, tx)
		capture := dnsRouteSourceReader{
			artifact: func(id string) (model.PlatformArtifact, error) {
				a, err := read.artifact(id)
				if err == nil && platformArtifactIndex(state.PlatformArtifacts, id) < 0 {
					state.PlatformArtifacts = append(state.PlatformArtifacts, a)
				}
				return a, err
			},
			release: func(id string) (model.PlatformArtifactRelease, error) {
				r, err := read.release(id)
				if err == nil && platformArtifactReleaseIndex(state.PlatformArtifactReleases, id) < 0 {
					state.PlatformArtifactReleases = append(state.PlatformArtifactReleases, r)
				}
				return r, err
			},
			lane: func(id string) (model.PlatformReleaseLane, error) {
				lane, err := read.lane(id)
				if _, ok := platformReleaseLaneByKey(state.PlatformReleaseLanes, id); err == nil && !ok {
					state.PlatformReleaseLanes = append(state.PlatformReleaseLanes, lane)
				}
				return lane, err
			},
			lkg: func(scope string) (*model.PlatformLKGSnapshot, error) {
				lkg, err := read.lkg(scope)
				if err == nil && lkg != nil && platformLKGSnapshotForScope(state.PlatformLKGSnapshots, model.PlatformArtifactKindReleaseSet, scope) == nil {
					state.PlatformLKGSnapshots = append(state.PlatformLKGSnapshots, *lkg)
				}
				return lkg, err
			},
		}
		if _, err := observeDNSRouteSources(ctx, child, capture, s.platformArtifactSigningKeyring(), time.Now().UTC()); err != nil {
			return platformReleaseRejected("routing_source_selection", fmt.Errorf("%w: current approved routing source unavailable", ErrConflict))
		}
	}

	return nil
}
