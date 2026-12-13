package api

import (
	"context"
	"errors"
	"maps"
	"math"
	"reflect"
	"slices"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformcontrol"
	"fugue/internal/routeartifact"
	"fugue/internal/store"
)

func consumerInputReadAuthorityChanged(ctx context.Context, err error) bool {
	detail := consumerInputReadFailureFromContext(ctx)
	return errors.Is(err, store.ErrConflict) && detail != nil &&
		(detail.Stage == "assignment_changed" || detail.Stage == "parent_changed")
}

func consumerInputReadSelection(item consumerArtifactLookup, parent model.PlatformArtifact) store.PlatformInputReadSelection {
	return store.PlatformInputReadSelection{ArtifactID: item.Artifact.ID, ContentHash: item.Artifact.ContentHash,
		ParentID: parent.ID, ParentHash: parent.ContentHash, ReleaseID: item.Release.ID, ExpectedConsumerSetID: item.Assignment.ExpectedConsumerSetID}
}

// A DNS source observation returns dynamic publications in addition to the
// signed DNS artifact's fixed dependencies. Bind EVERY returned publication to
// its original digest/release in one complete input proof; never concatenate
// closure fragments from the observer's independent snapshots.
func dnsSourceInputReadSelections(snapshot model.PlatformDNSRouteSourceSnapshot) []store.PlatformInputReadSelection {
	reads := []store.PlatformInputReadSelection{}
	for _, scope := range snapshot.Scopes {
		for _, p := range scope.Publications {
			parent := store.PlatformInputReadSelection{ArtifactID: p.Parent.ID, ContentHash: p.Parent.ContentHash, ReleaseID: p.Release.ID}
			if p.LKG != nil {
				parent.LKGKind, parent.LKGScope, parent.LKG = p.LKG.ArtifactKind, p.LKG.ScopeKey, p.LKG
			}
			reads = append(reads, parent,
				store.PlatformInputReadSelection{ArtifactID: p.Route.ID, ContentHash: p.Route.ContentHash},
				store.PlatformInputReadSelection{ArtifactID: p.TLS.ID, ContentHash: p.TLS.ContentHash},
				store.PlatformInputReadSelection{ArtifactID: p.ProducerPolicy.ID, ContentHash: p.ProducerPolicy.ContentHash, ReleaseID: p.ProducerRelease.ID})
		}
	}
	return reads
}

// Check only the actually selected responses, after serving/canary filtering.
// The shared assignment resolver remains metadata-only: a cold shadow cannot
// turn a valid serving-only request into a blanket outage. A fresh resolver,
// including a fresh immutable-body cache, then rechecks ordinary authority.
func (s *Server) checkConsumerInputReads(ctx context.Context, claims platformcontrol.PlatformComponentIdentityClaims, selected []consumerArtifactLookup, read func(string) (model.PlatformArtifact, error), servingOnly bool) error {
	return s.checkConsumerInputReadsWithLoader(ctx, claims, selected, read, servingOnly, s.store.NewPlatformArtifactReadOnlySessionContext(ctx))
}

func (s *Server) checkConsumerInputReadsWithLoader(ctx context.Context, claims platformcontrol.PlatformComponentIdentityClaims, selected []consumerArtifactLookup, read func(string) (model.PlatformArtifact, error), servingOnly bool, load func(string) (model.PlatformArtifact, error)) error {
	return s.checkConsumerInputReadsWithResolver(ctx, claims, selected, read, servingOnly, load, func(read func(string) (model.PlatformArtifact, error)) ([]consumerArtifactLookup, error) {
		return s.resolveConsumerAssignmentLanes(ctx, claims, read, servingOnly)
	})
}

func (s *Server) checkConsumerInputReadsWithResolver(ctx context.Context, claims platformcontrol.PlatformComponentIdentityClaims, selected []consumerArtifactLookup, read func(string) (model.PlatformArtifact, error), servingOnly bool, load func(string) (model.PlatformArtifact, error), resolve func(func(string) (model.PlatformArtifact, error)) ([]consumerArtifactLookup, error)) error {
	reads := make([]store.PlatformInputReadSelection, 0, len(selected))
	parents := make([]model.PlatformArtifact, 0, len(selected))
	for _, item := range selected {
		parent, err := read(item.Assignment.ReleaseSetID)
		if err != nil {
			observeConsumerInputReadFailure(ctx, "selected_parent_read", store.PlatformInputReadFailure{}, nil, nil)
			return err
		}
		parents = append(parents, parent)
		reads = append(reads, consumerInputReadSelection(item, parent))
	}
	if detail, err := s.store.CheckPlatformInputReadObserved(ctx, reads); err != nil {
		observeConsumerInputReadFailure(ctx, "store_input_read", detail, nil, nil)
		return err
	}
	freshRead := newConsumerArtifactReader(load)
	freshBindings := routeartifact.NewRequestBindingReader()
	current, err := resolve(freshRead)
	if err != nil {
		observeConsumerInputReadFailure(ctx, "fresh_authority_resolve", store.PlatformInputReadFailure{}, nil, nil)
		return err
	}
	// Several owners can share a channel and kind. Use that pair only to narrow
	// the search and still require equality of the entire freshly read lookup.
	type lane struct{ kind, channel string }
	lanes := make(map[lane][]int, len(current))
	for i, item := range current {
		key := lane{item.Assignment.ArtifactKind, item.Assignment.ReleaseChannel}
		lanes[key] = append(lanes[key], i)
	}
	for i, before := range selected {
		candidates := lanes[lane{before.Assignment.ArtifactKind, before.Assignment.ReleaseChannel}]
		var match *consumerArtifactLookup
		for _, j := range candidates {
			if equalConsumerArtifactLookup(before, current[j]) {
				match = &current[j]
				break
			}
		}
		if match == nil {
			stage := "assignment_absent"
			var sameLane *consumerArtifactLookup
			if len(candidates) > 0 {
				stage = "assignment_changed"
				sameLane = &current[candidates[0]]
			}
			observeConsumerInputReadFailure(ctx, stage, store.PlatformInputReadFailure{}, &before, sameLane)
			return store.ErrConflict
		}
		after := *match
		parent, err := freshRead(after.Assignment.ReleaseSetID)
		if err != nil || !equalPlatformArtifact(parent, parents[i]) {
			stage := "parent_changed"
			if err != nil {
				stage = "fresh_parent_read"
			}
			observeConsumerInputReadFailure(ctx, stage, store.PlatformInputReadFailure{}, nil, nil)
			return store.ErrConflict
		}
		if servingOnly {
			set, err := s.store.GetPlatformExpectedConsumerSetContext(ctx, after.Assignment.ExpectedConsumerSetID)
			if err != nil {
				observeConsumerInputReadFailure(ctx, "fresh_expected_set", store.PlatformInputReadFailure{}, nil, nil)
				return err
			}
			group := ""
			for _, c := range platformcontrol.ProjectExpectedConsumerOwners(set).Consumers {
				if platformcontrol.ExpectedConsumerIdentityMatches(c, claims) {
					group = c.Cohort
					break
				}
			}
			var observe consumerInputSelectionObserver
			var observation consumerSelectionRead
			var timing *consumerSelectionRead
			if claims.Component == model.PlatformConsumerComponentDNSServer {
				timing = &observation
				observe = func(comparison *capturePublicationPair, fields ...string) {
					observeConsumerInputSelectionFailure(ctx, comparison, fields...)
				}
			}
			ok, dnsPublicationChanged, err := s.checkConsumerAssignmentSelection(after, group, freshRead, freshBindings, observe, timing)
			if err != nil || !ok {
				stage := "serving_not_selected"
				if err != nil {
					stage = "serving_selection_read"
				} else if timing != nil {
					recordConsumerSelectionRead(ctx, after.Assignment, observation, true)
				}
				observeConsumerInputReadFailure(ctx, stage, store.PlatformInputReadFailure{}, nil, nil)
				if err == nil && dnsPublicationChanged && claims.Component == model.PlatformConsumerComponentDNSServer {
					return errConsumerDNSPublicationChanged
				}
				return store.ErrConflict
			}
		}
	}
	return nil
}

func equalConsumerArtifactLookup(a, b consumerArtifactLookup) bool {
	return equalPlatformConsumerAssignment(a.Assignment, b.Assignment) &&
		equalPlatformArtifactRelease(a.Release, b.Release) &&
		equalPlatformArtifact(a.Artifact, b.Artifact)
}

func equalPlatformConsumerAssignment(a, b model.PlatformConsumerAssignment) bool {
	return a.ExpectedConsumerSetID == b.ExpectedConsumerSetID &&
		a.ReleaseSetID == b.ReleaseSetID &&
		a.ArtifactReleaseID == b.ArtifactReleaseID &&
		a.ArtifactKind == b.ArtifactKind &&
		a.ScopeKey == b.ScopeKey &&
		a.ExpectedGeneration == b.ExpectedGeneration &&
		a.Revision == b.Revision &&
		a.ArtifactID == b.ArtifactID &&
		a.ContentHash == b.ContentHash &&
		a.GenerationSequence == b.GenerationSequence &&
		a.ReleaseChannel == b.ReleaseChannel &&
		a.FencingToken == b.FencingToken &&
		a.ExpectedProtocolVersion == b.ExpectedProtocolVersion &&
		a.ExpectedSchemaVersion == b.ExpectedSchemaVersion &&
		equalStringSliceExact(a.CompatibilityCapabilities, b.CompatibilityCapabilities) &&
		equalTimeExact(a.HeartbeatDeadline, b.HeartbeatDeadline) &&
		equalTimeExact(a.ConvergenceDeadline, b.ConvergenceDeadline)
}

func equalPlatformArtifactRelease(a, b model.PlatformArtifactRelease) bool {
	return a.ID == b.ID &&
		a.ArtifactID == b.ArtifactID &&
		a.ArtifactKind == b.ArtifactKind &&
		a.Scope == b.Scope &&
		a.ScopeKey == b.ScopeKey &&
		a.Generation == b.Generation &&
		a.ReleaseChannel == b.ReleaseChannel &&
		a.Status == b.Status &&
		a.LaneKey == b.LaneKey &&
		a.FencingToken == b.FencingToken &&
		a.Version == b.Version &&
		a.IdempotencyKey == b.IdempotencyKey &&
		a.CandidateGeneration == b.CandidateGeneration &&
		a.ServingUnverifiedGeneration == b.ServingUnverifiedGeneration &&
		a.VerifiedLKGGeneration == b.VerifiedLKGGeneration &&
		a.PinnedRollbackGeneration == b.PinnedRollbackGeneration &&
		a.VerificationState == b.VerificationState &&
		equalStringMapExact(a.VerificationEvidence, b.VerificationEvidence) &&
		equalTimePtrExact(a.VerifiedAt, b.VerifiedAt) &&
		a.RollbackTargetGeneration == b.RollbackTargetGeneration &&
		a.CanaryRuleRef == b.CanaryRuleRef &&
		a.OverrideMode == b.OverrideMode &&
		equalTimePtrExact(a.OverrideExpiresAt, b.OverrideExpiresAt) &&
		equalStringSliceExact(a.BypassedInvariants, b.BypassedInvariants) &&
		a.Reason == b.Reason &&
		a.ReleasedByType == b.ReleasedByType &&
		a.ReleasedByID == b.ReleasedByID &&
		equalTimeExact(a.ReleasedAt, b.ReleasedAt) &&
		equalTimeExact(a.CreatedAt, b.CreatedAt) &&
		equalTimeExact(a.UpdatedAt, b.UpdatedAt)
}

func equalPlatformArtifact(a, b model.PlatformArtifact) bool {
	return a.ID == b.ID &&
		a.ArtifactKind == b.ArtifactKind &&
		a.Scope == b.Scope &&
		a.ScopeKey == b.ScopeKey &&
		a.SchemaVersion == b.SchemaVersion &&
		a.Generation == b.Generation &&
		a.GenerationSequence == b.GenerationSequence &&
		a.Status == b.Status &&
		a.ContentHash == b.ContentHash &&
		a.CompatibilityFloor == b.CompatibilityFloor &&
		a.CreatedByType == b.CreatedByType &&
		a.CreatedByID == b.CreatedByID &&
		equalPlatformArtifactProvenance(a.Provenance, b.Provenance) &&
		equalTimeExact(a.CreatedAt, b.CreatedAt) &&
		equalTimeExact(a.UpdatedAt, b.UpdatedAt) &&
		equalStringMapExact(a.Metadata, b.Metadata) &&
		equalValidationResultsExact(a.ValidationResults, b.ValidationResults) &&
		equalPlatformContentMap(a.Content, b.Content)
}

func equalPlatformArtifactProvenance(a, b model.PlatformArtifactProvenance) bool {
	return a.Issuer == b.Issuer &&
		a.KeyID == b.KeyID &&
		a.Algorithm == b.Algorithm &&
		a.Signature == b.Signature &&
		equalTimeExact(a.SignedAt, b.SignedAt)
}

func equalValidationResultsExact(a, b []model.PlatformArtifactValidationResult) bool {
	if (a == nil) != (b == nil) || len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name ||
			a[i].Pass != b[i].Pass ||
			a[i].Severity != b[i].Severity ||
			a[i].Message != b[i].Message ||
			!equalStringMapExact(a[i].Evidence, b[i].Evidence) {
			return false
		}
	}
	return true
}

func equalStringSliceExact(a, b []string) bool {
	return (a == nil) == (b == nil) && slices.Equal(a, b)
}

func equalStringMapExact(a, b map[string]string) bool {
	return (a == nil) == (b == nil) && maps.Equal(a, b)
}

func equalTimeExact(a, b time.Time) bool {
	return a == b
}

func equalTimePtrExact(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func equalPlatformContentMap(a, b map[string]any) bool {
	if (a == nil) != (b == nil) || len(a) != len(b) {
		return false
	}
	if a == nil {
		return true
	}
	if reflect.ValueOf(a).Pointer() == reflect.ValueOf(b).Pointer() {
		return true
	}
	for k, va := range a {
		vb, ok := b[k]
		if !ok || !equalPlatformJSONValue(va, vb) {
			return false
		}
	}
	return true
}

func equalPlatformJSONValue(a, b any) bool {
	switch x := a.(type) {
	case map[string]any:
		y, ok := b.(map[string]any)
		return ok && equalPlatformContentMap(x, y)
	case []any:
		y, ok := b.([]any)
		if !ok || (x == nil) != (y == nil) || len(x) != len(y) {
			return false
		}
		for i := range x {
			if !equalPlatformJSONValue(x[i], y[i]) {
				return false
			}
		}
		return true
	case string:
		y, ok := b.(string)
		return ok && x == y
	case float64:
		y, ok := b.(float64)
		return ok && math.Float64bits(x) == math.Float64bits(y)
	case bool:
		y, ok := b.(bool)
		return ok && x == y
	case nil:
		return b == nil
	default:
		return reflect.DeepEqual(a, b)
	}
}
