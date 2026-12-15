package api

import (
	"context"
	"errors"
	"reflect"
	"regexp"
	"sort"
	"time"

	"fugue/internal/edgetopology"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
	"fugue/internal/routeartifact"
	"fugue/internal/store"
	"fugue/internal/trafficbinding"
)

var trafficSourceGroup = regexp.MustCompile(edgetopology.AuthorityIDPattern)
var errTrafficSourceChanged = errors.New("traffic release changed during route observation")

// Keep the caller-facing error stable. Only bounded stage codes and the
// store's redacted observation are available to the HTTP diagnostic log.
type routeSourceError struct {
	reason string
	input  store.PlatformInputReadFailure
	cause  error
}

func (e routeSourceError) Error() string { return "traffic release route source is unavailable" }
func (e routeSourceError) Unwrap() error { return e.cause }

func (s *Server) logRouteIntentFailure(group string, err error) {
	if s.log == nil {
		return
	}
	var rejection routeSourceError
	switch {
	case errors.As(err, &rejection):
	case errors.Is(err, errTrafficSourceChanged):
		rejection.reason = "release_changed"
	case errors.Is(err, context.DeadlineExceeded):
		rejection.reason = "deadline"
	case errors.Is(err, context.Canceled):
		return
	case err == nil:
		rejection.reason = "no_publication"
	default:
		rejection.reason = "release_selection"
	}
	f := rejection.input
	s.log.Printf("route intent unavailable group=%s reason=%s phase=%s check=%s relation=%s key_hash=%s class=%s sqlstate=%s changed_fields=%v", group, rejection.reason, f.Phase, f.Check, f.Relation, f.KeyHash, f.ErrorClass, f.SQLState, f.ChangedFields)
}

// The serving HTTP read consumes the complete selected publication's input
// proof, then repeats the original authority/topology observation using a new
// immutable-body cache. Metadata-only assignment selection stays independent:
// an unrelated cold candidate is not authority to reject a serving request.
func (s *Server) edgeRouteIntentSnapshotForRead(ctx context.Context, group, scope string) (model.EdgeRouteIntentSnapshot, platformconfig.RouteTransition, bool, error) {
	var reads []store.PlatformInputReadSelection
	beforeSession := newConsumerArtifactReader(s.store.NewPlatformArtifactReadOnlySessionContext(ctx))
	before, found, err := s.trafficRouteSourceWithInputCapture(ctx, group, scope, beforeSession, nil, func(r []store.PlatformInputReadSelection) { reads = r })
	if err != nil || !found {
		return before, platformconfig.RouteTransition{}, found, err
	}
	if failure, err := s.store.CheckPlatformInputReadObserved(ctx, reads); err != nil {
		return model.EdgeRouteIntentSnapshot{}, platformconfig.RouteTransition{}, true, routeSourceError{reason: "input_admission", input: failure, cause: err}
	}
	dispatch, err := s.routeDispatch(ctx, group, before, reads, beforeSession)
	if err != nil {
		return model.EdgeRouteIntentSnapshot{}, platformconfig.RouteTransition{}, true, routeSourceError{reason: "dispatch", cause: err}
	}
	var freshReads []store.PlatformInputReadSelection
	afterSession := s.store.NewPlatformArtifactReadOnlySessionContext(ctx)
	after, found, err := s.trafficRouteSourceWithInputCapture(ctx, group, scope, newConsumerArtifactReader(afterSession), nil, func(r []store.PlatformInputReadSelection) { freshReads = r })
	if err != nil {
		return model.EdgeRouteIntentSnapshot{}, platformconfig.RouteTransition{}, true, err
	}
	if !found || !reflect.DeepEqual(before, after) || !reflect.DeepEqual(reads, freshReads) {
		return model.EdgeRouteIntentSnapshot{}, platformconfig.RouteTransition{}, true, errTrafficSourceChanged
	}
	if err := ctx.Err(); err != nil {
		return model.EdgeRouteIntentSnapshot{}, platformconfig.RouteTransition{}, true, err
	}
	return after, dispatch, true, nil
}

// A release selection is authoritative even when it cannot yet be consumed.
// Returning an error preserves the consumer's serving artifact instead of
// reinterpreting a broken or unprepared release as permission to read business
// tables. The bootstrap fallback is consulted only when no release selects us.
func (s *Server) edgeRouteIntentSnapshotFromTrafficRelease(group string) (model.EdgeRouteIntentSnapshot, bool, error) {
	return s.edgeRouteIntentSnapshotFromTrafficReleaseWithReader(group, newConsumerArtifactReader(s.store.GetPlatformArtifactReadOnly))
}

func (s *Server) edgeRouteIntentSnapshotFromTrafficReleaseWithReader(group string, readArtifact func(string) (model.PlatformArtifact, error)) (model.EdgeRouteIntentSnapshot, bool, error) {
	return s.edgeRouteIntentSnapshotFromTrafficScope(group, trafficRouteScope(group), readArtifact)
}

func (s *Server) edgeRouteIntentSnapshotFromTrafficScope(group, scope string, readArtifact func(string) (model.PlatformArtifact, error)) (model.EdgeRouteIntentSnapshot, bool, error) {
	return s.edgeRouteIntentSnapshotFromTrafficScopeWithBindingReader(group, scope, readArtifact, nil)
}

// A non-nil binding reader is used only by assignment selection, which needs
// provenance rather than a route table. The ordinary source path always
// returns a complete projection. Both paths perform the same fresh authority
// and topology reads, including the final publication-change check.
func (s *Server) edgeRouteIntentSnapshotFromTrafficScopeWithBindingReader(group, scope string, readArtifact func(string) (model.PlatformArtifact, error), readBinding routeartifact.BindingReader) (model.EdgeRouteIntentSnapshot, bool, error) {
	return s.trafficRouteSourceWithInputCapture(context.Background(), group, scope, readArtifact, readBinding, nil)
}

func (s *Server) trafficRouteSourceWithInputCapture(ctx context.Context, group, scope string, readArtifact func(string) (model.PlatformArtifact, error), readBinding routeartifact.BindingReader, capture func([]store.PlatformInputReadSelection)) (model.EdgeRouteIntentSnapshot, bool, error) {
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return model.EdgeRouteIntentSnapshot{}, true, err
		}
		snapshot, found, err := s.observeTrafficRouteSourceWithInputCapture(ctx, group, scope, readArtifact, readBinding, capture)
		if !errors.Is(err, errTrafficSourceChanged) || attempt == 2 {
			return snapshot, found, err
		}
	}
}

func (s *Server) observeTrafficRouteSourceWithInputCapture(ctx context.Context, group, scope string, readArtifact func(string) (model.PlatformArtifact, error), readBinding routeartifact.BindingReader, capture func([]store.PlatformInputReadSelection)) (model.EdgeRouteIntentSnapshot, bool, error) {
	defer s.observeOperation("traffic-source")()
	parent, release, found, err := s.selectTrafficRouteReleaseInScopeWithReader(ctx, group, scope, readArtifact, nil)
	if err != nil || !found {
		return model.EdgeRouteIntentSnapshot{}, found, err
	}
	fail := func(reason string) (model.EdgeRouteIntentSnapshot, bool, error) {
		return model.EdgeRouteIntentSnapshot{}, true, routeSourceError{reason: reason}
	}
	if !validateReleaseSetReferences(parent, readArtifact).Pass {
		return fail("release_references")
	}
	var child model.PlatformArtifact
	var latest model.PlatformExpectedConsumerSet
	var reads []store.PlatformInputReadSelection
	// Every member of the signed publication role must be prepared. An ordinary
	// traffic release still requires route, DNS and TLS membership.
	kinds, err := platformconfig.ValidateReleaseComposition(parent)
	if err != nil {
		return fail("release_composition")
	}
	for _, kind := range kinds {
		artifact, err := consumerAssignmentChild(parent, kind, readArtifact)
		if err != nil || artifact.ScopeKey != parent.ScopeKey || s.store.VerifyPlatformArtifactIntegrity(artifact) != nil {
			return fail("child_integrity")
		}
		sets, err := s.store.ListPlatformExpectedConsumerSetsContext(ctx, model.PlatformExpectedConsumerSetFilter{ReleaseSetID: parent.ID, ArtifactReleaseID: release.ID, ArtifactKind: kind, ScopeKey: parent.ScopeKey})
		if err != nil {
			return fail("consumer_lookup")
		}
		var set model.PlatformExpectedConsumerSet
		for _, candidate := range sets {
			if candidate.Revision > set.Revision {
				set = candidate
			}
		}
		if set.ID == "" || set.ExpectedGeneration != artifact.Generation {
			return fail("consumer_generation")
		}
		if platformcontrol.ValidateDeclaredTrafficConsumerSet(parent, set) != nil {
			return fail("consumer_topology")
		}
		component := model.PlatformConsumerComponentEdgeWorker
		if kind == model.PlatformArtifactKindDNSAnswerBundle {
			component = model.PlatformConsumerComponentDNSServer
		}
		member := false
		for _, e := range platformcontrol.ProjectExpectedConsumerOwners(set).Consumers {
			if e.Cohort == group && e.Required && e.Component == component && e.ArtifactKind == kind && e.ScopeKey == parent.ScopeKey && e.ExpectedGeneration == artifact.Generation {
				member = true
				break
			}
		}
		if !member {
			return fail("consumer_membership")
		}
		if capture != nil {
			reads = append(reads, store.PlatformInputReadSelection{ArtifactID: artifact.ID, ContentHash: artifact.ContentHash,
				ParentID: parent.ID, ParentHash: parent.ContentHash, ReleaseID: release.ID, ExpectedConsumerSetID: set.ID})
		}
		if kind == model.PlatformArtifactKindEdgeRouteBundle {
			child, latest = artifact, set
		}
	}
	a := model.PlatformConsumerAssignment{ExpectedConsumerSetID: latest.ID, Revision: latest.Revision, ArtifactReleaseID: release.ID, ReleaseSetID: parent.ID, ArtifactID: child.ID, ArtifactKind: child.ArtifactKind, ScopeKey: parent.ScopeKey, ExpectedGeneration: child.Generation, ContentHash: child.ContentHash, GenerationSequence: child.GenerationSequence, FencingToken: release.FencingToken, ReleaseChannel: release.ReleaseChannel}
	var snapshot model.EdgeRouteIntentSnapshot
	if readBinding == nil {
		snapshot, err = routeartifact.ProjectRelease(parent, child, a, release, s.bundleKeyring())
	} else {
		snapshot.TrafficRelease, err = readBinding(parent, child, a, release, s.bundleKeyring())
	}
	if err != nil || trafficbinding.ValidateGroup(snapshot.TrafficRelease, group, true) != nil {
		return fail("route_binding")
	}
	// Publication/rollback can supersede an assignment while its artifacts
	// are read. Never return a mixed release snapshot to the executor.
	current, active, found, err := s.selectTrafficRouteReleaseInScopeWithReader(ctx, group, scope, s.store.NewPlatformArtifactReadOnlySessionContext(ctx), nil)
	if err != nil || !found || active.Status != model.PlatformArtifactReleaseStatusActive {
		return fail("release_recheck")
	}
	if current.ID != parent.ID || current.ContentHash != parent.ContentHash || active.ID != release.ID || active.FencingToken != release.FencingToken || active.CanaryRuleRef != release.CanaryRuleRef {
		return model.EdgeRouteIntentSnapshot{}, true, errTrafficSourceChanged
	}
	if capture != nil {
		capture(reads)
	}
	return snapshot, true, nil
}

// A newer full publication supersedes an older gray lane. Newer canaries
// override full only in their signed cohort; timestamps order cross-lane
// publication, whereas each lane retains its own independent fencing token.
func (s *Server) selectTrafficRouteRelease(group string) (model.PlatformArtifact, model.PlatformArtifactRelease, bool, error) {
	return s.selectTrafficRouteReleaseInScope(group, trafficRouteScope(group))
}

func trafficRouteScope(group string) string {
	if cell := platformcontrol.ConsumerAuthorityID(group); cell != "" {
		return platformconfig.AuthorityCellScope(cell)
	}
	return "global"
}

func (s *Server) selectTrafficRouteReleaseInScope(group, scope string) (model.PlatformArtifact, model.PlatformArtifactRelease, bool, error) {
	return s.selectTrafficRouteReleaseInScopeContext(context.Background(), group, scope)
}

func (s *Server) selectTrafficRouteReleaseInScopeContext(ctx context.Context, group, scope string) (model.PlatformArtifact, model.PlatformArtifactRelease, bool, error) {
	return s.selectTrafficRouteReleaseInScopeObserved(ctx, group, scope, nil)
}

func (s *Server) selectTrafficRouteReleaseInScopeObserved(ctx context.Context, group, scope string, timing *consumerSelectionRead) (model.PlatformArtifact, model.PlatformArtifactRelease, bool, error) {
	return s.selectTrafficRouteReleaseInScopeWithReader(ctx, group, scope, nil, timing)
}

func (s *Server) selectTrafficRouteReleaseInScopeWithReader(ctx context.Context, group, scope string, readArtifact func(string) (model.PlatformArtifact, error), timing *consumerSelectionRead) (model.PlatformArtifact, model.PlatformArtifactRelease, bool, error) {
	type candidate struct {
		parent  model.PlatformArtifact
		release model.PlatformArtifactRelease
	}
	candidates := []candidate{}
	fail := func() (model.PlatformArtifact, model.PlatformArtifactRelease, bool, error) {
		return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, true, errors.New("traffic route release selection invalid")
	}
	if group == "" || len(group) > 128 || !trafficSourceGroup.MatchString(group) || (scope != "global" && scope != trafficRouteScope(group)) {
		return fail()
	}
	for _, channel := range []string{model.PlatformArtifactReleaseChannelFull, model.PlatformArtifactReleaseChannelGray} {
		var lane *consumerSelectionLaneRead
		if timing != nil {
			lane = &timing.Full
			if channel == model.PlatformArtifactReleaseChannelGray {
				lane = &timing.Gray
			}
			lane.Started = time.Now().UTC()
		}
		parent, release, found, err := s.store.GetActivePlatformArtifactWithReaderContext(ctx, model.PlatformArtifactKindReleaseSet, scope, channel, readArtifact)
		if lane != nil {
			lane.Returned = time.Now().UTC()
			if err == nil && found {
				lane.ReleaseHash = captureIdentityHash(release.ID)
			}
		}
		if err != nil {
			return fail()
		}
		if found {
			candidates = append(candidates, candidate{parent, release})
		}
	}
	if timing != nil {
		timing.CohortHash = captureIdentityHash(group)
	}
	sort.SliceStable(candidates, func(i, j int) bool { return candidates[i].release.ReleasedAt.After(candidates[j].release.ReleasedAt) })
	for _, c := range candidates {
		parent, release := c.parent, c.release
		if parent.ScopeKey != scope || release.ScopeKey != scope || parent.Status != model.PlatformArtifactStatusValidated || s.store.VerifyPlatformArtifactIntegrity(parent) != nil || release.ReleasedAt.IsZero() {
			return fail()
		}
		if scope != "global" {
			topology, err := platformconfig.TrafficConsumersFromRelease(parent)
			if err != nil || topology == nil || topology.AuthorityCellID != group {
				return fail()
			}
		}
		if release.ReleaseChannel == model.PlatformArtifactReleaseChannelGray {
			groups, err := platformconfig.ResolveTrafficCanary(parent, release.CanaryRuleRef)
			if err != nil {
				return fail()
			}
			if !platformconfig.TrafficCanaryContains(groups, group) {
				continue
			}
		}
		return parent, release, true, nil
	}
	return model.PlatformArtifact{}, model.PlatformArtifactRelease{}, false, nil
}
