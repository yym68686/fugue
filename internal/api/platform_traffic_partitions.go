package api

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer/retainedtraffic"
)

type retainedTrafficSource struct {
	parent, route model.PlatformArtifact
	release       model.PlatformArtifactRelease
	lkg           model.PlatformLKGSnapshot
	intent        platformconfig.PlatformIntent
	policy        platformconfig.PolicySnapshot
	snapshot      platformconfig.RuntimeSnapshot
	routes        map[string][]platformconfig.CompiledRoute
	inputs        []model.PlatformArtifact
}

type retainedTrafficSourceReader func() (retainedTrafficSource, error)

// All continuity decisions in one capture use the same complete, twice-read
// proof. Repeating this large read for each guard adds no freshness guarantee:
// publication admission independently rereads the current source and its fence.
func (s *Server) newRetainedTrafficSourceReader(ctx context.Context, scope string) retainedTrafficSourceReader {
	var once sync.Once
	var source retainedTrafficSource
	var err error
	return func() (retainedTrafficSource, error) {
		once.Do(func() { source, err = s.readRetainedTrafficSource(ctx, scope) })
		return source, err
	}
}

func (s *Server) readRetainedTrafficSource(ctx context.Context, scope string) (retainedTrafficSource, error) {
	return s.readBoundTrafficSource(ctx, scope, s.observeRetainedTrafficSource)
}

type trafficSourceObservation func(context.Context, string) (retainedTrafficSource, error)

func (s *Server) readBoundTrafficSource(ctx context.Context, scope string, observe trafficSourceObservation) (retainedTrafficSource, error) {
	source, err := retainedtraffic.ReadBound(ctx, scope, func(ctx context.Context, scope string) (retainedtraffic.Source, error) {
		old, err := observe(ctx, scope)
		return retainedtraffic.Source{
			Parent: old.parent, Route: old.route, Release: old.release, LKG: old.lkg,
			Intent: old.intent, Policy: old.policy, Snapshot: old.snapshot, Routes: old.routes, Inputs: old.inputs,
		}, err
	}, s.store.CheckPlatformInputRead)
	return fromRetainedTrafficSource(source), err
}

func (s *Server) observeRetainedTrafficSource(ctx context.Context, scope string) (retainedTrafficSource, error) {
	return s.observeBoundTrafficSource(ctx, scope, true)
}

var errFullConsumerNotConverged = retainedtraffic.ErrFullConsumerNotConverged

func (s *Server) observeHostedDraftBase(ctx context.Context, scope string) (retainedTrafficSource, error) {
	if scope != platformconfig.GlobalScopeKey {
		return retainedTrafficSource{}, errors.New("scoped path drafts require the selected global base")
	}
	return s.observeBoundTrafficSource(ctx, scope, false)
}

func (s *Server) observeBoundTrafficSource(ctx context.Context, scope string, requireLiveConvergence bool) (retainedTrafficSource, error) {
	source, err := (retainedtraffic.Observer{
		Store: s.store, Keyring: s.bundleKeyring(), CheckConsumers: s.checkReleaseConsumerSets,
	}).Observe(ctx, scope, requireLiveConvergence)
	return fromRetainedTrafficSource(source), err
}

func fromRetainedTrafficSource(source retainedtraffic.Source) retainedTrafficSource {
	return retainedTrafficSource{
		parent: source.Parent, route: source.Route, release: source.Release, lkg: source.LKG,
		intent: source.Intent, policy: source.Policy, snapshot: source.Snapshot,
		routes: source.Routes, inputs: source.Inputs,
	}
}

// The oldest input timestamp is not renewed by capture or by a new publication.
// Neither a recently read old artifact nor its still-live signature is a fresh
// observation of the failed workload.
func (source retainedTrafficSource) expiry(tenant, app string) time.Time {
	expires := source.lkg.ExpiresAt
	cut := func(at time.Time) {
		candidate := at.Add(time.Duration(source.policy.MaxStaleSeconds) * time.Second)
		if at.IsZero() {
			candidate = time.Time{}
		}
		if candidate.Before(expires) {
			expires = candidate
		}
	}
	if source.snapshot.CapturedAt == nil {
		return time.Time{}
	}
	cut(*source.snapshot.CapturedAt)
	for _, part := range source.snapshot.RetainedTrafficPartitions {
		if part.TenantID == tenant && part.AppID == app && part.ExpiresAt.Before(expires) {
			expires = part.ExpiresAt
		}
	}
	origins := map[string]bool{}
	for _, r := range source.intent.Routes {
		if r.TenantID == tenant && r.AppID == app {
			origins[r.OriginRef] = true
		}
	}
	for _, origin := range source.snapshot.Origins {
		if origins[origin.Ref] {
			cut(origin.ObservedAt)
		}
	}
	for _, release := range source.snapshot.Releases {
		if release.TenantID == tenant && release.AppID == app {
			cut(release.ObservedAt)
		}
	}
	return expires
}

// A release keeps its ID when it moves from a revision Service to the
// canonical Service. Continuity may retain an earlier release, but cannot
// republish an earlier Service for a release whose current binding is known.
func retainedTrafficMatchesReleaseOrigins(routes []platformconfig.CompiledRoute, current map[string]platformconfig.ReleaseObservation) bool {
	for _, route := range routes {
		for _, upstream := range route.Upstreams {
			r, ok := current[upstream.ReleaseID]
			if ok && r.TenantID == route.TenantID && r.AppID == route.AppID && r.UpstreamURL != "" && r.UpstreamURL != upstream.UpstreamURL {
				return false
			}
		}
	}
	return true
}

func indexReleaseOrigins(releases []platformconfig.ReleaseObservation) map[string]platformconfig.ReleaseObservation {
	current := make(map[string]platformconfig.ReleaseObservation, len(releases))
	for _, release := range releases {
		current[release.ID] = release
	}
	return current
}

func (s *Server) captureRetainedTrafficPartitions(ctx context.Context, p *platformIntentProjectionResponse, budgets ...time.Duration) {
	s.captureRetainedTrafficPartitionsWithSource(ctx, p, s.newRetainedTrafficSourceReader(ctx, p.Intent.Scope), budgets...)
}

func (s *Server) captureRetainedTrafficPartitionsWithSource(ctx context.Context, p *platformIntentProjectionResponse, readSource retainedTrafficSourceReader, budgets ...time.Duration) {
	if !p.RuntimeSnapshot.IsolateTrafficAvailability {
		return
	}
	bad := map[string][]platformconfig.ReleaseObservation{}
	unavailable := map[string][]platformconfig.ReleaseObservation{}
	for _, r := range p.RuntimeSnapshot.Releases {
		if r.Status != model.EdgeRouteStatusActive {
			key := r.TenantID + "\x00" + r.AppID
			unavailable[key] = append(unavailable[key], r)
		}
	}
	routes := make([]platformconfig.CompiledRoute, 0, len(p.Intent.Routes))
	for _, r := range p.Intent.Routes {
		routes = append(routes, platformconfig.CompiledRoute{RouteIntent: r})
	}
	routes, err := platformconfig.ApplyRoutePolicyConstraints(routes, p.Policy, p.RuntimeSnapshot.CapturedAt)
	if err != nil {
		return // The strict readiness projection reports malformed authority.
	}
	routes, err = platformconfig.ApplyTrafficPolicyConstraints(routes, p.Policy, p.RuntimeSnapshot)
	if err != nil {
		return
	}
	for _, r := range routes {
		if strings.HasPrefix(r.StatusReason, "application traffic partition pending:") {
			key := r.TenantID + "\x00" + r.AppID
			if fact, ok := unavailable[key]; ok {
				bad[key] = fact
			}
		}
	}
	if len(bad) == 0 {
		return
	}
	source, sourceErr := readSource()
	minimumExpiry := p.CapturedAt
	if len(budgets) > 0 && budgets[0] > 0 {
		minimumExpiry = minimumExpiry.Add(budgets[0])
	}
	keys := make([]string, 0, len(bad))
	for key := range bad {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	current := indexReleaseOrigins(p.RuntimeSnapshot.Releases)
	for _, key := range keys {
		facts := bad[key]
		r := facts[0] // Only the owner is used for retention, never a guessed failing release.
		reasons := make([]string, 0, len(facts))
		for _, fact := range facts {
			reasons = append(reasons, "release_id="+fact.ID+" "+fact.StatusReason)
		}
		sort.Strings(reasons)
		issue := platformProjectionIssue{Code: "traffic_partition_pending", Reason: "app_id=" + r.AppID + " unavailable_observations=[" + strings.Join(reasons, "; ") + "]"}
		if sourceErr == nil && retainedTrafficMatchesReleaseOrigins(source.routes[key], current) {
			before, err := platformconfig.TrafficPartitionInputDigest(source.intent, source.policy, r.TenantID, r.AppID)
			after, currentErr := platformconfig.TrafficPartitionInputDigest(p.Intent, p.Policy, r.TenantID, r.AppID)
			expires := source.expiry(r.TenantID, r.AppID)
			if err == nil && currentErr == nil && before == after && expires.After(minimumExpiry) {
				part := platformconfig.RetainedTrafficPartition{AppID: r.AppID, TenantID: r.TenantID, InputDigest: after, Source: model.PlatformPublicationPrecondition{ArtifactID: source.parent.ID, ContentHash: source.parent.ContentHash, ReleaseID: source.release.ID, FencingToken: source.release.FencingToken}, RouteArtifactID: source.route.ID, RouteArtifactDigest: source.route.ContentHash, ObservedAt: p.CapturedAt, ExpiresAt: expires, Routes: platformconfig.NormalizeTrafficPartitionRoutes(source.routes[key])}
				trial := p.RuntimeSnapshot
				trial.RetainedTrafficPartitions = []platformconfig.RetainedTrafficPartition{part}
				routes, err := platformconfig.ResolveRouteOrigins(p.Intent.Routes, trial, p.Policy)
				if err == nil {
					routes, err = platformconfig.ApplyRoutePolicyConstraints(routes, p.Policy, trial.CapturedAt)
				}
				if err == nil {
					_, err = platformconfig.ApplyTrafficPolicyConstraints(routes, p.Policy, trial)
				}
				if err == nil {
					p.RuntimeSnapshot.RetainedTrafficPartitions = append(p.RuntimeSnapshot.RetainedTrafficPartitions, part)
					issue.Code = "traffic_partition_retained"
				}
			}
		}
		p.Issues = append(p.Issues, issue)
		if s.log != nil {
			s.log.Printf("platform traffic partition app=%s unavailable_releases=%d state=%s source_available=%t", r.AppID, len(facts), issue.Code, sourceErr == nil)
		}
	}
}

func (s *Server) validateRetainedTrafficCompilation(ctx context.Context, compiled platformconfig.CompileResult) error {
	parts := compiled.InputSnapshot.RetainedTrafficPartitions
	if len(parts) == 0 {
		return nil
	}
	source, err := s.readRetainedTrafficSource(ctx, compiled.ReleaseSet.Scope)
	if err != nil {
		return err
	}
	handoffs, err := s.validateManagedHandoffCompilation(ctx, compiled, source)
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	for _, part := range parts {
		pin := part.Source
		digest, err := platformconfig.TrafficPartitionInputDigest(source.intent, source.policy, part.TenantID, part.AppID)
		authorized := err == nil && (digest == part.InputDigest || handoffs[part.TenantID+"\x00"+part.AppID])
		if !authorized || pin.ArtifactID != source.parent.ID || pin.ContentHash != source.parent.ContentHash || pin.ReleaseID != source.release.ID || pin.FencingToken != source.release.FencingToken || part.RouteArtifactID != source.route.ID || part.RouteArtifactDigest != source.route.ContentHash || !part.ExpiresAt.After(now) || part.ExpiresAt.After(source.expiry(part.TenantID, part.AppID)) || !reflect.DeepEqual(platformconfig.NormalizeTrafficPartitionRoutes(source.routes[part.TenantID+"\x00"+part.AppID]), part.Routes) {
			return fmt.Errorf("retained traffic partition source, expiry or exact route content changed")
		}
	}
	return nil
}
