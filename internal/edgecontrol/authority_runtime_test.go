package edgecontrol

import (
	"bytes"
	"context"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"fugue/internal/trafficbinding"
	"strings"
	"testing"
	"time"
)

type changingTrafficSource struct {
	snapshots []model.EdgeRouteIntentSnapshot
	calls     int
}

func TestRepeatedRouteFetchDelayIsBounded(t *testing.T) {
	const cadence = 30 * time.Second
	var delay time.Duration
	for _, want := range []time.Duration{cadence, 2 * cadence, 4 * cadence, 4 * cadence} {
		delay = routeFetchDelay(cadence, delay, ErrRouteIntentFetch)
		if delay != want {
			t.Fatalf("delay=%v want=%v", delay, want)
		}
	}
	for _, err := range []error{nil, ErrRouteIntentCredential, ErrRouteIntentVersionBinding, ErrRouteIntentUnauthorized} {
		if routeFetchDelay(cadence, delay, err) != cadence {
			t.Fatalf("carried source outage into %v", err)
		}
	}
	if got := routeFetchDelay(5*time.Minute, 5*time.Minute, ErrRouteIntentFetch); got != 5*time.Minute {
		t.Fatal(got)
	}
}

type failingAuthoritySource struct{}

func (failingAuthoritySource) FetchRouteIntents(context.Context) (model.EdgeRouteIntentSnapshot, error) {
	return model.EdgeRouteIntentSnapshot{}, ErrRouteIntentFetch
}

func TestAuthorityBackoffStopsImmediatelyOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := AuthorityRuntime{RouteIntents: failingAuthoritySource{}}
	calls := 0
	if err := r.Run(ctx, time.Hour, func(o AuthorityRuntimeObservation) { calls++; cancel() }); err != nil || calls != 1 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}

func (s *changingTrafficSource) FetchRouteIntents(context.Context) (model.EdgeRouteIntentSnapshot, error) {
	i := min(s.calls, len(s.snapshots)-1)
	s.calls++
	return s.snapshots[i], nil
}

func TestAuthorityRuntimeRechecksTrafficReleaseAndNeverDowngradesToLegacy(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	group := "edge-group-country-de"
	state, err := OpenPersistentGroupStore(privateStateDir(t))
	mustNoErr(t, err)
	testkit.NoErr(t, state.StoreGroupInventoryCAS(ctx, group, 0, groupInventoryFixture(group, "a", "epoch", "inventory", false)))
	dir := privateFixtureDir(t)
	writeGroupSigningFixture(t, dir, group, bytes.Repeat([]byte{0x33}, 32), now)
	signer, err := NewProjectedGroupBundleSigner(dir, 30*time.Minute)
	mustNoErr(t, err)
	snapshot := routeIntentFixture()
	source := &changingTrafficSource{snapshots: []model.EdgeRouteIntentSnapshot{snapshot}}
	runtime := &AuthorityRuntime{RouteIntents: source, Compiler: GroupShadowCompiler{Inventory: state, Ledger: state, Now: func() time.Time { return now }}, Publisher: GroupAuthorityPublisher{Store: state, Signer: signer, Now: func() time.Time { return now }}, GroupIDs: []string{group}}
	first, _, err := runtime.RunOnce(ctx)
	testkit.Requiref(t, !(err != nil || first.Published.Published != 1), "baseline: %+v %v", first, err)
	before, err := state.ReadGroupAuthority(ctx, group)
	mustNoErr(t, err)
	d := "sha256:" + strings.Repeat("a", 64)
	b := &model.TrafficReleaseBinding{Schema: trafficbinding.Schema, ReleaseSetID: "parent", ReleaseSetDigest: d, ReleaseSetGeneration: "parent-gen", RouteArtifactID: "route", RouteArtifactDigest: d, RouteArtifactGeneration: snapshot.Generation, RouteArtifactSequence: 1, ReleaseID: "release", ReleaseChannel: "gray", FencingToken: 4, ScopeKey: "global", IntentDigest: d, PolicyDigest: d, InputSnapshotDigest: d, CompilerVersion: "compiler", ProjectionDigest: trafficbinding.ProjectionDigest(snapshot), CanaryRuleRef: "cohort=first", EdgeGroupIDs: []string{group}}
	snapshot.TrafficRelease = b
	superseded := snapshot
	superseded.TrafficRelease = trafficbinding.Clone(b)
	superseded.TrafficRelease.FencingToken++
	source.snapshots, source.calls = []model.EdgeRouteIntentSnapshot{snapshot, superseded}, 0
	if _, _, err = runtime.RunOnce(ctx); err == nil || !strings.Contains(err.Error(), "changed before") {
		t.Fatal("superseded release published", err)
	}
	after, err := state.ReadGroupAuthority(ctx, group)
	testkit.Require(t, !(err != nil || after.Published.Bundle.Version != before.Published.Bundle.Version), "failed confirmation changed serving")
	source.snapshots, source.calls = []model.EdgeRouteIntentSnapshot{snapshot}, 0
	active, _, err := runtime.RunOnce(ctx)
	testkit.Requiref(t, !(err != nil || active.Published.Published != 1), "bound release: %+v %v", active, err)
	before, err = state.ReadGroupAuthority(ctx, group)
	testkit.Require(t, !(err != nil || before.Published.Bundle.TrafficRelease == nil), "missing serving provenance")
	legacy := snapshot
	legacy.TrafficRelease = nil
	source.snapshots, source.calls = []model.EdgeRouteIntentSnapshot{legacy}, 0
	failed, _, err := runtime.RunOnce(ctx)
	testkit.Requiref(t, !(err != nil || failed.Published.Failed != 1), "legacy downgrade: %+v %v", failed, err)
	after, err = state.ReadGroupAuthority(ctx, group)
	testkit.Require(t, !(err != nil || after.Published.Bundle.Version != before.Published.Bundle.Version), "legacy source replaced bound serving artifact")
	receipts := reconcileSnapshot(t, runtime)["receipts"].([]authorityReconcileReceipt)
	testkit.Require(t, !(len(receipts) != 4 || receipts[0].Outcome != "published" || receipts[1].Outcome != "failed" || receipts[1].Phases[len(receipts[1].Phases)-1].ErrorClass != "input_changed" || receipts[1].Source.Fence != 4 || receipts[1].Rechecked.Fence != 5 || receipts[2].Outcome != "published" || receipts[3].Outcome != "publication_failed" || receipts[3].PublicationFailure == ""), "original reconcile decisions not retained", receipts)
}

func TestAuthorityRuntimeSkipsStableInputsUntilRefresh(t *testing.T) {
	runtime := &AuthorityRuntime{lastRouteIntentGen: "route-1", lastInventoryDigest: "inventory-1", lastInventoryKnown: true, lastReconcileAt: time.Date(2026, 9, 7, 0, 0, 0, 0, time.UTC), hasBatch: true}
	testkit.Require(t, runtime.cachedBatchValid("route-1", "inventory-1", true, runtime.lastReconcileAt.Add(4*time.Minute+59*time.Second)) == true, "stable inputs should use the cached batch before the refresh interval")
	testkit.Require(t, !runtime.cachedBatchValid("route-1", "inventory-1", true, runtime.lastReconcileAt.Add(authorityRuntimeRefreshInterval)), "cached batch must refresh at the bounded interval")
	testkit.Require(t, !runtime.cachedBatchValid("route-2", "inventory-1", true, runtime.lastReconcileAt.Add(time.Minute)), "route intent changes must force reconciliation")
	testkit.Require(t, !runtime.cachedBatchValid("route-1", "inventory-2", true, runtime.lastReconcileAt.Add(time.Minute)), "inventory changes must force reconciliation")
	testkit.Require(t, !runtime.cachedBatchValid("route-1", "inventory-1", false, runtime.lastReconcileAt.Add(time.Minute)), "unknown inventory must never use a cached batch")
}
