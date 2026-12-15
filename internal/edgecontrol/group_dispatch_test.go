package edgecontrol

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
	"fugue/internal/trafficbinding"
)

func TestGroupDispatchFencesFullToGrayReader(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	const group = "edge-group-country-us"
	state := testkit.Must(OpenPersistentGroupStore(privateStateDir(t)))(t)
	mustNoErr(t, state.StoreGroupInventoryCAS(ctx, group, 0, groupInventoryFixture(group, "a", "epoch", "inventory", false)))
	compiler := GroupShadowCompiler{Inventory: state, Ledger: state, Now: func() time.Time { return now }}
	signer := &fixtureGroupSigner{keys: map[string][]byte{group: bytes.Repeat([]byte{0x32}, 32)}, validFor: time.Hour}
	publisher := GroupAuthorityPublisher{Store: state, Signer: signer, Now: func() time.Time { return now }}
	d := "sha256:" + strings.Repeat("a", 64)
	snapshot := routeIntentFixture()
	b := &model.TrafficReleaseBinding{Schema: trafficbinding.Schema, ReleaseSetID: "prior", ReleaseSetDigest: d, ReleaseSetGeneration: "prior-gen", RouteArtifactID: "route", RouteArtifactDigest: d, RouteArtifactGeneration: snapshot.Generation, RouteArtifactSequence: 1, ReleaseID: "full-id", ReleaseChannel: "full", FencingToken: 4, ScopeKey: "global", IntentDigest: d, PolicyDigest: d, InputSnapshotDigest: d, CompilerVersion: "compiler", ProjectionDigest: trafficbinding.ProjectionDigest(snapshot)}
	publish := func(b *model.TrafficReleaseBinding) GroupPublishedBundle {
		t.Helper()
		snapshot.TrafficRelease = b
		batch := testkit.Must(compiler.Reconcile(ctx, snapshot, []string{group}))(t)
		result := testkit.Must(publisher.Publish(ctx, batch))(t)
		if result.Published != 1 {
			t.Fatal("publication failed", result)
		}
		return testkit.Must(state.ReadGroupAuthority(ctx, group))(t).Published
	}
	prior := publish(b)
	oldETag := strconv.Quote(prior.Digest)
	gray := trafficbinding.Clone(b)
	gray.ReleaseID, gray.ReleaseSetID, gray.ReleaseChannel = "gray-id", "next", "gray"
	gray.CanaryRuleRef, gray.EdgeGroupIDs = "cohort=first", []string{group}
	gray.RouteArtifactSequence++
	gray.RouteArtifactID = "new-route"
	dispatch := NewGroupDispatch(state)
	observe := func(value string) error {
		h := http.Header{}
		h.Set("X-Fugue-Route-Dispatch", value)
		return dispatch.observe(ctx, group, gray, h, now)
	}
	for _, value := range []string{"", "wait edge-us-1", "wait edge-us-1 gray-id", "wait edge-us-1 full-id extra", "wait * full-id"} {
		if observe(value) == nil {
			t.Fatal("malformed directive accepted", value)
		}
	}
	pending := platformconfig.RouteTransition{Reason: platformconfig.DNSAdoptionPending, HeldEdgeID: "edge-us-1", PreviousReleaseID: b.ReleaseID}
	wait := testkit.Must(pending.Directive())(t)
	testkit.Equal(t, wait, "wait edge-us-1 full-id")
	mustNoErr(t, observe(wait))
	next := publish(gray)
	newETag := strconv.Quote(next.Digest)
	dir := privateFixtureDir(t)
	token := strings.Repeat("r", 48)
	writeGroupReaderFixture(t, dir, group, token, now)
	handler := testkit.Must(NewGroupBundleHandler(GroupBundleHandlerConfig{Dispatch: dispatch, Store: state, GroupIDs: []string{group}, KeyringDir: dir, Now: func() time.Time { return now }}))(t)
	read := func(etag string, code int, wantTag string) {
		t.Helper()
		r := httptest.NewRequest("GET", GroupBundleReadPathV1+"?edge_group_id="+group+"&edge_id=edge-us-1", nil)
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("If-None-Match", etag)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != code || w.Header().Get("ETag") != wantTag {
			t.Fatalf("got %d %s want %d %s", w.Code, w.Header().Get("ETag"), code, wantTag)
		}
		if code == 304 && w.Body.Len() != 0 {
			t.Fatal("wait sent a stale body")
		}
		if wantTag == oldETag && w.Header().Get(GroupBundlePublicationHeader) != strconv.FormatUint(prior.PublicationSequence, 10) {
			t.Fatal("wait mixed predecessor and successor")
		}
	}
	read(oldETag, 304, oldETag)
	read(newETag, 304, newETag)
	read("foreign", 503, "")
	got := testkit.Must(dispatch.selectReader(next, "edge-us-2", oldETag, now))(t)
	if got.Digest != next.Digest {
		t.Fatal("first wave was blocked")
	}
	if _, err := dispatch.selectReader(next, "edge-us-1", oldETag, prior.Bundle.ValidUntil); err == nil {
		t.Fatal("expired predecessor acknowledged")
	}
	recovered := next
	recovered.RecoveryEpoch++
	if _, err := dispatch.selectReader(recovered, "edge-us-1", oldETag, now); err == nil {
		t.Fatal("recovery epoch crossed")
	}
	if _, err := NewGroupDispatch(state).selectReader(next, "edge-us-1", oldETag, now); err == nil {
		t.Fatal("restart assumed DNS confirmation")
	}
	direct := testkit.Must(pending.ObserveDNS(true).Directive())(t)
	testkit.Equal(t, direct, "direct")
	mustNoErr(t, observe(direct))
	read(oldETag, 200, newETag)
	read(newETag, 304, newETag)
	// A repeated wait after an observed handoff must never send the old body.
	mustNoErr(t, observe("wait edge-us-1 full-id"))
	read(newETag, 304, newETag)
	read(oldETag, 503, "")
}
