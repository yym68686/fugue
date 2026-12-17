package routeartifact

import (
	"fmt"
	"sync"
	"testing"

	"fugue/internal/model"
	"fugue/internal/platformsafety"
	"fugue/internal/testkit"
)

func TestSingleConsumerRebuildsEvictedReleaseAndChecksCurrentAuthority(t *testing.T) {
	var projector ReleaseProjector
	parent, child, assignment, release, keys := releaseFixture(t)
	first, err := projector.ProjectRelease(parent, child, assignment, release, keys)
	if err != nil {
		t.Fatal(err)
	}
	originalHost := first.Routes[0].Hostname
	first.Routes[0].Hostname = "changed.example.test"
	first.TrafficRelease.EdgeGroupIDs[0] = "changed"
	key, ok := releaseProjectionCacheKey(parent, child, assignment.ScopeKey)
	if !ok || len(projector.entries) != 1 {
		t.Fatal("no projection was cached for the signed release")
	}
	for i := 0; i < 8; i++ {
		nextParent, nextAssignment, nextRelease := parent, assignment, release
		nextParent.ID = fmt.Sprintf("successor-%d", i)
		nextParent = testkit.Must(platformsafety.SignPlatformArtifact(nextParent, keys))(t)
		nextAssignment.ReleaseSetID = nextParent.ID
		nextRelease.ArtifactID = nextParent.ID
		got, err := projector.ProjectRelease(nextParent, child, nextAssignment, nextRelease, keys)
		if err != nil {
			t.Fatal(err)
		}
		if got.TrafficRelease.ReleaseSetID != nextParent.ID {
			t.Fatal("successor used stale parent")
		}
		if _, retained := projector.get(key); retained || len(projector.entries) != 1 {
			t.Fatal("single consumer retained superseded route tables")
		}
	}
	rolledBack, err := projector.ProjectRelease(parent, child, assignment, release, keys)
	if err != nil || rolledBack.Routes[0].Hostname != originalHost || rolledBack.TrafficRelease.ReleaseSetID != parent.ID {
		t.Fatalf("failed to reproject the predecessor: %v", err)
	}
	release.FencingToken++
	if _, err := projector.ProjectRelease(parent, child, assignment, release, keys); err == nil {
		t.Fatal("a hit authorized a stale assignment")
	}
	assignment.FencingToken = release.FencingToken
	rebound, err := projector.ProjectRelease(parent, child, assignment, release, keys)
	if err != nil || rebound.TrafficRelease.FencingToken != release.FencingToken {
		t.Fatalf("cached result failed to bind the new fence: %v", err)
	}
	child.Content["routes"] = []any{}
	if _, err := projector.ProjectRelease(parent, child, assignment, release, keys); err == nil {
		t.Fatal("cached result bypassed the changed signed content")
	}
}

func TestConcurrentConsumerProjectionOwnsEveryResult(t *testing.T) {
	parent, child, assignment, release, keys := releaseFixture(t)
	var projector ReleaseProjector
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 12; i++ {
		wg.Go(func() {
			<-start
			view, err := projector.ProjectRelease(parent, child, assignment, release, keys)
			if err != nil {
				t.Error(err)
				return
			}
			if view.Routes[0].Hostname != "app.example.test" || view.CachePolicies[0].ID != "assets" {
				t.Error("another consumer modified a shared route")
			}
			view.Routes[0].Hostname = "changed.example.test"
			view.CachePolicies[0].ID = "local"
			view.TrafficRelease.EdgeGroupIDs[0] = "local"
		})
	}
	close(start)
	wg.Wait()
	if len(projector.entries) != 1 {
		t.Fatal("concurrent projection missed the single publication")
	}
	for _, entry := range projector.entries {
		if entry.snapshot.TrafficRelease != nil || entry.snapshot.Routes[0].Hostname != "app.example.test" {
			t.Fatal("caller-specific state escaped into the shared projection")
		}
	}
}

func TestMultiReleaseProjectionCacheStillEvictsInOrder(t *testing.T) {
	projector := ReleaseProjector{limit: 2}
	for i := byte(1); i <= 4; i++ {
		projector.put([32]byte{i}, cachedReleaseProjection{snapshot: model.EdgeRouteIntentSnapshot{Generation: fmt.Sprint(i)}})
	}
	if len(projector.entries) != 2 {
		t.Fatal("multi-release projection budget changed")
	}
	for _, id := range []byte{3, 4} {
		if got, ok := projector.get([32]byte{id}); !ok || got.snapshot.Generation != fmt.Sprint(id) {
			t.Fatal("newer projection evicted before older release")
		}
	}
}
