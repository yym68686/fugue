package appobservation_test

import (
	"errors"
	"testing"
	"time"

	"fugue/internal/api/internal/appobservation"
	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
)

func TestObservationSequenceIsMonotonic(t *testing.T) {
	t.Parallel()
	cache := appobservation.New(time.Minute, time.Second)
	first := cache.NextSequence()
	second := cache.NextSequence()
	cache.Invalidate()
	third := cache.NextSequence()
	testkit.Requiref(t, first > 0 && first < second && second < third, "observation sequence is not monotonic: %d %d %d", first, second, third)
}

func TestCacheDetachesInputsAndReads(t *testing.T) {
	t.Parallel()
	var cache appobservation.Cache
	const id = "app"
	namespacePresent := true
	observed := appobservation.Evidence{
		NamespacePresent: &namespacePresent,
		EvidenceSources:  []string{"kubernetes"},
	}
	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{Labels: map[string]string{"owner": "app"}},
		Spec: runtime.ManagedAppSpec{
			Source: &model.AppSource{ComposeDependsOn: []string{"db"}},
		},
		Status: runtime.ManagedAppStatus{Conditions: []runtime.ManagedAppCondition{{Type: "Ready"}}},
	}
	input := appobservation.ListEntry{
		Items:     map[string]runtime.ManagedAppObject{id: managed},
		Evidence:  map[string]appobservation.Evidence{id: observed},
		OK:        true,
		ClusterID: "cluster",
		ExpiresAt: time.Now().Add(time.Minute),
	}
	cache.SetApp(id, appobservation.AppEntry{Managed: managed, Evidence: observed, OK: true, ExpiresAt: input.ExpiresAt})
	// Mutating results must leave both the original input and the cached state intact.
	app, hit, _ := cache.GetApp(id)
	testkit.Require(t, hit, "missing direct cache entry")
	app.Managed.Metadata.Labels["owner"] = "caller"
	*app.Evidence.NamespacePresent = false
	testkit.Require(t, !(managed.Metadata.Labels["owner"] != "app" || !namespacePresent), "direct cache result aliases its input")
	cache.SetList(input)
	managed.Metadata.Labels["owner"] = "input"
	managed.Spec.Source.ComposeDependsOn[0] = "input"
	managed.Status.Conditions[0].Type = "input"
	observed.EvidenceSources[0] = "input"
	namespacePresent = false
	delete(input.Items, id)
	delete(input.Evidence, id)

	snapshot, ok, expired := cache.GetObservedList()
	if !ok || expired || snapshot.ManagedCount() != 1 {
		t.Fatalf("expected a fresh list snapshot: ok=%v expired=%v count=%d", ok, expired, snapshot.ManagedCount())
	}
	app = snapshot.App(id)
	app.Managed.Spec.Source.ComposeDependsOn[0] = "caller"
	app.Managed.Status.Conditions[0].Type = "caller"
	app.Evidence.EvidenceSources[0] = "caller"
	*app.Evidence.NamespacePresent = false
	apps := snapshot.ManagedApps()
	apps[id].Metadata.Labels["owner"] = "bulk caller"
	delete(apps, id)
	evidence, exists := snapshot.EvidenceFor(id)
	testkit.Require(t, exists, "missing list evidence")
	evidence.EvidenceSources[0] = "evidence caller"
	for _, entry := range []appobservation.AppEntry{snapshot.App(id), getApp(t, &cache, id)} {
		testkit.Requiref(t, !(entry.Managed.Metadata.Labels["owner"] != "app" ||
			entry.Managed.Spec.Source.ComposeDependsOn[0] != "db" ||
			entry.Managed.Status.Conditions[0].Type != "Ready" ||
			entry.Evidence.EvidenceSources[0] != "kubernetes" || !*entry.Evidence.NamespacePresent), "caller wrote through the cache: %+v", entry)
	}
	cache.SetList(appobservation.ListEntry{OK: true, ClusterID: "cluster", ExpiresAt: input.ExpiresAt})
	if entry := getApp(t, &cache, id); entry.Found {
		t.Fatal("an app omitted by a list refresh still looks present")
	}
}

func TestListBackoffDoesNotBlockInventoryAndInvalidationClearsIt(t *testing.T) {
	t.Parallel()
	var cache appobservation.Cache
	wantErr := errors.New("Kubernetes read failed")
	_, err := cache.RefreshList(func() (appobservation.ListSnapshot, error) {
		return appobservation.ListSnapshot{}, wantErr
	})
	testkit.Requiref(t, errors.Is(err, wantErr), "unexpected refresh error: %v", err)
	unexpected := func() (appobservation.ListSnapshot, error) {
		t.Fatal("list fetch ran during backoff")
		return appobservation.ListSnapshot{}, nil
	}
	if _, err := cache.RefreshList(unexpected); !errors.Is(err, appobservation.ErrRefreshBackoff) {
		t.Fatalf("expected refresh to back off: %v", err)
	}
	if _, err := cache.RefreshInventory(func() (appobservation.ListSnapshot, error) {
		return appobservation.ListSnapshot{OK: true}, nil
	}); err != nil {
		t.Fatalf("list backoff blocked an inventory fetch: %v", err)
	}
	cache.Invalidate()
	testkit.Require(t, cache.ListRefreshAllowed(time.Now()), "invalidation did not clear list backoff")
}

func getApp(t *testing.T, cache *appobservation.Cache, id string) appobservation.AppEntry {
	t.Helper()
	entry, ok, expired := cache.GetObservedApp(id)
	testkit.Requiref(t, !(!ok || expired), "expected a fresh app entry: ok=%v expired=%v", ok, expired)
	return entry
}
