package sharedlocation

import (
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"fugue/internal/runtime"
	"fugue/internal/testkit"
)

func TestDefaultPrefersOccupiedSharedLocation(t *testing.T) {
	older := time.Unix(1, 0)
	nodes := []Node{
		{Name: "dedicated", RuntimeID: "runtime_dedicated", CountryCode: "de", HasPods: true, StatusRank: 3},
		{Name: "empty", CountryCode: "ca", StatusRank: 3},
		{Name: "regional", Region: "central", HasPods: true, StatusRank: 3},
		{Name: "recent", CountryCode: "fr", Region: "west", HasPods: true, StatusRank: 3, CreatedAt: older.Add(time.Second)},
		{Name: "older", SharedPool: true, RuntimeID: "runtime_other", CountryCode: "us", Region: " east ", HasPods: true, StatusRank: 3, CreatedAt: older},
	}
	labels, region, found := Default(nodes)
	testkit.Requiref(t, !(!found || region != "east" || !reflect.DeepEqual(labels, map[string]string{runtime.LocationCountryCodeLabelKey: "us"})), "default location = %v, %q, %v", labels, region, found)
	labels, _, found = Default(nodes[:2])
	testkit.Requiref(t, !(!found || labels[runtime.LocationCountryCodeLabelKey] != "ca"), "fallback location = %v, %v", labels, found)
	if labels, region, found := Default(nodes[:1]); labels != nil || region != "" || found {
		t.Fatalf("dedicated location selected: %v, %q, %v", labels, region, found)
	}
}

type testWriter func([]map[string]string) error

func (write testWriter) SyncManagedSharedLocationRuntimes(locations []map[string]string) error {
	return write(locations)
}

func TestSyncRetriesFailedWritesAndDeduplicatesConcurrentInventory(t *testing.T) {
	var syncer Sync
	unavailable := errors.New("repository unavailable")
	calls := 0
	writer := testWriter(func(locations []map[string]string) error {
		calls++
		if len(locations) != 2 {
			t.Errorf("location count = %d", len(locations))
		}
		if calls == 1 {
			return unavailable
		}
		return nil
	})
	one := Node{CountryCode: "us"}
	two := Node{Region: " west "}
	if err := syncer.Apply([]Node{one, two}, writer); !errors.Is(err, unavailable) {
		t.Fatalf("first write error = %v", err)
	}
	var pending sync.WaitGroup
	for i := 0; i < 12; i++ {
		pending.Go(func() {
			if err := syncer.Apply([]Node{two, one, {RuntimeID: "runtime_dedicated", CountryCode: "de"}}, writer); err != nil {
				t.Errorf("retry write: %v", err)
			}
		})
	}
	pending.Wait()
	testkit.Requiref(t, calls == 2, "writer invoked %d times", calls)
	if err := syncer.Apply(nil, testWriter(func(locations []map[string]string) error {
		testkit.Checkf(t, len(locations) == 0, "expected empty inventory, got %v", locations)
		calls++
		return nil
	})); err != nil || calls != 3 {
		t.Fatalf("empty inventory was not published: calls=%d err=%v", calls, err)
	}
}
