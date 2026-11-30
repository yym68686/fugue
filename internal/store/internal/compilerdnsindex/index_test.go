package compilerdnsindex

import (
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"

	"fugue/internal/platformconfig"
)

func TestCacheBoundsAndRecency(t *testing.T) {
	var cache Cache
	size := strings.Repeat("a", 700000)
	for i := range 20 {
		cache.Remember(Input{Manifest: Manifest{Digest: fmt.Sprint(i)}, Intent: size}, Capture{})
	}
	if cache.bytes > maxBytes || len(cache.entries) > maxEntries || cache.Get("0") != nil || cache.Get("19") == nil {
		t.Fatal("cache bounds or eviction failed")
	}
	for i := range maxEntries + 1 {
		cache.Remember(Input{Manifest: Manifest{Digest: fmt.Sprint(i)}}, Capture{})
	}
	if cache.Get("0") != nil || cache.Get("1") == nil {
		t.Fatal("entry limit or lookup failed")
	}
	cache.Remember(Input{Manifest: Manifest{Digest: "new"}}, Capture{})
	if cache.Get("2") != nil || cache.Get("1") == nil {
		t.Fatal("read did not update eviction order")
	}
	before := cache.bytes
	cache.Remember(Input{Manifest: Manifest{Digest: "1"}, Intent: strings.Repeat("a", maxBytes)}, Capture{})
	if cache.bytes != before || cache.Get("1") == nil {
		t.Fatal("oversized replacement evicted a valid entry")
	}
}

func TestCachedIndexDoesNotShareMutableEvidenceIndexes(t *testing.T) {
	var cache Cache
	var capture Capture
	capture.ObserveRuntimeSnapshotDNSSelection(1, 8, platformconfig.DNSSelectionObservation{Hostname: "test.example"})
	hash := sha256.Sum256([]byte("data"))
	input := Input{Manifest: Manifest{Digest: "test"}, Hashes: [][sha256.Size]byte{hash}, StoredSizes: []int{4}, SharedRecipes: [][]byte{{1, 2}}}
	cache.Remember(input, capture)
	input.Hashes[0][0]++
	input.StoredSizes[0]++
	input.SharedRecipes[0][0]++
	capture.ranges[0].Summary.Hostname = "changed.example"

	entry := cache.Get("test")
	witness := entry.ChunkWitness()
	returnedHash := witness.Hash(0)
	returnedHash[0]++
	for r := range entry.Ranges() {
		if r.Summary.Hostname != "test.example" {
			t.Fatalf("range alias escaped: %+v", r)
		}
	}
	if witness.Hash(0) != hash || witness.Hash(0) == returnedHash || witness.StoredSize(0) != 4 || !entry.MatchesShared([][]byte{{1, 2}}, [sha256.Size]byte{}) {
		t.Fatal("cached witness changed through an input or copy")
	}
}

func TestInvalidOrOverflowingCaptureNeverBecomesAnIndex(t *testing.T) {
	var cache Cache
	input := Input{Manifest: Manifest{Digest: "test"}}
	var capture Capture
	for range maxRanges {
		capture.ObserveRuntimeSnapshotDNSSelection(1, 2, platformconfig.DNSSelectionObservation{})
	}
	if capture.Overflowed() || len(capture.ranges) != maxRanges {
		t.Fatal("capture at limit was discarded")
	}
	capture.ObserveRuntimeSnapshotDNSSelection(1, 2, platformconfig.DNSSelectionObservation{})
	input.Manifest.Digest = "overflowed"
	cache.Remember(input, capture)
	if cache.Get("overflowed") != nil {
		t.Fatal("partial overflowing index admitted")
	}
	var invalid Capture
	invalid.ObserveRuntimeSnapshotDNSSelection(1, 2, platformconfig.DNSSelectionObservation{Hostname: "\xff"})
	input.Manifest.Digest = "invalid"
	cache.Remember(input, invalid)
	if cache.Get("invalid") != nil {
		t.Fatal("invalid partial index admitted")
	}
}
