package platformconfig

import (
	"crypto/sha256"
	"fmt"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"strings"
	"sync"
	"testing"
)

func TestDNSValidationCacheBoundedAndConcurrent(t *testing.T) {
	var c dnsValidationCache
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 128; j++ {
				key := sha256.Sum256([]byte(fmt.Sprintf("%d/%d", i, j)))
				c.remember(key)
				c.contains(key)
			}
		}(i)
	}
	wg.Wait()
	c.Lock()
	defer c.Unlock()
	testkit.Requiref(t, len(c.keys) == 64, "cache contains %d keys; want bounded 64", len(c.keys))
}

func TestDNSCellPublicationCacheCapacityAndEviction(t *testing.T) {
	testkit.Require(t, !(dnsCellPublicationValidations.capacity != 0 || dnsCellPublicationInspectionValidations.capacity != dnsCellPublicationValidationLimit), "inspection capacity changed the ordinary serving cache")
	var keys [2048][32]byte
	cache := dnsValidationCache{capacity: dnsCellPublicationValidationLimit}
	for i := range keys {
		keys[i] = sha256.Sum256([]byte(fmt.Sprint(i)))
		cache.remember(keys[i])
	}
	testkit.Require(t, !(len(cache.keys) != dnsCellPublicationValidationLimit || len(cache.ring) != dnsCellPublicationValidationLimit), "publication fingerprint cache exceeded its bound")
	for i, key := range keys {
		testkit.Require(t, cache.contains(key) == (i >= len(keys)-dnsCellPublicationValidationLimit), "FIFO eviction changed", i)
	}
	for _, capacity := range []int{-1, 0, dnsCellPublicationValidationLimit + 1} {
		cache := dnsValidationCache{capacity: capacity}
		for _, key := range keys[:128] {
			cache.remember(key)
		}
		testkit.Require(t, !(len(cache.keys) != 64 || len(cache.ring) != 64), "invalid capacity exceeded the default bound", capacity)
	}
}

func TestDNSFingerprintDoesNotInvokeCustomMarshalers(t *testing.T) {
	calls := 0
	v := map[string]any{"policy": countedDNSPlanJSON{raw: []byte(`{}`), calls: &calls}}
	if _, _, ok := fingerprintPolicyTree(v, true); ok || calls != 0 {
		t.Fatal("cache probe executed a custom marshaler")
	}
	if _, _, ok := policyTreeFingerprint(v); !ok || calls != 1 {
		t.Fatal("existing policy fingerprint fallback changed")
	}
	if _, _, ok := fingerprintPolicyTree(v, true); ok || calls != 1 {
		t.Fatal("pooled hasher retained permissive mode")
	}
}

func TestExportedDNSConfigurationFingerprintKeepsFullInputBoundary(t *testing.T) {
	a := model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindDNSAnswerBundle, ID: "artifact", ContentHash: "claimed", Content: map[string]any{"padding": strings.Repeat("x", 20<<10)}}
	first, ok := DNSConfigurationValidationFingerprint(a)
	testkit.Require(t, ok, "native large input not fingerprinted")
	a.Content["padding"] = strings.Repeat("y", 20<<10)
	second, ok := DNSConfigurationValidationFingerprint(a)
	testkit.Require(t, !(!ok || first == second), "claimed digest hid actual content change")
	a.Content["padding"] = strings.Repeat("x", 20<<10)
	a.Metadata = map[string]string{"intent_digest": "changed"}
	third, ok := DNSConfigurationValidationFingerprint(a)
	testkit.Require(t, !(!ok || first == third), "envelope omitted from input fingerprint")
	calls := 0
	a.Content["custom"] = countedDNSPlanJSON{raw: []byte(`{}`), calls: &calls}
	if _, ok := DNSConfigurationValidationFingerprint(a); ok || calls != 0 {
		t.Fatal("cache key invoked custom marshaler")
	}
}
