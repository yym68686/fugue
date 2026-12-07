package api

import (
	"encoding/json"
	"testing"
	"time"

	"fugue/internal/model"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
)

func TestVerifiedPhysicalSelectionCacheRespectsTimeBounds(t *testing.T) {
	raw := json.RawMessage(`{"synthetic":"evidence-payload-v1"}`)
	base := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	entry := verifiedPhysicalSelectionEntry{
		dnsHostname: "demo.example.invalid",
		captured:    []string{"demo.example.invalid"},
		selection:   &model.DNSPhysicalSelection{OrderedEdgeIDs: []string{"edge-a"}},
		notBefore:   base,
		validUntil:  base.Add(60 * time.Second),
	}
	storeVerifiedPhysicalSelection(raw, entry)

	if got, ok := lookupVerifiedPhysicalSelection(raw, base.Add(30*time.Second)); !ok || got.dnsHostname != "demo.example.invalid" {
		t.Fatalf("expected cache hit within bounds, got ok=%v entry=%+v", ok, got)
	}
	if _, ok := lookupVerifiedPhysicalSelection(raw, base.Add(-1*time.Second)); ok {
		t.Fatal("expected cache miss before notBefore")
	}
	if _, ok := lookupVerifiedPhysicalSelection(raw, base.Add(61*time.Second)); ok {
		t.Fatal("expected cache miss after validUntil")
	}
}

func TestDecodeManagedAppCachedRefreshesOnResourceVersionChange(t *testing.T) {
	inf := &apiKubeReadInformer{}
	obj := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "fugue.pro/v1alpha1",
			"kind":       "ManagedApp",
			"metadata": map[string]any{
				"name":            "app-sample",
				"namespace":       "fg-tenant-sample",
				"uid":             string(types.UID("ma-uid-1")),
				"resourceVersion": "10",
			},
			"spec": map[string]any{
				"appId": "app_sample_1",
			},
		},
	}
	first, err := inf.decodeManagedAppCached(obj)
	if err != nil {
		t.Fatalf("first decode failed: %v", err)
	}
	if first.Spec.AppID != "app_sample_1" || first.Metadata.ResourceVersion != "10" {
		t.Fatalf("unexpected first decode: %+v", first)
	}

	// Same UID and ResourceVersion hits cache.
	second, err := inf.decodeManagedAppCached(obj)
	if err != nil {
		t.Fatalf("cached decode failed: %v", err)
	}
	if second.Metadata.ResourceVersion != "10" {
		t.Fatalf("unexpected cached decode: %+v", second)
	}

	// Bumping ResourceVersion invalidates cache and decodes new content.
	obj.SetResourceVersion("11")
	obj.Object["spec"].(map[string]any)["appId"] = "app_sample_2"
	third, err := inf.decodeManagedAppCached(obj)
	if err != nil {
		t.Fatalf("refreshed decode failed: %v", err)
	}
	if third.Spec.AppID != "app_sample_2" || third.Metadata.ResourceVersion != "11" {
		t.Fatalf("expected refreshed decode, got %+v", third)
	}
}

func TestPrewarmVerifiedPhysicalSelectionAndHistoryMeta(t *testing.T) {
	receipt := historicalBoundReceiptFixture(t)
	now := receipt.Snapshot.CapturedAt
	selection, deadline, err := compileBoundPhysicalQualitySelectionWithDeadline(receipt, now)
	if err != nil {
		t.Fatalf("compileBoundPhysicalQualitySelectionWithDeadline: %v", err)
	}
	raw, err := marshalCanonicalPhysicalEvidence(receipt)
	if err != nil {
		t.Fatalf("marshalCanonicalPhysicalEvidence: %v", err)
	}
	prewarmVerifiedPhysicalSelection(raw, receipt, selection, deadline, now)
	entry, hit := lookupVerifiedPhysicalSelection(raw, now)
	if !hit {
		t.Fatal("expected prewarmed verified physical selection cache hit")
	}
	if entry.dnsHostname != receipt.Snapshot.Hostname || entry.selection == nil || entry.selection.PrimaryEdgeID != selection.PrimaryEdgeID {
		t.Fatalf("unexpected prewarmed selection entry: %+v", entry)
	}

	prewarmReplayablePhysicalHistoryMeta(raw, receipt.Snapshot.Hostname, receipt, selection)
	_, histVal, histHit := lookupReplayablePhysicalHistoryCache(raw, receipt.Snapshot.Hostname)
	if !histHit || !histVal.ok || histVal.selectionDigest == "" {
		t.Fatalf("expected prewarmed replayable history cache hit, got hit=%v val=%+v", histHit, histVal)
	}
}
