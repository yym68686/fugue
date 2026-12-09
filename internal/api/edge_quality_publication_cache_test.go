package api

import (
	"encoding/json"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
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
	mustNoErr(t, err)
	testkit.Requiref(t, !(first.Spec.AppID != "app_sample_1" || first.Metadata.ResourceVersion != "10"), "unexpected first decode: %+v", first)

	// Same UID and ResourceVersion hits cache.
	second, err := inf.decodeManagedAppCached(obj)
	mustNoErr(t, err)
	testkit.Requiref(t, second.Metadata.ResourceVersion == "10", "unexpected cached decode: %+v", second)

	// Bumping ResourceVersion invalidates cache and decodes new content.
	obj.SetResourceVersion("11")
	obj.Object["spec"].(map[string]any)["appId"] = "app_sample_2"
	third, err := inf.decodeManagedAppCached(obj)
	mustNoErr(t, err)
	testkit.Requiref(t, !(third.Spec.AppID != "app_sample_2" || third.Metadata.ResourceVersion != "11"), "expected refreshed decode, got %+v", third)
}

func TestPrewarmVerifiedPhysicalSelectionAndHistoryMeta(t *testing.T) {
	receipt := historicalBoundReceiptFixture(t)
	now := receipt.Snapshot.CapturedAt
	selection, deadline, err := compileBoundPhysicalQualitySelectionWithDeadline(receipt, now)
	mustNoErr(t, err)
	raw, err := marshalCanonicalPhysicalEvidence(receipt)
	mustNoErr(t, err)
	prewarmVerifiedPhysicalSelection(raw, receipt, selection, deadline, now)
	entry, hit := lookupVerifiedPhysicalSelection(raw, now)
	testkit.Require(t, hit, "expected prewarmed verified physical selection cache hit")
	testkit.Requiref(t, !(entry.dnsHostname != receipt.Snapshot.Hostname || entry.selection == nil || entry.selection.PrimaryEdgeID != selection.PrimaryEdgeID), "unexpected prewarmed selection entry: %+v", entry)

	prewarmReplayablePhysicalHistoryMeta(raw, receipt.Snapshot.Hostname, receipt, selection)
	_, histVal, histHit := lookupReplayablePhysicalHistoryCache(raw, receipt.Snapshot.Hostname)
	testkit.Requiref(t, !(!histHit || !histVal.ok || histVal.selectionDigest == ""), "expected prewarmed replayable history cache hit, got hit=%v val=%+v", histHit, histVal)
}
