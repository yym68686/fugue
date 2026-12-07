package qualityevidence

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	storecontract "fugue/internal/store/contract"
)

func TestQualityEvidenceBudgetFIFOAndImmutableAge(t *testing.T) {
	now := time.Now().UTC()
	rows := []model.PlatformQualityEvidence{}
	for i := 0; i < 17; i++ {
		rows = append(rows, model.PlatformQualityEvidence{ContentHash: fmt.Sprint(i), SizeBytes: 64 << 20, CreatedAt: now.Add(time.Duration(i) * time.Second), ExpiresAt: now.Add(time.Hour)})
	}
	rows[16].ExpiresAt = now
	newest := model.PlatformQualityEvidence{ContentHash: "incoming", SizeBytes: 64 << 20}
	victims := qualityEvidenceVictims(rows, &newest, now)
	if !slices.Equal(victims, []string{"16", "0"}) {
		t.Fatal("not expired-first then FIFO", victims)
	}
	rows = make([]model.PlatformQualityEvidence, QualityEvidenceMaxObjects)
	for i := range rows {
		rows[i] = model.PlatformQualityEvidence{ContentHash: fmt.Sprintf("%04d", i), SizeBytes: 1, CreatedAt: now, ExpiresAt: now.Add(time.Hour)}
	}
	if victims := qualityEvidenceVictims(rows, &newest, now); !slices.Equal(victims, []string{"0000"}) {
		t.Fatal("row budget not enforced", victims)
	}
	at := now.Add(-QualityEvidenceRetention - time.Second)
	snapshot := platformconfig.RuntimeSnapshot{CapturedAt: &at, DNSSelections: []platformconfig.DNSSelectionObservation{{PhysicalEvidence: json.RawMessage(`{}`)}}}
	digest, _ := platformconfig.RuntimeSnapshotDigest(snapshot)
	if _, retained, err := qualityEvidenceObject(snapshot, digest, now); err != nil || retained {
		t.Fatal("replay renewed expired capture", err)
	}
}

func TestForegroundPoolRequiresAnIncomingObject(t *testing.T) {
	var p Pool
	if err := p.maintain(t.Context(), nil, nil, time.Now()); !errors.Is(err, storecontract.ErrInvalidInput) {
		t.Fatalf("admission without an object must stop before opening a transaction: %v", err)
	}
}

func TestQualityEvidenceCacheEvictionAndLRU(t *testing.T) {
	var p Pool
	snap1 := platformconfig.RuntimeSnapshot{IntentGeneration: "i1", PolicyGeneration: "p1"}
	snap2 := platformconfig.RuntimeSnapshot{IntentGeneration: "i2", PolicyGeneration: "p2"}
	snap3 := platformconfig.RuntimeSnapshot{IntentGeneration: "i3", PolicyGeneration: "p3"}
	snap4 := platformconfig.RuntimeSnapshot{IntentGeneration: "i4", PolicyGeneration: "p4"}
	snap5 := platformconfig.RuntimeSnapshot{IntentGeneration: "i5", PolicyGeneration: "p5"}
	p.storeCached("d1", snap1, 1024)
	p.storeCached("d2", snap2, 1024)
	p.storeCached("d3", snap3, 1024)
	p.storeCached("d4", snap4, 1024)
	if got, ok := p.lookupCached("d1"); !ok || got.IntentGeneration != "i1" {
		t.Fatalf("expected d1 cache hit, got ok=%t snap=%+v", ok, got)
	}
	p.storeCached("d5", snap5, 1024)
	if _, ok := p.lookupCached("d2"); ok {
		t.Fatal("expected least-recently-used entry d2 to be evicted")
	}
	if _, ok := p.lookupCached("d1"); !ok {
		t.Fatal("expected recently touched d1 to remain cached")
	}
	p.evictCached("d1")
	if _, ok := p.lookupCached("d1"); ok {
		t.Fatal("expected evicted entry d1 to be absent")
	}
}
