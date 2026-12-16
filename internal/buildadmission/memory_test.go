package buildadmission

import (
	"context"
	"encoding/json"
	"fmt"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"strings"
	"testing"
	"time"
)

type memoryCheckpoints map[string][]byte

func (m memoryCheckpoints) Read(_ context.Context, key string) ([]byte, error) {
	return m[key], nil
}

func (m memoryCheckpoints) Update(_ context.Context, key string, update func([]byte) ([]byte, error)) (bool, error) {
	data, err := update(m[key])
	if err == nil && data != nil {
		m[key] = data
	}
	return true, err
}

func TestBuildMemoryTargetDiscountsOnlyOlderSuccessfulPeaks(t *testing.T) {
	app := model.App{TenantID: "tenant", ID: "app"}
	profile := strings.Repeat("a", 64)
	s := New(memoryCheckpoints{}, nil)
	for _, step := range []struct {
		uid              string
		peakMiB, wantMiB int64
	}{
		{"", 0, 0},
		{"spike", 10000, 13128},
		{"normal", 5000, 11828},
		{"normal", 5000, 11828}, // replayed pod
		{"next", 5000, 10658},
		{"growth", 9000, 11828},
		{"steady", 9000, 11828},
		{"limit", 16000, 16384},
	} {
		if step.uid != "" {
			testkit.NoErr(t, s.RecordMemoryPeak(t.Context(), app, profile, step.uid, step.peakMiB<<20))
		}
		target, err := s.MemoryTarget(t.Context(), app, profile)
		testkit.NoErr(t, err)
		if target != step.wantMiB<<20 {
			t.Fatalf("after %q target=%d MiB, want %d MiB", step.uid, target>>20, step.wantMiB)
		}
	}
}

func TestBuildMemoryHistoryExpiresAndRemainsBounded(t *testing.T) {
	now := time.Now().UTC()
	profile := strings.Repeat("b", 64)
	raw, err := json.Marshal(buildMemoryLedger{Version: 1, Profiles: map[string][]buildMemorySample{profile: {{"expired", 1 << 30, now.Add(-31 * 24 * time.Hour)}}}})
	testkit.NoErr(t, err)
	ledger, err := decodeBuildMemoryLedger(raw, now)
	testkit.Require(t, !(err != nil || len(ledger.Profiles) != 0), "expired history learned", ledger, err)
	app := model.App{TenantID: "fixture-tenant", ID: "fixture"}
	db := memoryCheckpoints{memoryLedgerKey(app): raw}
	s := New(db, nil)
	for i := 0; i < 20; i++ {
		testkit.NoErr(t, s.RecordMemoryPeak(t.Context(), app, fmt.Sprintf("%064x", i), "uid", 1<<30))
	}
	ledger, err = decodeBuildMemoryLedger(db[memoryLedgerKey(app)], time.Now().UTC())
	testkit.Require(t, !(err != nil || len(ledger.Profiles) != buildMemoryProfileLimit), "unbounded ledger", len(ledger.Profiles), err)
	for i := 0; i < 10; i++ {
		testkit.NoErr(t, s.RecordMemoryPeak(t.Context(), app, profile, fmt.Sprint(i), 1<<30))
	}
	ledger, err = decodeBuildMemoryLedger(db[memoryLedgerKey(app)], time.Now().UTC())
	testkit.Require(t, !(err != nil || len(ledger.Profiles[profile]) != buildMemorySampleLimit), "unbounded samples", ledger, err)
	testkit.WantErr(t, testkit.Err(decodeBuildMemoryLedger([]byte("corrupt"), now)), "corrupt history accepted")
}
