package api

import (
	"context"
	"encoding/json"
	"fugue/internal/testkit"
	"sync"
	"testing"
)

func TestOperationObservationsAreBoundedAndConcurrent(t *testing.T) {
	s := &Server{}
	var wg sync.WaitGroup
	for i := 0; i < 24; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.observeOperation("consumer-assignment")()
			s.observeOperation("untrusted-request-value")()
		}()
	}
	wg.Wait()
	s.observeOperation("dns-snapshot-replacement-retry")()
	s.observeOperation("agent-publication-recapture")()
	s.observeOperation("discovery-selection-retry")()
	value := testkit.Must(s.OperationSnapshot(context.Background()))(t)
	raw, _ := json.Marshal(value)
	var result struct {
		Stages []struct {
			Stage string `json:"stage"`
			Count int    `json:"count"`
		} `json:"stages"`
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		t.Fatal(err)
	}
	if len(result.Stages) != 58 {
		t.Fatalf("got %d stages, want 58 fixed stages including discovery retries and recoveries", len(result.Stages))
	}
	stages := map[string]int{}
	for _, stage := range result.Stages {
		testkit.Require(t, !(stage.Stage == "untrusted-request-value" || stage.Stage == "consumer-assignment" && stage.Count != 24), "unbounded or inaccurate operation observations")
		stages[stage.Stage] = stage.Count
	}
	if stages["discovery-selection-retry"] != 1 {
		t.Fatal("discovery selection retry was not counted")
	}
	if count, ok := stages["discovery-selection-recovered"]; !ok || count != 0 {
		t.Fatal("retry without a verified replacement counted as recovery")
	}
	if count, ok := stages["agent-publication-recapture"]; !ok || count != 1 {
		t.Fatal("publication recapture was not counted")
	}
	if count, ok := stages["agent-publication-recovered"]; !ok || count != 0 {
		t.Fatal("recapture recorded recovery without a new valid grant")
	}
	if count, ok := stages["dns-snapshot-replacement-retry"]; !ok || count != 1 {
		t.Fatal("replacement retry was not counted")
	}
	if count, ok := stages["dns-snapshot-replacement-retry-verified"]; !ok || count != 0 {
		t.Fatal("starting a replacement retry must not count as verification")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	testkit.WantErr(t, testkit.Err(s.OperationSnapshot(ctx)), "canceled snapshot accepted")
}
