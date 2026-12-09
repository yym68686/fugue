package migration

import (
	"context"
	"fugue/internal/testkit"
	"reflect"
	"sync"
	"testing"
	"time"
)

func TestEndpointEvidenceRecordsFirstRecoveryWindow(t *testing.T) {
	start := time.Date(2026, 11, 27, 0, 0, 0, 0, time.UTC)
	var observation EndpointObservation
	for i, successful := range []bool{true, true, false, false, true} {
		observation.add(start.Add(time.Duration(i)*time.Second), successful)
	}
	status, evidence := observation.Evidence()
	want := map[string]any{
		"status": "sampled", "samples": 5, "probe_interval_ms": 1000,
		"last_success_before_failure":     start.Add(time.Second),
		"first_failed_probe":              start.Add(2 * time.Second),
		"last_failed_probe":               start.Add(3 * time.Second),
		"first_recovered_probe":           start.Add(4 * time.Second),
		"observed_failure_to_recovery_ms": int64(2000),
	}
	testkit.Requiref(t, !(status != "sampled" || !reflect.DeepEqual(evidence, want)), "cutover evidence = %q, %v; want %v", status, evidence, want)
}

func TestEndpointSamplerWaitsForBaselineBeforeRecording(t *testing.T) {
	entered := make(chan struct{})
	canceled := make(chan struct{})
	release := make(chan struct{})
	var records []EndpointObservation
	sampler := ObserveEndpoint(t.Context(), false, func(ctx context.Context) bool {
		close(entered)
		<-ctx.Done()
		close(canceled)
		<-release
		return false
	}, func(observation EndpointObservation) {
		records = append(records, observation)
	})
	var operations sync.WaitGroup
	operations.Go(sampler.MarkCutover)
	<-entered
	operations.Go(sampler.StopAndRecord)
	<-canceled
	close(release)
	operations.Wait()
	sampler.StopAndRecord()
	testkit.Requiref(t, !(len(records) != 1 || records[0].samples != 0 || records[0].unavailableReason != "stable Service SQL probe did not pass before image replacement"), "expected one finished baseline result, got %+v", records)
}

func TestEndpointSamplerResumptionNeverProbes(t *testing.T) {
	var observation EndpointObservation
	sampler := ObserveEndpoint(t.Context(), true, func(context.Context) bool {
		t.Fatal("resumed operation must not imply the original cutover was measured")
		return false
	}, func(result EndpointObservation) { observation = result })
	sampler.MarkCutover()
	sampler.StopAndRecord()
	status, evidence := observation.Evidence()
	testkit.Requiref(t, !(status != "not_observed" || evidence["samples"] != 0 || evidence["reason"] == nil), "expected unmeasured resumption evidence, got %q, %v", status, evidence)
}
