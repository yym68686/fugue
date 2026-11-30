package main

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"fugue/internal/releaseguardian/participation"
)

func TestParticipationSweepReportsAndRetriesUnavailableInputs(t *testing.T) {
	dir := t.TempDir()
	args := []string{"shadow-participation-sweep", filepath.Join(dir, "journal"), filepath.Join(dir, "kubeconfig"), "fixture", "once"}
	var out bytes.Buffer
	err := run(t.Context(), args, &out, time.Now)
	var report participation.ParticipationSweep
	if decodeErr := json.Unmarshal(out.Bytes(), &report); decodeErr != nil || err == nil ||
		report.Status != "unavailable" || report.Reason == "" || report.ExecutionEvidence || len(report.Members) != 0 {
		t.Fatalf("one unavailable sweep must return a diagnostic and an error: %+v, %v, %v", report, err, decodeErr)
	}
	out.Reset()
	badCIDR := append(append([]string(nil), args...), "--front-pod-cidrs=0.0.0.0/0")
	if err := run(t.Context(), badCIDR, &out, time.Now); err == nil || !strings.Contains(err.Error(), "private address space") || out.Len() != 0 {
		t.Fatalf("unscoped Front probe must fail before reading configuration, got %v and %q", err, out.String())
	}
	if err := run(t.Context(), append(append([]string(nil), args...), "--front-pod-cidrs=10.44.0.0/16"),
		&out, time.Now); err == nil || json.Unmarshal(out.Bytes(), &report) != nil || report.Status != "unavailable" {
		t.Fatalf("scoped Front probe should reach the ordinary missing config diagnostic, got %v and %q", err, out.String())
	}
	out.Reset()
	noTokenDirectory := append(append([]string(nil), args...), "--front-pod-cidrs=10.44.0.0/16", "--public-route-probes")
	if err := run(t.Context(), noTokenDirectory, &out, time.Now); err == nil ||
		!strings.Contains(err.Error(), "private DNS observation token directory") || out.Len() != 0 {
		t.Fatalf("public probes without a token directory should fail before observation, got %v and %q", err, out.String())
	}

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		args[4] = "2m"
		var reports []participation.ParticipationSweep
		emit := func(value any) error {
			reports = append(reports, value.(participation.ParticipationSweep))
			if len(reports) == 2 {
				cancel()
			}
			return nil
		}
		if err := runParticipationSweep(ctx, args, emit, time.Now); err != nil {
			t.Fatal(err)
		}
		if len(reports) != 2 || reports[0].Status != "unavailable" || reports[1].Status != "unavailable" ||
			reports[1].StartedAt.Sub(reports[0].FinishedAt) < 2*time.Minute {
			t.Fatalf("periodic sweep did not wait and retry: %+v", reports)
		}
	})
}
