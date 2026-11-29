package main

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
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
