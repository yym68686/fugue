package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"fugue/internal/drainbudget"
	"fugue/internal/testkit"
)

func TestDrainUsesOnlyCurrentPodBudget(t *testing.T) {
	start := time.Unix(1700000000, 0)
	end := start.Add(50*time.Second + 330*time.Millisecond)
	budget := drainbudget.PodBudget("old", end)
	for _, tc := range []struct {
		name, value  string
		late, broken bool
		wait         time.Duration
	}{
		{"busy", budget, false, false, 41330 * time.Millisecond},
		{"projection arrives during hook", budget, true, false, 41330 * time.Millisecond},
		{"unknown sockets", budget, false, true, 41330 * time.Millisecond},
		{"already in reserve", drainbudget.PodBudget("old", start.Add(7*time.Second)), false, false, 0},
		{"no projection", "", false, false, defaultDrainTimeout},
		{"invalid timestamp", "old/oops", false, false, defaultDrainTimeout},
		{"unrelated pod", drainbudget.PodBudget("other", end), false, false, defaultDrainTimeout},
		{"expired handoff", drainbudget.PodBudget("old", start.Add(-time.Minute)), false, false, defaultDrainTimeout},
		{"never extends", drainbudget.PodBudget("old", start.Add(time.Hour)), false, false, defaultDrainTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			testkit.NoErr(t, osWriteFile(filepath.Join(dir, drainbudget.UIDFile), "old"), "write UID")
			path := filepath.Join(dir, drainbudget.DeadlineFile)
			if !tc.late && tc.value != "" {
				testkit.NoErr(t, osWriteFile(path, tc.value), "write projection")
			}
			tcp := writeTempFile(t, tcpFixture)
			if tc.broken {
				tcp = filepath.Join(dir, "unavailable")
			}
			log := filepath.Join(dir, "termination")
			s := newTestServer(t, config{AppPorts: map[int]struct{}{8080: {}}, ProcTCPPath: tcp, ProcTCP6Path: tcp, FailClosed: true, Timeout: defaultDrainTimeout, PollInterval: 3 * time.Second, BudgetDirectory: dir, TerminationLogPath: log})
			now := start
			s.now = func() time.Time { return now }
			s.sleep = func(_ context.Context, d time.Duration) error {
				if tc.late && now.Equal(start) {
					testkit.NoErr(t, osWriteFile(path, tc.value), "project after first sample")
				}
				now = now.Add(d)
				return nil
			}
			result := s.drain(context.Background())
			testkit.Equal(t, result.Reason, "timeout")
			testkit.Equal(t, result.WaitedMS, tc.wait.Milliseconds())
			if tc.broken {
				testkit.Equal(t, result.ActiveConnections, -1)
				testkit.Requiref(t, result.ObserverErrors > 0, "expected observer errors")
			} else {
				testkit.Requiref(t, result.ActiveConnections > 0, "busy socket lost: %+v", result)
			}
			var recorded drainTerminationMessage
			body, err := os.ReadFile(log)
			testkit.NoErr(t, err, "read termination message")
			testkit.NoErr(t, json.Unmarshal(body, &recorded), "parse termination message")
			testkit.Equal(t, recorded.Result.Reason, result.Reason)
			testkit.Equal(t, recorded.Result.ActiveConnections, result.ActiveConnections)
			testkit.Requiref(t, s.metrics.TimeoutTotal == 1 && s.metrics.EarlyExitTotal == 0, "timeout counted as idle")
		})
	}
}
