package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"fugue/internal/drainbudget"
)

// Empty projections and old Pod templates retain the ordinary drain policy.
// An expired handoff must never truncate a later, unrelated shutdown.
func (s *server) canonicalDrainDeadline(start time.Time) (time.Time, error) {
	dir := s.cfg.BudgetDirectory
	raw, err := os.ReadFile(filepath.Join(dir, drainbudget.DeadlineFile))
	if errors.Is(err, os.ErrNotExist) || (err == nil && len(raw) == 0) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, err
	}
	uid, err := os.ReadFile(filepath.Join(dir, drainbudget.UIDFile))
	if err != nil {
		return time.Time{}, err
	}
	target, timestamp, ok := strings.Cut(strings.TrimSpace(string(raw)), "/")
	if !ok || target == "" || target != strings.TrimSpace(string(uid)) {
		return time.Time{}, fmt.Errorf("canonical drain budget Pod UID differs")
	}
	end, err := time.Parse(time.RFC3339Nano, timestamp)
	if err != nil || !end.After(start) {
		return time.Time{}, fmt.Errorf("invalid or expired canonical drain budget")
	}
	return end.Add(-drainbudget.KubernetesStopBuffer - drainbudget.HookCompletionReserve), nil
}
