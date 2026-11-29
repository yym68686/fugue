package leadership

import (
	"strings"
	"sync"
	"time"
)

// Status tracks this process's lease and reconciliation loop. The zero value
// represents a standby that has not started its reconciliation loop.
type Status struct {
	mu       sync.RWMutex
	snapshot Snapshot
}

type Snapshot struct {
	LoopRunning   bool
	LoopStartedAt time.Time
	LeaderActive  bool
	Identity      string
}

func (s *Status) RecordLease(active bool, identity string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapshot.LeaderActive = active
	s.snapshot.Identity = strings.TrimSpace(identity)
}

func (s *Status) RecordLoop(running bool, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapshot.LoopRunning = running
	if running {
		s.snapshot.LoopStartedAt = at.UTC()
	}
}

func (s *Status) Snapshot() Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snapshot
}
