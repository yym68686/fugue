package store

import "fugue/internal/storageaudit"

func (s *Store) StorageLifecycleObservation() storageaudit.Observation {
	return s.lifecycle.Snapshot()
}
