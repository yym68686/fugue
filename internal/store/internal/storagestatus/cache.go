package storagestatus

import (
	"context"
	"database/sql"
	"sync"

	"fugue/internal/storageaudit"
)

// Cache retains the last verified observation of the storage audit worker.
type Cache struct {
	mu          sync.Mutex
	observation storageaudit.Observation
}

func (c *Cache) Snapshot() storageaudit.Observation {
	c.mu.Lock()
	defer c.mu.Unlock()
	o := c.observation
	o.Schema = storageaudit.ObservationSchema
	o.CapacitySemantics = storageaudit.CapacitySemantics
	if o.Sample != nil {
		sample := *o.Sample
		sample.Relations = append([]storageaudit.RelationAllocation(nil), sample.Relations...)
		o.Sample = &sample
	}
	return o
}

func (c *Cache) Refresh(ctx context.Context, db *sql.DB) {
	if db == nil || ctx.Err() != nil {
		return
	}
	progress, err := storageaudit.ReadProgress(ctx, db)
	c.mu.Lock()
	defer c.mu.Unlock()
	if err != nil || progress.Owner != "worker" {
		c.observation.PolicyReadFailed = true
		c.observation.LastRunFailed = true
		c.observation.FailureCategory = "owner_status_unavailable"
		return
	}
	c.observation = progress.Observation()
}
