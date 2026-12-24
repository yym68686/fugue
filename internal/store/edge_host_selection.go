package store

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"fugue/internal/hostenrollment"
	"fugue/internal/model"
)

// Exchange takes a snapshot. Heartbeat admission repeats this check inside
// the existing consumer transaction, including the exact updater receipt.
func (s *Store) EdgeHostSelection(ctx context.Context, node string) (hostenrollment.Selection, error) {
	return s.BoundHostSelection(ctx, node, hostenrollment.FleetGrant{})
}

func (s *Store) BoundHostSelection(ctx context.Context, node string, grant hostenrollment.FleetGrant) (hostenrollment.Selection, error) {
	selected, standalone, err := readBoundHostSelection(ctx, s.db, node, grant)
	if err != nil {
		return selected, err
	}
	if !standalone {
		return selected, ErrWorkerReporterChanged
	}
	return selected, nil
}

func readEdgeHostSelection(ctx context.Context, q sqlQueryer, node string) (hostenrollment.Selection, bool, error) {
	return readBoundHostSelection(ctx, q, node, hostenrollment.FleetGrant{})
}

func readBoundHostSelection(ctx context.Context, q sqlQueryer, node string, grant hostenrollment.FleetGrant) (hostenrollment.Selection, bool, error) {
	var selected hostenrollment.Selection
	rows, err := q.QueryContext(ctx, `SELECT id, machine_id, status, labels_json, capabilities_json, last_heartbeat_at
        FROM fugue_node_updaters WHERE cluster_node_name=$1 AND status='active' FOR SHARE NOWAIT`, node)
	if err != nil {
		return selected, false, err
	}
	defer rows.Close()
	var updater model.NodeUpdater
	count := 0
	standalone := false
	for rows.Next() {
		var labels, caps []byte
		count++
		updater = model.NodeUpdater{ClusterNodeName: node}
		if err = rows.Scan(&updater.ID, &updater.MachineID, &updater.Status, &labels, &caps, &updater.LastHeartbeatAt); err != nil {
			return selected, false, err
		}
		if len(labels) > 0 && json.Unmarshal(labels, &updater.Labels) != nil || len(caps) > 0 && json.Unmarshal(caps, &updater.Capabilities) != nil {
			return selected, false, ErrWorkerReporterChanged
		}
		if updater.Labels["fugue.io/host-fence"] != "" || slices.Contains(updater.Capabilities, "standalone-host") {
			standalone = true
		}
	}
	if err = rows.Err(); err != nil || !standalone {
		return selected, false, err
	}
	if count != 1 || grant.Active() && !grant.Matches(updater.ID, updater.MachineID, node) {
		return selected, true, ErrWorkerReporterChanged
	}
	selected, err = hostenrollment.Selected(updater, time.Now().UTC(), func(id, owner string) (model.NodeUpdateTask, error) {
		return readUpdaterTask(ctx, q, id, owner)
	})
	return selected, true, err
}
